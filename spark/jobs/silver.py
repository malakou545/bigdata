"""
SILVER — nettoyage, typage, dedoublonnage, minimisation RGPD.

Lit Bronze (Delta) de facon incrementale (watermark sur ingested_at),
parse les evenements Kafka :
  - topic `transactions`      -> payload JSON plat (producteur PaySim)
  - topic `bank.public.<t>`   -> enveloppe Debezium (apres = ligne Postgres)

Controle qualite : une suite Great Expectations (GX 0.18) est executee
AVANT toute ecriture Silver. Si GX ne peut pas tourner ou si la suite
 echoue, le lot est isole dans silver/quarantine/<table>/ et le job
echoue (code de sortie 1) — aucun fallback silencieux.

Sorties (Delta, merge idempotent) :
  silver/transactions      evenements PaySim types + content_key (dedup
                           sur le contenu PaySim d'origine, pas event_id)
  silver/wire_transfers    virements internationaux (evenements CDC)
  silver/clients           clients pseudonymises (PII hashee, RGPD)
  silver/accounts          comptes (soldes, type)
  silver/quarantine/*      lots rejetes par GX (audit RGPD/qualite)
"""
import hashlib
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root  # noqa: E402
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType, DoubleType, LongType, StringType, StructField, StructType,
)

ROOT = lakehouse_root()
BRONZE = f"{ROOT}/bronze/events"
SILVER = f"{ROOT}/silver"
QUARANTINE = f"{SILVER}/quarantine"
STATE_PATH = f"{ROOT}/_meta/silver_state"
SALT = os.environ.get("PII_SALT", "aml-salt-2024")
# topic PaySim lu par Silver (surchargeable pour les runs sur echantillon)
TX_TOPIC = os.environ.get("TX_TOPIC", "transactions")

TX_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("ingested_at", LongType()),
    StructField("source", StringType()),
    StructField("step", LongType()),
    StructField("type", StringType()),
    StructField("amount", DoubleType()),
    StructField("nameOrig", StringType()),
    StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrg", DoubleType()),
    StructField("nameDest", StringType()),
    StructField("oldbalanceDest", DoubleType()),
    StructField("newbalanceDest", DoubleType()),
    StructField("isFraud", BooleanType()),
])

CDC_AFTER_SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("client_ref", StringType()),
    StructField("full_name", StringType()),
    StructField("email", StringType()),
    StructField("phone", StringType()),
    StructField("birth_date", StringType()),
    StructField("country", StringType()),
    StructField("risk_rating", StringType()),
    StructField("kyc_status", StringType()),
    StructField("created_at", StringType()),
    StructField("updated_at", StringType()),
    StructField("account_ref", StringType()),
    StructField("client_id", LongType()),
    StructField("account_type", StringType()),
    StructField("currency", StringType()),
    StructField("balance", StringType()),
    StructField("status", StringType()),
    StructField("opened_at", StringType()),
    StructField("wire_ref", StringType()),
    StructField("source_account", StringType()),
    StructField("beneficiary", StringType()),
    StructField("beneficiary_country", StringType()),
    # NUMERIC Postgres : Debezium emet VariableScaleDecimal = base64 du
    # BigInteger non scale (scale=2 pour NUMERIC(18,2)) -> StringType + UDF.
    StructField("amount", StringType()),
    StructField("corridor_risk", StringType()),
    StructField("purpose", StringType()),
    StructField("sent_at", StringType()),
])


def debezium_decimal(col):
    """Decode une valeur NUMERIC Debezium : '123.45' ou base64(BigInteger/100)."""
    import base64

    @F.udf(returnType=DoubleType())
    def _dec(v):
        if v is None:
            return None
        s = str(v).strip()
        try:
            return float(s)
        except ValueError:
            pass
        try:
            raw = base64.b64decode(s + "=" * (-len(s) % 4))
            return int.from_bytes(raw, "big", signed=True) / 100.0
        except Exception:  # noqa: BLE001
            return None

    return _dec(col)

# Clés de contenu PaySim d'origine : le rejeu produit un nouvel event_id
# (uuid) par passage, la dedup doit porter sur le contenu metier.
PAYSIM_CONTENT_COLS = [
    "step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrg",
    "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud",
]

TX_TYPES = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
WIRE_RISKS = ["LOW", "MEDIUM", "HIGH"]
CLIENT_RATINGS = ["LOW", "MEDIUM", "HIGH"]


def sha2_col(col, salt=SALT):
    return F.sha2(F.concat(F.lit(salt), F.coalesce(col.cast("string"), F.lit(""))), 256)


def read_state(spark, job: str):
    try:
        df = spark.read.format("delta").load(STATE_PATH)
        rows = df.filter(F.col("job") == job).select("key", "value").collect()
        return {r["key"]: r["value"] for r in rows}
    except Exception:
        return {}


def write_state(spark, job: str, key: str, value: str):
    df = spark.createDataFrame([(job, key, value)], ["job", "key", "value"])
    try:
        existing = spark.read.format("delta").load(STATE_PATH)
        merged = (existing.filter(~((F.col("job") == job) & (F.col("key") == key)))
                  .unionByName(df))
        merged.write.format("delta").mode("overwrite").save(STATE_PATH)
    except Exception:
        df.write.format("delta").mode("overwrite").save(STATE_PATH)


def merge_delta(spark, path: str, df, keys):
    if df.isEmpty():
        return 0
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").mode("overwrite").save(path)
        return df.count()
    tgt = DeltaTable.forPath(spark, path)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (tgt.alias("t").merge(df.alias("s"), cond)
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())
    return df.count()


# ---------------------------------------------------------------- GX gate

def gx_expectations(table: str):
    """Suite d'expectations GX 0.18 par table Silver."""
    if table == "transactions":
        return [
            ("expect_column_values_to_not_be_null", {"column": "content_key"}),
            ("expect_column_values_to_not_be_null", {"column": "event_id"}),
            ("expect_column_values_to_be_between",
             {"column": "amount", "min_value": 0, "strict_min": False}),
            ("expect_column_values_to_be_in_set",
             {"column": "type", "value_set": TX_TYPES}),
            ("expect_column_values_to_be_between",
             {"column": "step", "min_value": 0, "max_value": 744}),
            ("expect_column_values_to_be_between",
             {"column": "tx_day", "min_value": 0, "max_value": 31}),
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
        ]
    if table == "wire_transfers":
        return [
            ("expect_column_values_to_not_be_null", {"column": "dedup_key"}),
            ("expect_column_values_to_not_be_null", {"column": "wire_ref"}),
            ("expect_column_values_to_not_be_null", {"column": "amount"}),
            ("expect_column_values_to_be_between",
             {"column": "amount", "min_value": 0, "strict_min": False}),
            ("expect_column_values_to_be_in_set",
             {"column": "corridor_risk", "value_set": WIRE_RISKS}),
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
        ]
    if table == "clients":
        return [
            ("expect_column_values_to_not_be_null", {"column": "dedup_key"}),
            ("expect_column_values_to_not_be_null", {"column": "client_ref"}),
            ("expect_column_values_to_be_in_set",
             {"column": "risk_rating", "value_set": CLIENT_RATINGS}),
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
        ]
    if table == "accounts":
        return [
            ("expect_column_values_to_not_be_null", {"column": "dedup_key"}),
            ("expect_column_values_to_not_be_null", {"column": "account_ref"}),
            ("expect_column_values_to_not_be_null", {"column": "balance"}),
            ("expect_column_values_to_be_between",
             {"column": "balance", "min_value": 0, "strict_min": False}),
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
        ]
    return []


def gx_gate(spark, df, table: str):
    """Execute la suite GX sur df. Retourne (ok, detail).

    Levee si GX est absent ou si la validation echoue : l'appelant
    met alors le lot en quarantaine et fait echouer le job.
    """
    import great_expectations as gx  # noqa: PLC0415 - import local voulu

    context = gx.get_context(mode="ephemeral")
    ds = context.sources.add_or_update_spark(name=f"silver_{table}_spark")
    asset = ds.add_dataframe_asset(name=f"{table}_asset")
    batch_request = asset.build_batch_request(dataframe=df)
    validator = context.get_validator(batch_request=batch_request)

    results = []
    for method, kwargs in gx_expectations(table):
        fn = getattr(validator, method)
        res = fn(**kwargs)
        results.append({
            "expectation": method,
            "column": kwargs.get("column"),
            "success": bool(getattr(res, "success", False)),
            "observed": str(getattr(res, "result", ""))[:300],
        })
    ok = all(r["success"] for r in results)
    return ok, {"engine": "great_expectations", "table": table,
                "checks": results, "success": ok}


def quarantine(spark, df, table: str, reason: str):
    qdf = df.withColumn("quarantine_reason", F.lit(reason)) \
            .withColumn("quarantined_at", F.current_timestamp())
    path = f"{QUARANTINE}/{table}"
    (qdf.write.format("delta").mode("append")
     .option("mergeSchema", "true").save(path))
    print(f"[silver][QUARANTAINE] {table}: {reason} -> {path}", flush=True)


def write_gx_report(spark, reports: dict):
    try:
        out = spark.createDataFrame(
            [(json.dumps(reports),)], ["report_json"])
        out.coalesce(1).write.mode("overwrite").json(
            f"{ROOT}/gold/gx_validation_result")
    except Exception as e:  # noqa: BLE001
        print(f"[silver][gx] rapport non ecrit: {e}", flush=True)


# ----------------------------------------------------------------- transforms

def transform_transactions(raw):
    parsed = raw.select(
        "ingested_at",
        F.from_json(F.col("payload"), TX_SCHEMA).alias("p"),
    ).select("ingested_at", "p.*")
    base_epoch = F.unix_timestamp(F.to_timestamp(F.lit("2024-01-01 00:00:00")))
    out = (parsed
           .filter(F.col("event_id").isNotNull() & F.col("step").isNotNull())
           .withColumn("tx_ts", F.to_timestamp(base_epoch + F.col("step") * 3600))
           .withColumn("tx_hour", F.col("step") % 24)
           .withColumn("tx_day", F.floor(F.col("step") / 24).cast("int"))
           .withColumn("is_fraud", F.col("isFraud"))
           .withColumn("is_merchant_dest", F.col("nameDest").startswith("M"))
           .withColumn("amount_log", F.log10(F.greatest(F.col("amount"), F.lit(1.0)))))
    # cle de contenu PaySim : identique pour un meme evenement rejoue
    out = out.withColumn(
        "content_key",
        F.md5(F.concat_ws("|", *[F.col(c).cast("string") for c in PAYSIM_CONTENT_COLS])))
    return out.drop("isFraud", "ingested_at")


def transform_cdc(raw, table: str):
    env = StructType([
        StructField("op", StringType()),
        StructField("ts_ms", LongType()),
        StructField("source", StructType([
            StructField("table", StringType()),
            StructField("lsn", LongType()),
            StructField("txId", LongType()),
        ])),
        StructField("after", StringType()),
    ])
    parsed = (raw.filter(F.col("topic") == f"bank.public.{table}")
              .select(F.from_json(F.col("payload"), env).alias("e"),
                      "ingested_at")
              .select("e.*", "ingested_at"))
    parsed = parsed.withColumn("after_json", F.from_json(F.col("after"), CDC_AFTER_SCHEMA))
    parsed = parsed.select(
        "op", "ts_ms", "ingested_at",
        F.col("source.table").alias("src_table"),
        F.col("source.lsn").alias("lsn"),
        F.col("source.txId").alias("tx_id"),
        "after_json.*",
    )
    parsed = parsed.withColumn(
        "dedup_key",
        F.md5(F.concat_ws("|", F.lit(table), F.col("id").cast("string"),
                          F.col("lsn").cast("string"), F.col("op"),
                          F.col("ts_ms").cast("string"))))
    return parsed.filter(F.col("op").isin("c", "u", "r"))


def clients_cols(t):
    return t.select(
        "dedup_key", "op", "ts_ms", "ingested_at",
        F.col("client_ref"),
        sha2_col(F.col("full_name")).alias("full_name_hash"),
        sha2_col(F.col("email")).alias("email_hash"),
        sha2_col(F.col("phone")).alias("phone_hash"),
        # Debezium DATE -> int32 jours depuis epoch (peut etre negatif
        # pour les naissances avant 1970) ; tolere aussi 'YYYY-MM-DD'.
        F.when(F.col("birth_date").rlike("^-?[0-9]+$"),
               F.year(F.date_add(F.lit("1970-01-01").cast("date"),
                                 F.col("birth_date").cast("int"))))
         .otherwise(F.year(F.to_date(F.col("birth_date")))).alias("birth_year"),
        F.col("country"),
        F.col("risk_rating"),
        F.col("kyc_status"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"))


def accounts_cols(t):
    return t.select(
        "dedup_key", "op", "ts_ms", "ingested_at",
        F.col("account_ref"),
        F.col("client_id"),
        F.col("account_type"),
        F.col("currency"),
        debezium_decimal(F.col("balance")).alias("balance"),
        F.col("status"),
        F.to_timestamp(F.col("opened_at")).alias("opened_at"))


def wires_cols(t):
    t = t.withColumn("_amount", debezium_decimal(F.col("amount")))
    return t.select(
        "dedup_key", "op", "ts_ms", "ingested_at",
        F.col("wire_ref"),
        F.col("source_account"),
        sha2_col(F.col("beneficiary")).alias("beneficiary_hash"),
        F.col("beneficiary_country"),
        F.col("_amount").alias("amount"),
        F.col("currency"),
        F.col("corridor_risk"),
        F.col("purpose"),
        F.to_timestamp(F.col("sent_at")).alias("sent_at"),
        ((F.col("_amount") >= 8000) & (F.col("_amount") < 10000)).alias("is_smurfing_amount"),
        (F.col("corridor_risk") == "HIGH").alias("is_high_risk"))


# --------------------------------------------------------------------- main

def main() -> None:
    spark = get_spark("silver")
    spark.sparkContext.setLogLevel("WARN")

    state = read_state(spark, "silver")
    full_rebuild = os.environ.get("SILVER_FULL_REBUILD", "0") == "1"
    if full_rebuild:
        print("[silver] FULL_REBUILD=1 : watermarks ignores, rejeu complet",
              flush=True)
    wm_tx = None if full_rebuild else state.get("transactions")
    wm_cdc = None if full_rebuild else state.get("cdc")

    bronze = spark.read.format("delta").load(BRONZE)
    gx_reports = {}
    overall_ok = True

    # ---------------- transactions (PaySim) ----------------
    tx_raw = bronze.filter(F.col("topic") == TX_TOPIC)
    if wm_tx:
        tx_raw = tx_raw.filter(F.col("ingested_at") > F.lit(wm_tx).cast("timestamp"))
    tx_in = transform_transactions(tx_raw)
    # dedup intra-lot sur le contenu PaySim (rejeux Kafka idempotents)
    tx_in = tx_in.dropDuplicates(["content_key"])
    # persiste : le gate GX + merge relisent le df plusieurs fois
    tx_in = tx_in.persist()
    try:
        if full_rebuild:
            # rebuild : la table est recreee (cle de merge changee
            # event_id -> content_key, colonne content_key ajoutee)
            if not tx_in.isEmpty():
                n_tx = tx_in.count()
                ok, rep = gx_gate(spark, tx_in, "transactions")
                gx_reports["transactions"] = rep
                overall_ok &= ok
                if ok:
                    (tx_in.write.format("delta").mode("overwrite")
                     .option("overwriteSchema", "true")
                     .save(f"{SILVER}/transactions"))
                    max_ts = tx_raw.agg(F.max("ingested_at")).first()[0]
                    write_state(spark, "silver", "transactions", str(max_ts))
                    print(f"[silver] transactions: {n_tx} reecrites (GX OK, "
                          "rebuild complet)", flush=True)
                else:
                    quarantine(spark, tx_in, "transactions", "gx_suite_failed")
                    print("[silver] transactions: GX FAILED -> quarantaine, "
                          "job en echec", flush=True)
            else:
                print("[silver] transactions: 0 nouvelles", flush=True)
        elif not tx_in.isEmpty():
            ok, rep = gx_gate(spark, tx_in, "transactions")
            gx_reports["transactions"] = rep
            overall_ok &= ok
            if ok:
                n_tx = merge_delta(spark, f"{SILVER}/transactions", tx_in,
                                   ["content_key"])
                max_ts = tx_raw.agg(F.max("ingested_at")).first()[0]
                write_state(spark, "silver", "transactions", str(max_ts))
                print(f"[silver] transactions: {n_tx} nouvelles (GX OK)",
                      flush=True)
            else:
                quarantine(spark, tx_in, "transactions", "gx_suite_failed")
                print("[silver] transactions: GX FAILED -> quarantaine, "
                      "job en echec", flush=True)
        else:
            print("[silver] transactions: 0 nouvelles", flush=True)
    finally:
        tx_in.unpersist()

    # ---------------- CDC : clients / accounts / wire_transfers ----------------
    cdc_raw = bronze.filter(F.col("topic").like("bank.public.%"))
    if wm_cdc:
        cdc_raw = cdc_raw.filter(F.col("ingested_at") > F.lit(wm_cdc).cast("timestamp"))

    n_cdc_max = None
    for table, cols_fn in [
        ("clients", clients_cols),
        ("accounts", accounts_cols),
        ("wire_transfers", wires_cols),
    ]:
        t = transform_cdc(cdc_raw, table)
        out = cols_fn(t)
        out = out.dropDuplicates(["dedup_key"])
        if out.limit(1).count() == 0:
            print(f"[silver] {table}: 0 nouvelles", flush=True)
            continue
        ok, rep = gx_gate(spark, out, table)
        gx_reports[table] = rep
        overall_ok &= ok
        if ok:
            n = merge_delta(spark, f"{SILVER}/{table}", out, ["dedup_key"])
            print(f"[silver] {table}: {n} nouvelles (GX OK)", flush=True)
        else:
            quarantine(spark, out, table, "gx_suite_failed")
            print(f"[silver] {table}: GX FAILED -> quarantaine, job en echec",
                  flush=True)

    if not cdc_raw.isEmpty():
        n_cdc_max = cdc_raw.agg(F.max("ingested_at")).first()[0]
    if n_cdc_max:
        write_state(spark, "silver", "cdc", str(n_cdc_max))
    write_gx_report(spark, gx_reports)

    if not overall_ok:
        print("[silver] TERMINE AVEC ERREUR QUALITE (GX)", flush=True)
        sys.exit(1)
    print("[silver] termine", flush=True)


if __name__ == "__main__":
    main()
