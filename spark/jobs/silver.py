"""
SILVER — nettoyage, typage, dedoublonnage, minimisation RGPD.

Lit Bronze (Delta) de facon incrementale (watermark sur ingested_at),
parse les evenements Kafka :
  - topic `transactions`      -> payload JSON plat (producteur PaySim)
  - topic `bank.public.<t>`   -> enveloppe Debezium (apres = ligne Postgres)

Sorties (Delta, merge idempotent sur cle de dedoublonnage) :
  silver/transactions      evenements PaySim types + horodatage metier
  silver/wire_transfers    virements internationaux (evenements CDC)
  silver/clients           clients pseudonymises (PII hashee, RGPD)
  silver/accounts          comptes (soldes, type)

Les controles Great Expectations sont executes par gx_validate.py en aval.
"""
import hashlib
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
STATE_PATH = f"{ROOT}/_meta/silver_state"
SALT = os.environ.get("PII_SALT", "aml-salt-2024")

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
    StructField("balance", DoubleType()),
    StructField("status", StringType()),
    StructField("opened_at", StringType()),
    StructField("wire_ref", StringType()),
    StructField("source_account", StringType()),
    StructField("beneficiary", StringType()),
    StructField("beneficiary_country", StringType()),
    StructField("amount", DoubleType()),
    StructField("corridor_risk", StringType()),
    StructField("purpose", StringType()),
    StructField("sent_at", StringType()),
])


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
    path = STATE_PATH
    try:
        existing = spark.read.format("delta").load(path)
        merged = (existing.filter(~((F.col("job") == job) & (F.col("key") == key)))
                  .unionByName(df))
        merged.write.format("delta").mode("overwrite").save(path)
    except Exception:
        df.write.format("delta").mode("overwrite").save(path)


def merge_delta(spark, path: str, df, keys):
    if df.isEmpty():
        return 0
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").mode("overwrite").save(path)
        return df.count()
    tgt = DeltaTable.forPath(spark, path)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (tgt.alias("t").merge(df.alias("s"), cond)
     .whenNotMatchedInsertAll()
     .execute())
    return df.count()


def transform_transactions(raw):
    parsed = raw.select(
        "ingested_at",
        F.from_json(F.col("payload"), TX_SCHEMA).alias("p"),
    ).select("ingested_at", "p.*")
    base_epoch = F.unix_timestamp(F.to_timestamp(F.lit("2024-01-01 00:00:00")))
    return (parsed
        .filter(F.col("event_id").isNotNull() & F.col("step").isNotNull())
        .withColumn("tx_ts", F.to_timestamp(base_epoch + F.col("step") * 3600))
        .withColumn("tx_hour", F.col("step") % 24)
        .withColumn("tx_day", F.floor(F.col("step") / 24).cast("int"))
        .withColumn("is_fraud", F.col("isFraud"))
        .withColumn("is_merchant_dest", F.col("nameDest").startswith("M"))
        .withColumn("amount_log", F.log10(F.greatest(F.col("amount"), F.lit(1.0))))
        .drop("isFraud", "ingested_at")
        .dropDuplicates(["event_id"]))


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
    # cle de dedoublonnage : table + pk + lsn + op + ts_ms
    parsed = parsed.withColumn(
        "dedup_key",
        F.md5(F.concat_ws("|", F.lit(table), F.col("id").cast("string"),
                          F.col("lsn").cast("string"), F.col("op"),
                          F.col("ts_ms").cast("string"))))
    return parsed.filter(F.col("op").isin("c", "u", "r"))


def main() -> None:
    spark = get_spark("silver")
    spark.sparkContext.setLogLevel("WARN")

    state = read_state(spark, "silver")
    wm_tx = state.get("transactions")
    wm_cdc = state.get("cdc")

    bronze = spark.read.format("delta").load(BRONZE)

    # ---------------- transactions (PaySim) ----------------
    tx_raw = bronze.filter(F.col("topic") == "transactions")
    if wm_tx:
        tx_raw = tx_raw.filter(F.col("ingested_at") > F.lit(wm_tx).cast("timestamp"))
    tx_in = transform_transactions(tx_raw)
    if not tx_in.isEmpty():
        max_ts = tx_raw.agg(F.max("ingested_at")).first()[0]
    else:
        max_ts = None
    n_tx = merge_delta(spark, f"{ROOT}/silver/transactions", tx_in,
                       ["event_id"])
    print(f"[silver] transactions: {n_tx} nouvelles (watermark {wm_tx})", flush=True)

    # ---------------- CDC : clients / accounts / wire_transfers ----------------
    cdc_raw = bronze.filter(F.col("topic").like("bank.public.%"))
    if wm_cdc:
        cdc_raw = cdc_raw.filter(F.col("ingested_at") > F.lit(wm_cdc).cast("timestamp"))

    n_cdc_max = None
    for table, out_path, cols_fn in [
        ("clients", f"{ROOT}/silver/clients", clients_cols),
        ("accounts", f"{ROOT}/silver/accounts", accounts_cols),
        ("wire_transfers", f"{ROOT}/silver/wire_transfers", wires_cols),
    ]:
        t = transform_cdc(cdc_raw, table)
        out = cols_fn(t)
        n = merge_delta(spark, out_path, out, ["dedup_key"])
        print(f"[silver] {table}: {n} nouvelles", flush=True)

    if not cdc_raw.isEmpty():
        n_cdc_max = cdc_raw.agg(F.max("ingested_at")).first()[0]
    if n_cdc_max:
        write_state(spark, "silver", "cdc", str(n_cdc_max))
    if max_ts:
        write_state(spark, "silver", "transactions", str(max_ts))
    print("[silver] termine", flush=True)


def clients_cols(t):
    return t.select(
        "dedup_key", "op", "ts_ms", "ingested_at",
        F.col("client_ref"),
        sha2_col(F.col("full_name")).alias("full_name_hash"),
        sha2_col(F.col("email")).alias("email_hash"),
        sha2_col(F.col("phone")).alias("phone_hash"),
        F.year(F.to_date(F.col("birth_date"))).alias("birth_year"),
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
        F.col("balance").cast("double").alias("balance"),
        F.col("status"),
        F.to_timestamp(F.col("opened_at")).alias("opened_at"))


def wires_cols(t):
    return t.select(
        "dedup_key", "op", "ts_ms", "ingested_at",
        F.col("wire_ref"),
        F.col("source_account"),
        sha2_col(F.col("beneficiary")).alias("beneficiary_hash"),
        F.col("beneficiary_country"),
        F.col("amount").cast("double").alias("amount"),
        F.col("currency"),
        F.col("corridor_risk"),
        F.col("purpose"),
        F.to_timestamp(F.col("sent_at")).alias("sent_at"),
        ((F.col("amount") >= 8000) & (F.col("amount") < 10000)).alias("is_smurfing_amount"),
        (F.col("corridor_risk") == "HIGH").alias("is_high_risk"))


if __name__ == "__main__":
    main()
