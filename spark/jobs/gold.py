"""
GOLD — tables orientees metier (cube analytique + features ML).

Entrees : silver/* (Delta). Sorties : gold/* (Delta) + synchro JDBC vers
Postgres (schema `gold`) pour Superset.

Tables produites :
  gold.kpi_hourly       KPI par heure simulee (step) et type de transaction
  gold.kpi_daily        KPI par jour simule
  gold.account_stats    profil de risque par compte (frequence, montants, fraude)
  gold.wire_daily       suivi LCB-FT des virements (smurfing, corridors risques)
  gold.features         dataset d'entrainement ML (features + label isFraud)
"""
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

ROOT = lakehouse_root()
SILVER = f"{ROOT}/silver"
GOLD = f"{ROOT}/gold"

PG_URL = (f"jdbc:postgresql://{os.environ.get('PGHOST','postgres')}:5432/"
          f"{os.environ.get('PGDB','bank')}")
PG_USER = os.environ.get('PGUSER', 'aml')
PG_PASS = os.environ.get('PGPASSWORD', 'aml')
SYNC_PG = os.environ.get("SYNC_PG", "true").lower() == "true"


def write_delta(df, name, partition_cols=None):
    path = f"{GOLD}/{name}"
    w = df.write.format("delta").mode("overwrite")
    if partition_cols:
        w = w.partitionBy(*partition_cols)
    w.option("overwriteSchema", "true").save(path)
    print(f"[gold] ecrit {path}", flush=True)


def sync_pg(df, table):
    if not SYNC_PG:
        return
    (df.write.format("jdbc")
       .option("url", PG_URL)
       .option("dbtable", f"gold.{table}")
       .option("user", PG_USER)
       .option("password", PG_PASS)
       .option("driver", "org.postgresql.Driver")
       .mode("overwrite")
       .save())
    print(f"[gold] sync postgres gold.{table}", flush=True)


def main() -> None:
    spark = get_spark("gold")
    spark.sparkContext.setLogLevel("WARN")

    tx = spark.read.format("delta").load(f"{SILVER}/transactions")
    if tx.isEmpty():
        print("[gold] silver.transactions vide - rien a faire", flush=True)
        return

    # ---------------- KPI par heure simulee ----------------
    kpi_hourly = (tx.groupBy("tx_day", "tx_hour", "type")
                    .agg(F.count("*").alias("tx_count"),
                         F.sum("amount").alias("total_amount"),
                         F.sum(F.col("is_fraud").cast("int")).alias("fraud_tx_count"),
                         F.sum(F.when(F.col("is_fraud"), F.col("amount")).otherwise(0)).alias("fraud_amount"),
                         F.avg("amount").alias("avg_amount"))
                    .withColumn("kpi_ts", F.concat_ws("-", F.lit("2024-01-01"),
                                    F.lpad((F.col("tx_day") + 1).cast("string"), 2, "0"),
                                    F.lpad(F.col("tx_hour").cast("string"), 2, "0"))
                                .cast("timestamp")))
    write_delta(kpi_hourly, "kpi_hourly", ["tx_day"])
    sync_pg(kpi_hourly.drop("tx_day", "tx_hour"), "kpi_hourly")

    # ---------------- KPI par jour ----------------
    kpi_daily = (tx.groupBy("tx_day", "type")
                   .agg(F.count("*").alias("tx_count"),
                        F.sum("amount").alias("total_amount"),
                        F.sum(F.col("is_fraud").cast("int")).alias("fraud_tx_count"),
                        F.sum(F.when(F.col("is_fraud"), F.col("amount")).otherwise(0)).alias("fraud_amount"),
                        F.countDistinct("nameOrig").alias("unique_senders"))
                   .withColumn("day", F.col("tx_day")))
    write_delta(kpi_daily, "kpi_daily")
    sync_pg(kpi_daily, "kpi_daily")

    # ---------------- Profil de risque par compte ----------------
    w = Window.partitionBy("nameOrig").orderBy("step")
    acct = (tx.withColumn("prior_tx_count", F.count("*").over(w) - 1)
              .withColumn("prior_amount_sum", F.sum("amount").over(w) - F.col("amount"))
              .groupBy("nameOrig")
              .agg(F.count("*").alias("tx_count"),
                   F.sum("amount").alias("total_amount"),
                   F.sum(F.col("is_fraud").cast("int")).alias("fraud_count"),
                   F.max("step").alias("last_step"),
                   F.min("step").alias("first_step"),
                   F.avg("amount").alias("avg_amount"),
                   F.max("amount").alias("max_amount")))
    acct = acct.withColumn("fraud_rate", F.col("fraud_count") / F.col("tx_count")) \
               .withColumn("risk_tier",
                   F.when(F.col("fraud_count") > 0, "FRAUD_SEEN")
                    .when(F.col("tx_count") > 200, "HIGH_ACTIVITY")
                    .when(F.col("avg_amount") > 5000, "HIGH_VALUE")
                    .otherwise("STANDARD"))
    write_delta(acct, "account_stats")

    # ---------------- Suivi LCB-FT des virements ----------------
    try:
        wires = spark.read.format("delta").load(f"{SILVER}/wire_transfers")
        if not wires.isEmpty():
            wire_daily = (wires.withColumn("day", F.to_date("sent_at"))
                          .groupBy("day", "beneficiary_country", "corridor_risk")
                          .agg(F.count("*").alias("wire_count"),
                               F.sum("amount").alias("wire_total"),
                               F.sum(F.col("is_smurfing_amount").cast("int")).alias("smurfing_count"),
                               F.sum(F.col("is_high_risk").cast("int")).alias("high_risk_count"),
                               F.max("amount").alias("max_wire")))
            write_delta(wire_daily, "wire_daily", ["day"])
            sync_pg(wire_daily, "wire_daily")
    except Exception as e:  # noqa: BLE001
        print(f"[gold] wires ignorees: {e}", flush=True)

    # ---------------- Cube analytique Spark SQL (GROUPING SETS) ----------------
    # Agregation multi-niveaux : (jour, heure, type, fraude), (jour, type),
    # (jour), (type), (is_fraud) et total global — un seul scan.
    tx.createOrReplaceTempView("silver_tx")
    cube = spark.sql("""
        SELECT tx_day, tx_hour, type, CAST(is_fraud AS INT) AS is_fraud,
               GROUPING(tx_day)  AS g_day,
               GROUPING(tx_hour) AS g_hour,
               GROUPING(type)    AS g_type,
               GROUPING(is_fraud) AS g_fraud,
               COUNT(*)          AS tx_count,
               SUM(amount)       AS total_amount,
               AVG(amount)       AS avg_amount,
               COUNT(DISTINCT nameOrig) AS unique_senders
        FROM silver_tx
        GROUP BY GROUPING SETS (
            (tx_day, tx_hour, type, is_fraud),
            (tx_day, type),
            (tx_day),
            (type),
            (is_fraud),
            ()
        )
    """)
    write_delta(cube, "tx_cube")
    sync_pg(cube, "tx_cube")

    # ---------------- Features ML ----------------
    # Features par transaction : montant (log), type, heure, jour,
    # indicateurs merchant, et historique glissant du donneur (count/sum avant).
    # Les colonnes de solde PaySim et leurs derivees sont exclues (fuite label).
    w2 = Window.partitionBy("nameOrig").orderBy("step")
    feat = (tx.withColumn("prior_tx_count", F.count("*").over(w2) - 1)
              .withColumn("prior_amount_sum", F.sum("amount").over(w2) - F.col("amount"))
              .withColumn("is_transfer", F.col("type") == "TRANSFER")
              .withColumn("is_cash_out", F.col("type") == "CASH_OUT")
              .withColumn("is_cash_in", F.col("type") == "CASH_IN")
              .withColumn("is_payment", F.col("type") == "PAYMENT")
              .withColumn("is_debit", F.col("type") == "DEBIT"))
    feat = (feat.select("event_id", "content_key", "step", "tx_ts", "tx_hour", "tx_day", "type",
                        "nameOrig", "nameDest", "is_merchant_dest",
                        "amount", "amount_log",
                        "prior_tx_count", "prior_amount_sum",
                        "is_transfer", "is_cash_out", "is_cash_in", "is_payment", "is_debit",
                        "is_fraud")
            .withColumn("label", F.col("is_fraud").cast("int")))
    write_delta(feat, "features")
    print(f"[gold] features: {feat.count()} lignes", flush=True)

    print("[gold] termine", flush=True)


if __name__ == "__main__":
    main()
