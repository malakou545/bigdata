#!/usr/bin/env python3
"""Resynchronise Postgres gold.* depuis les tables Delta du lakehouse.

Le DAG execute gold.py avec SYNC_PG=false : Postgres n'est alimente que
par ce script manuel (ou par un run gold.py hors DAG). A lancer sur
l'hote apres un rebuild Silver/Gold pour rafraichir Metabase.

Usage (voir README section "Execution sur l'hote") :
    LAKEHOUSE_BUCKET=lakehouse-sample python scripts/pg_resync_gold.py
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "spark" / "jobs"))
from common import get_spark, lakehouse_root  # noqa: E402

GOLD = f"{lakehouse_root()}/gold"

PG_URL = (f"jdbc:postgresql://{os.environ.get('PGHOST', 'postgres')}:5432/"
          f"{os.environ.get('PGDB', 'bank')}")
PG_USER = os.environ.get("PGUSER", "aml")
PG_PASS = os.environ.get("PGPASSWORD", "aml")


def sync(df, table):
    (df.write.format("jdbc")
       .option("url", PG_URL)
       .option("dbtable", f"gold.{table}")
       .option("user", PG_USER)
       .option("password", PG_PASS)
       .option("driver", "org.postgresql.Driver")
       .mode("overwrite")
       .save())
    print(f"[resync] gold.{table} -> postgres OK", flush=True)


def main():
    spark = get_spark("pg_resync")
    spark.sparkContext.setLogLevel("WARN")

    sync(spark.read.format("delta").load(f"{GOLD}/kpi_daily"), "kpi_daily")
    sync(spark.read.format("delta").load(f"{GOLD}/kpi_hourly")
           .drop("tx_day", "tx_hour"), "kpi_hourly")
    sync(spark.read.format("delta").load(f"{GOLD}/wire_daily"), "wire_daily")
    sync(spark.read.format("delta").load(f"{GOLD}/tx_cube"), "tx_cube")
    # gold.alerts : le DAG synchronise deja le top >= seuil via score_alerts ;
    # on refait le meme filtrage pour rester coherent.
    threshold = float(os.environ.get("ALERT_THRESHOLD", "0.5"))
    alerts = (spark.read.format("delta").load(f"{GOLD}/alerts")
                .filter(f"fraud_probability >= {threshold}"))
    sync(alerts, "alerts")
    print("[resync] termine", flush=True)


if __name__ == "__main__":
    main()
