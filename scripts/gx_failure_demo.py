"""
DEMO GX — teste les deux chemins d'echec du gate qualite Silver :

1. Suite GX en echec (donnees non conformes) -> lignes en quarantaine,
   job doit sortir en code 1.
2. GX indisponible (import impossible) -> exception, job en echec.

Execute avec LAKEHOUSE_BUCKET=lakehouse-evidence pour ne pas polluer
le lakehouse de production. Relancable :

  LAKEHOUSE_BUCKET=lakehouse-evidence python scripts/gx_failure_demo.py
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "spark" / "jobs"))
from common import get_spark, lakehouse_root  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType, DoubleType, LongType, StringType, StructField, StructType,
)
import silver  # noqa: E402  (gx_gate, quarantine, gx_expectations)

SCHEMA = StructType([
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


def bad_batch(spark):
    """Lot non conforme : amount negatif + type hors ensemble."""
    rows = [
        ("evt-bad-1", 1, "transactions", 10, "HACK", -500.0, "A", 0.0, 0.0,
         "B", 0.0, 0.0, False),
        ("evt-bad-2", 1, "transactions", 11, "CASH_OUT", 100.0, "A", 0.0, 0.0,
         "B", 0.0, 0.0, False),
    ]
    df = spark.createDataFrame(rows, schema=SCHEMA)
    # rejoue le meme transform que silver.transform_transactions
    parsed = df.select("ingested_at", "p.*").withColumn("p", F.col("p"))
    return parsed


def conforming_batch(spark):
    rows = [
        ("evt-ok-1", 1, "transactions", 10, "CASH_OUT", 100.0, "A", 0.0, 0.0,
         "B", 0.0, 0.0, False),
        ("evt-ok-2", 1, "transactions", 11, "PAYMENT", 50.0, "A", 0.0, 0.0,
         "M1", 0.0, 0.0, True),
    ]
    return spark.createDataFrame(rows, schema=SCHEMA)


def to_silver_shape(df):
    """Reproduit le shape post-transform de silver.transactions."""
    out = (df.withColumn("is_fraud", F.col("isFraud"))
              .withColumn("tx_hour", F.col("step") % 24)
              .withColumn("tx_day", F.floor(F.col("step") / 24).cast("int"))
              .withColumn("is_merchant_dest", F.col("nameDest").startswith("M"))
              .withColumn("amount_log",
                          F.log10(F.greatest(F.col("amount"), F.lit(1.0)))))
    out = out.withColumn(
        "content_key",
        F.md5(F.concat_ws("|", *[F.col(c).cast("string")
                                 for c in silver.PAYSIM_CONTENT_COLS])))
    return out.drop("isFraud")


def main():
    spark = get_spark("gx-failure-demo")
    spark.sparkContext.setLogLevel("WARN")
    print(f"[demo] lakehouse = {lakehouse_root()}", flush=True)

    # --- Cas 1 : lot non conforme -> GX doit echouer -> quarantaine + exit 1
    print("\n[demo] CAS 1 — donnees non conformes (amount<0, type invalide)",
          flush=True)
    bad = to_silver_shape(conforming_batch(spark).unionByName(
        spark.createDataFrame(
            [("evt-bad-1", 1, "transactions", 10, "HACK", -500.0, "A",
              0.0, 0.0, "B", 0.0, 0.0, False),
             ("evt-bad-2", 1, "transactions", 11, "CASH_OUT", 100.0, "A",
              0.0, 0.0, "B", 0.0, 0.0, False)], schema=SCHEMA)))
    ok, rep = silver.gx_gate(spark, bad, "transactions")
    failed = [c for c in rep["checks"] if not c["success"]]
    print(f"[demo] gx_gate ok={ok} — checks en echec : "
          f"{[c['expectation'] + ':' + str(c['column']) for c in failed]}",
          flush=True)
    if not ok:
        silver.quarantine(spark, bad, "transactions", "gx_suite_failed")
        q = spark.read.format("delta").load(
            f"{lakehouse_root()}/silver/quarantine/transactions")
        print(f"[demo] quarantaine = {q.count()} lignes "
              f"-> {lakehouse_root()}/silver/quarantine/transactions",
              flush=True)
        print("[demo] comportement silver.py : sys.exit(1) -> PIPELINE EN "
              "ECHEC (prouve par le code, cf. silver.py:434-436)", flush=True)

    # --- Cas 2 : GX indisponible -> exception -> job en echec
    print("\n[demo] CAS 2 — GX indisponible (import bloque)", flush=True)
    sys.modules["great_expectations"] = None  # force ImportError
    try:
        silver.gx_gate(spark, bad, "transactions")
        print("[demo] ECHEC DU TEST : gx_gate aurait du lever", flush=True)
    except Exception as e:
        print(f"[demo] gx_gate a leve {type(e).__name__}: {e} -> le job "
              "silver.py meurt avec traceback, code de sortie != 0",
              flush=True)

    print("\n[demo] termine", flush=True)


if __name__ == "__main__":
    main()
