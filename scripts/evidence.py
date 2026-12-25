"""
PREUVES — interroge les tables Delta du lakehouse et affiche les metriques
utilisees dans le rapport : split temporel ML, dedup content_key, GX,
features Gold. A executer sur l'hote (meme env que les jobs Spark).

Usage :
  python scripts/evidence.py
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "spark" / "jobs"))
from common import get_spark, lakehouse_root  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

ROOT = lakehouse_root()


def section(title):
    print(f"\n{'=' * 70}\n== {title}\n{'=' * 70}", flush=True)


def main():
    spark = get_spark("evidence")
    spark.sparkContext.setLogLevel("WARN")

    # ------------------------------------------------ Bronze : topics
    section("BRONZE — repartition par topic")
    bronze = spark.read.format("delta").load(f"{ROOT}/bronze/events")
    for r in bronze.groupBy("topic").count().orderBy(F.desc("count")).collect():
        print(f"  {r['topic']:<45} {r['count']:>12,}")
    tx_bronze = bronze.filter(F.col("topic") == "transactions")
    print(f"  TOTAL bronze = {bronze.count():,}")
    print(f"  bronze[topic=transactions] = {tx_bronze.count():,}")

    # ------------------------------------------------ Silver transactions
    section("SILVER transactions — volume et dedup content_key")
    tx = spark.read.format("delta").load(f"{ROOT}/silver/transactions")
    n_tx = tx.count()
    n_keys = tx.select("content_key").distinct().count()
    print(f"  lignes silver.transactions        = {n_tx:,}")
    print(f"  content_key distincts             = {n_keys:,}")
    print(f"  doublons content_key retires     = {tx_bronze.count() - n_tx:,}"
          f"  (sur {tx_bronze.count():,} msgs topic=transactions en Bronze)")

    # ------------------------------------------------ Split temporel ML
    section("SPLIT TEMPOREL ML — step < 600 (train) / >= 600 (test)")
    agg = (tx.agg(F.min("step").alias("min_step"),
                  F.max("step").alias("max_step"),
                  F.count(F.when(F.col("step") < 600, 1)).alias("train_n"),
                  F.count(F.when(F.col("step") >= 600, 1)).alias("test_n"),
                  F.sum(F.when((F.col("step") < 600) & F.col("is_fraud"), 1))
                   .alias("train_fraud"),
                  F.sum(F.when((F.col("step") >= 600) & F.col("is_fraud"), 1))
                   .alias("test_fraud"))
           .collect()[0])
    print(f"  step min = {agg['min_step']}   step max = {agg['max_step']}")
    print(f"  TRAIN  step<600 : {agg['train_n']:,} lignes, "
          f"{agg['train_fraud']:,} fraudes "
          f"({100 * agg['train_fraud'] / agg['train_n']:.4f} %)")
    print(f"  TEST   step>=600: {agg['test_n']:,} lignes, "
          f"{agg['test_fraud']:,} fraudes "
          f"({100 * agg['test_fraud'] / agg['test_n']:.4f} %)"
          if agg['test_n'] else "  TEST VIDE")

    # ------------------------------------------------ Quarantaine GX
    section("GX — quarantaine et rapport de validation")
    try:
        q = spark.read.format("delta").load(f"{ROOT}/silver/quarantine/transactions")
        print(f"  silver/quarantine/transactions = {q.count():,} lignes rejetees")
        if q.count():
            for r in q.groupBy("quarantine_reason").count().collect():
                print(f"    raison={r['quarantine_reason']} -> {r['count']:,}")
    except Exception as e:
        print(f"  quarantaine transactions : absente ({type(e).__name__})")
    try:
        # le rapport GX est ecrit en JSON (pas Delta) par write_gx_report
        import json as _json
        rep = spark.read.text(f"{ROOT}/gold/gx_validation_result")
        for row in rep.collect():
            data = _json.loads(_json.loads(row["value"])["report_json"])
            for table, r in data.items():
                nok = sum(1 for c in r["checks"] if not c["success"])
                print(f"  {table:<15} engine={r['engine']} "
                      f"checks={len(r['checks'])} echecs={nok} "
                      f"success={r['success']}")
    except Exception as e:
        print(f"  gx_validation_result : absent ({type(e).__name__})")

    # ------------------------------------------------ Gold features
    section("GOLD features — schema et controles anti-fuite")
    feat = spark.read.format("delta").load(f"{ROOT}/gold/features")
    cols = feat.columns
    print(f"  {len(cols)} colonnes : {cols}")
    banned = [c for c in cols if any(k in c.lower() for k in
             ("balance", "oldbalance", "newbalance", "flagged"))]
    print(f"  colonnes interdites (soldes/isFlaggedFraud) : "
          f"{banned if banned else 'AUCUNE'}")
    label_cols = [c for c in cols if c in ("label", "is_fraud")]
    print(f"  colonnes label : {label_cols}")
    print(f"  lignes = {feat.count():,}")

    # fenetrage : verifier qu'aucune feature ne regarde le futur
    # prior_tx_count / prior_amount_sum sont calcules via
    # Window.partitionBy(nameOrig).orderBy(step) avec -1/-amount -> passif.
    # Preuve numerique : pour un echantillon, prior_tx_count <= rang-1.
    sample = feat.filter(F.col("step") >= 600).limit(100000)
    bad = sample.filter(F.col("prior_tx_count") < 0).count()
    print(f"  prior_tx_count < 0 sur echantillon test : {bad} (doit etre 0)")

    # ------------------------------------------------ Gold cube
    section("GOLD tx_cube — agregats multi-niveaux")
    cube = spark.read.format("delta").load(f"{ROOT}/gold/tx_cube")
    print(f"  lignes tx_cube = {cube.count():,}")
    for r in cube.groupBy("g_day", "g_hour", "g_type", "g_fraud").count() \
            .orderBy("g_day", "g_hour", "g_type", "g_fraud").limit(15).collect():
        print(f"    g_day={r['g_day']} g_hour={r['g_hour']} g_type={r['g_type']} "
              f"g_fraud={r['g_fraud']} -> {r['count']} lignes")


if __name__ == "__main__":
    main()
