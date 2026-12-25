"""
BRONZE — backfill / rejeu (Kappa).

Relit TOUTES les donnees Kafka depuis le debut (offset earliest) et les
ecrit dans la meme table Bronze que le streaming : meme code, meme schéma.
C'est la demonstration du "replay" Kappa : rejouer le journal Kafka après
un changement de logique sans chemin batch separe.

Usage : spark-submit backfill_bronze.py [--since-step N] [--limit N]
"""
import argparse
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root, kafka_bootstrap  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

TOPIC_PATTERN = os.environ.get(
    "TOPIC_PATTERN", r"transactions|bank\.public\..*")
BRONZE_PATH = f"{lakehouse_root()}/bronze/events"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--master", default=os.environ.get("SPARK_MASTER", "local[*]"))
    args = ap.parse_args()

    spark = get_spark("bronze-backfill", master=args.master)
    spark.sparkContext.setLogLevel("WARN")

    df = (spark.read.format("kafka")
          .option("kafka.bootstrap.servers", kafka_bootstrap())
          .option("subscribePattern", TOPIC_PATTERN)
          .option("startingOffsets", "earliest")
          .option("endingOffsets", "latest")
          .option("failOnDataLoss", "false")
          .load())

    out = (df.selectExpr("topic", "CAST(key AS STRING) AS msg_key",
                         "CAST(value AS STRING) AS payload",
                         "timestamp", "partition", "offset")
           .withColumn("event_date", F.to_date("timestamp"))
           .withColumn("ingested_at", F.current_timestamp()))
    if args.limit:
        out = out.limit(args.limit)
    # moins de fichiers parquet -> moins de PUT S3 -> LocalStack tient
    out = out.repartition(int(os.environ.get("BACKFILL_FILES", "16")))

    t0 = time.time()
    (out.write.format("delta").mode("append")
     .partitionBy("event_date")
     .option("mergeSchema", "true")
     .save(BRONZE_PATH))
    n = spark.read.format("delta").load(BRONZE_PATH).count()
    print(f"[backfill] termine en {time.time()-t0:.0f}s, bronze total = {n} lignes", flush=True)


if __name__ == "__main__":
    main()
