"""
BRONZE — ingestion temps reel (Kappa).

Lit les topics Kafka (`transactions` + `bank.public.*` via Debezium) en
Structured Streaming et les ecrit bruts dans Delta Lake :
  s3a://lakehouse/bronze/events   (partitionne par jour d'ingestion)

Aucune transformation : on stocke topic/key/value/timestamp tels quels.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root, kafka_bootstrap  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

TOPIC_PATTERN = "transactions|bank\\.public\\..*"
BRONZE_PATH = f"{lakehouse_root()}/bronze/events"
CHECKPOINT = f"{lakehouse_root()}/_checkpoints/bronze_stream"


def write_batch(batch_df, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    (batch_df
     .selectExpr("topic", "CAST(key AS STRING) AS msg_key",
                 "CAST(value AS STRING) AS payload",
                 "timestamp", "partition", "offset")
     .withColumn("event_date", F.to_date(F.col("timestamp")))
     .withColumn("ingested_at", F.current_timestamp())
     .write.format("delta").mode("append")
     .partitionBy("event_date")
     .option("mergeSchema", "true")
     .save(BRONZE_PATH))
    print(f"[bronze] batch {batch_id} ecrit", flush=True)


def main() -> None:
    spark = get_spark("bronze-stream", master="local[2]")
    spark.sparkContext.setLogLevel("WARN")

    df = (spark.readStream
          .format("kafka")
          .option("kafka.bootstrap.servers", kafka_bootstrap())
          .option("subscribePattern", TOPIC_PATTERN)
          .option("startingOffsets", "latest")
          .option("failOnDataLoss", "false")
          .option("minPartitions", "4")
          .load())

    query = (df.writeStream
             .foreachBatch(write_batch)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime="30 seconds")
             .start())
    print(f"[bronze] streaming demarre sur {BRONZE_PATH}", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
