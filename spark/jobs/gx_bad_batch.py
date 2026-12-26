"""Test GX — injecte UN lot de transactions invalides (type hors
ensemble, montant negatif) dans Bronze, puis silver.py doit mettre le
lot en quarantaine et sortir en code 1 SANS rien ecrire dans Silver.

A executer UNIQUEMENT sur un bucket de test (jamais lakehouse-sample) :

  # 1. creer le bucket si besoin
  awslocal s3 mb s3://lakehouse-evidence
  # 2. injecter le lot invalide
  docker exec -e LAKEHOUSE_BUCKET=lakehouse-evidence aml-bigdata-spark-1 \\
    /opt/spark/bin/spark-submit --master local[2] \\
    /opt/aml/jobs/gx_bad_batch.py
  # 3. silver.py doit echouer (exit 1) et quarantainer le lot
  docker exec -e LAKEHOUSE_BUCKET=lakehouse-evidence \\
    -e TX_TOPIC=transactions_sample aml-bigdata-spark-1 \\
    /opt/spark/bin/spark-submit --master local[2] /opt/aml/jobs/silver.py
  # 4. verifier : silver/transactions absent, silver/quarantine/* present
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    LongType, StringType, StructField, StructType,
)

PAYLOAD = {
    "event_id": "evt-gx-bad-1",
    "step": 10,
    "type": "HACK",          # hors ensemble TX_TYPES
    "amount": -500.0,        # montant negatif
    "nameOrig": "A",
    "oldbalanceOrg": 0.0,
    "newbalanceOrg": 0.0,
    "nameDest": "B",
    "oldbalanceDest": 0.0,
    "newbalanceDest": 0.0,
    "isFraud": False,
}

SCHEMA = StructType([
    StructField("topic", StringType()),
    StructField("msg_key", StringType()),
    StructField("payload", StringType()),
    StructField("timestamp", LongType()),
    StructField("partition", LongType()),
    StructField("offset", LongType()),
    StructField("event_date", StringType()),
    StructField("ingested_at", StringType()),
])


def main():
    spark = get_spark("gx-bad-inject")
    df = spark.createDataFrame(
        [("transactions_sample", "k1", json.dumps(PAYLOAD), 1, 0, 0,
          "2024-01-01", "2024-01-01 00:00:00")], SCHEMA)
    path = f"{lakehouse_root()}/bronze/events"
    df.write.format("delta").mode("append").save(path)
    print(f"[inject] lot invalide ecrit dans {path}", flush=True)


if __name__ == "__main__":
    main()
