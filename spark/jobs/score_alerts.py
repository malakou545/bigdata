"""
ML — scoring temps reel (batch micro-cycle) + table d'alertes.

Charge le modele depuis MLflow (registre `aml-fraud-model`, alias
Production), score les transactions recentes de gold.features et ecrit
les alertes dans gold.alerts (Delta) + synchro Postgres pour Superset.

Le scoring tourne a chaque cycle Airflow (ex. toutes les 5 min) ->
dimension "presque temps reel" pour la demo ; le flux Kafka sous-jacent
reste continu.
"""
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root  # noqa: E402
import feature_cols  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from delta.tables import DeltaTable  # noqa: E402

ROOT = lakehouse_root()
GOLD = f"{ROOT}/gold"
MODEL_NAME = "aml-fraud-model"
ALERT_THRESHOLD = float(os.environ.get("ALERT_THRESHOLD", "0.5"))
LOOKBACK_STEPS = int(os.environ.get("SCORE_LOOKBACK_STEPS", "72"))  # ~3 jours simules

PG_URL = (f"jdbc:postgresql://{os.environ.get('PGHOST','postgres')}:5432/"
          f"{os.environ.get('PGDB','bank')}")
SYNC_PG = os.environ.get("SYNC_PG", "true").lower() == "true"


def load_model():
    import mlflow
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    import mlflow.spark
    try:
        model = mlflow.spark.load_model(f"models:/{MODEL_NAME}@Production")
        uri = f"models:/{MODEL_NAME}@Production"
    except Exception as e:  # noqa: BLE001
        print(f"[score] alias Production absent ({e}), fallback latest", flush=True)
        versions = mlflow.search_registered_models()
        model = mlflow.spark.load_model(f"models:/{MODEL_NAME}/latest")
        uri = f"models:/{MODEL_NAME}/latest"
    return model, uri


def main() -> None:
    spark = get_spark("ml-score")
    spark.sparkContext.setLogLevel("WARN")

    feat = spark.read.format("delta").load(f"{GOLD}/features")
    if feat.isEmpty():
        print("[score] gold.features vide", flush=True)
        return

    max_step = feat.agg(F.max("step")).first()[0]
    recent = feat.filter(F.col("step") >= max_step - LOOKBACK_STEPS)
    print(f"[score] scoring {recent.count()} transactions (step >= {max_step - LOOKBACK_STEPS})",
          flush=True)

    model, model_uri = load_model()
    data = feature_cols.prepare_features(recent)
    pred = model.transform(data)

    alerts = (pred.withColumn("fraud_probability",
                              vector_to_array(F.col("probability"))[1])
              .withColumn("pred_label", F.when(F.col("fraud_probability") >= ALERT_THRESHOLD, 1).otherwise(0))
              .filter(F.col("fraud_probability") >= ALERT_THRESHOLD * 0.5)  # top suspects
              .select("event_id", "step", "tx_ts", "tx_hour", "type",
                      "nameOrig", "nameDest", "is_merchant_dest",
                      "amount", "amount_log", "prior_tx_count", "prior_amount_sum",
                      "fraud_probability", "pred_label",
                      "label")
              .withColumn("alert_ts", F.current_timestamp())
              .withColumn("model", F.lit(model_uri)))

    path = f"{GOLD}/alerts"
    if DeltaTable.isDeltaTable(spark, path):
        tgt = DeltaTable.forPath(spark, path)
        (tgt.alias("t").merge(alerts.alias("s"), "t.event_id = s.event_id")
           .whenMatchedUpdateAll()
           .whenNotMatchedInsertAll()
           .execute())
    else:
        alerts.write.format("delta").mode("overwrite").save(path)

    n_alerts = alerts.count()
    n_high = alerts.filter(F.col("fraud_probability") >= ALERT_THRESHOLD).count()
    print(f"[score] {n_alerts} suspects, {n_high} alertes (seuil {ALERT_THRESHOLD})",
          flush=True)

    if SYNC_PG and n_alerts:
        top = alerts.filter(F.col("fraud_probability") >= ALERT_THRESHOLD) \
                      .orderBy(F.desc("fraud_probability")).limit(5000)
        (top.write.format("jdbc")
           .option("url", PG_URL)
           .option("dbtable", "gold.alerts")
           .option("user", os.environ.get("PGUSER", "aml"))
           .option("password", os.environ.get("PGPASSWORD", "aml"))
           .option("driver", "org.postgresql.Driver")
           .mode("overwrite")
           .save())
        print("[score] sync postgres gold.alerts", flush=True)


if __name__ == "__main__":
    main()
