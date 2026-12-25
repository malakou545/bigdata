"""
ML — entrainement Spark MLlib + suivi MLflow.

Lit gold.features, entraine un GradientBoostedTrees (classification binaire
fraude / non-fraude), evalue (AUC, PR-AUC, matrice de confusion) et enregistre
le modele dans MLflow (experimentation `aml-fraud`, registre `aml-fraud-model`,
alias Production).

Decoupage temporel : train sur step < 600, test sur step >= 600 (pas de
fuite temporelle).
"""
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root  # noqa: E402
import feature_cols  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

ROOT = lakehouse_root()
MODEL_NAME = "aml-fraud-model"
EXPERIMENT = "aml-fraud"
TRAIN_MAX_STEP = 600


def main() -> None:
    import mlflow
    import mlflow.spark
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                     MulticlassClassificationEvaluator)
    from pyspark.ml.functions import vector_to_array

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment(EXPERIMENT)

    spark = get_spark("ml-train")
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.format("delta").load(f"{ROOT}/gold/features")
    # dedup sur le contenu PaySim d'origine : les rejeux Kafka creent des
    # doublons (nouvel event_id, meme contenu) — aucun doublon train/test.
    df = df.dropDuplicates(["content_key"])
    data = feature_cols.prepare_features(df) \
        .withColumn("weight", F.when(F.col("label") == 1,
                                                  F.lit(30.0))
                    .otherwise(F.lit(1.0)))

    # sous-echantillonnage du TRAIN uniquement (toutes les fraudes + 2 % des
    # legitimes) ; le test garde le taux de fraude reel de la periode.
    train = data.filter(f"step < {TRAIN_MAX_STEP}") \
        .sampleBy("label", fractions={0: 0.02, 1: 1.0}, seed=42).cache()
    test = data.filter(f"step >= {TRAIN_MAX_STEP}")
    print(f"[ml] train={train.count()} test={test.count()}", flush=True)

    gbt = GBTClassifier(labelCol="label", featuresCol="features",
                        maxIter=60, maxDepth=5, stepSize=0.08,
                        weightCol="weight", seed=42)

    t0 = time.time()
    with mlflow.start_run(run_name=f"gbt-{int(t0)}") as run:
        model = gbt.fit(train)
        pred = model.transform(test)

        auc_eval = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
        pr_eval = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")
        acc_eval = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")

        auc = auc_eval.evaluate(pred)
        pr_auc = pr_eval.evaluate(pred)
        acc = acc_eval.evaluate(pred)

        # matrice de confusion au seuil 0.5
        scored = pred.withColumn(
            "pred_label",
            F.when(vector_to_array(F.col("probability"))[1] >= 0.5, 1)
            .otherwise(0))
        tp = scored.filter("label = 1 AND pred_label = 1").count()
        fp = scored.filter("label = 0 AND pred_label = 1").count()
        fn = scored.filter("label = 1 AND pred_label = 0").count()
        tn = scored.filter("label = 0 AND pred_label = 0").count()
        precision = tp / (tp + fp) if (tp + fp) else 0.0
        recall = tp / (tp + fn) if (tp + fn) else 0.0

        mlflow.log_params({"model": "GBTClassifier", "maxIter": 60,
                           "maxDepth": 5, "train_max_step": TRAIN_MAX_STEP,
                           "weight_fraud": 30.0})
        mlflow.log_metrics({"auc": auc, "pr_auc": pr_auc, "accuracy": acc,
                            "precision": precision, "recall": recall,
                            "tp": tp, "fp": fp, "fn": fn, "tn": tn,
                            "train_seconds": time.time() - t0})
        mlflow.spark.log_model(model, "model",
                               registered_model_name=MODEL_NAME)
        run_id = run.info.run_id

    # alias Production sur le dernier run enregistre
    from mlflow.tracking import MlflowClient
    client = MlflowClient()
    latest = client.get_latest_versions(MODEL_NAME, stages=["None"])
    if latest:
        client.set_registered_model_alias(MODEL_NAME, "Production", latest[0].version)
        print(f"[ml] alias Production -> version {latest[0].version}", flush=True)

    print(f"[ml] AUC={auc:.4f} PR-AUC={pr_auc:.4f} Acc={acc:.4f} "
          f"P={precision:.4f} R={recall:.4f}", flush=True)
    print(f"[ml] run_id={run_id}", flush=True)


if __name__ == "__main__":
    main()
