"""
DAG principal AML — orchestration MLOps de la chaine medaillon.

Cycle toutes les 10 min :
  silver_transform -> gx_validate -> gold_aggregates -> [score_alerts, ml_train]

Les taches Spark sont executees dans le conteneur `spark` via docker exec
(le spark-submit tourne en local[*] dans ce conteneur).

OpenLineage : le provider Airflow emet automatiquement des evenements de
lineage vers Marquez (catalogue de metadonnees).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

import os

# Table (et non Dataset) : c'est le seul type que l'extracteur
# OpenLineage du provider convertit en dataset OL -> edges Marquez.
from airflow.lineage.entities import Table

SPARK_CONTAINER = os.environ.get("SPARK_CONTAINER", "spark")
if SPARK_CONTAINER == "spark":
    # resolution dynamique du nom reel du conteneur (compose prefixe le projet)
    import subprocess
    out = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"],
        capture_output=True, text=True).stdout.split()
    SPARK_CONTAINER = next((n for n in out if n.endswith("-spark-1")), "spark")
JOBS_DIR = "/opt/aml/jobs"

# Cible du pipeline : echantillon 10% (topic transactions_sample,
# bucket lakehouse-sample). Surchargeable via variables d'environnement
# du conteneur airflow (AML_BUCKET / AML_TX_TOPIC / AML_TOPIC_PATTERN).
AML_BUCKET = os.environ.get("AML_BUCKET", "lakehouse-sample")
AML_TX_TOPIC = os.environ.get("AML_TX_TOPIC", "transactions_sample")
AML_TOPIC_PATTERN = os.environ.get(
    "AML_TOPIC_PATTERN", r"transactions_sample|bank\.public\..*")
BASE_ENVS = {
    "LAKEHOUSE_BUCKET": AML_BUCKET,
    "TX_TOPIC": AML_TX_TOPIC,
    "TOPIC_PATTERN": AML_TOPIC_PATTERN,
}


def spark_job(job: str, args: str = "", master: str = "local[2]",
              extra_env=None) -> str:
    envs = {**BASE_ENVS, **(extra_env or {})}
    env_part = " ".join(f'-e "{k}={v}"' for k, v in envs.items())
    return (
        f"docker exec {env_part} {SPARK_CONTAINER} /opt/spark/bin/spark-submit "
        f"--master {master} --conf spark.sql.shuffle.partitions=8 "
        f"{JOBS_DIR}/{job}.py {args}"
    )


def ds(path: str) -> Table:
    database, _, name = path.partition("/")
    return Table(cluster=f"s3a://{AML_BUCKET}", database=database, name=name)


BRONZE_DS = ds("bronze/events")
SILVER_TX_DS = ds("silver/transactions")
SILVER_CDC_DS = [ds(f"silver/{t}")
                 for t in ("clients", "accounts", "wire_transfers")]
GOLD_DS = [ds(f"gold/{t}") for t in
           ("kpi_hourly", "kpi_daily", "account_stats", "wire_daily",
            "tx_cube", "features")]
GX_DS = ds("gold/gx_validation_result")
ALERTS_DS = ds("gold/alerts")
MODEL_DS = Table(cluster="mlflow", database="registry",
                 name="aml-fraud-model")


default_args = {
    "owner": "aml-team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

with DAG(
    dag_id="aml_pipeline",
    description="Pipeline decisionnel AML : Silver -> GX -> Gold -> ML -> Alertes",
    schedule="*/10 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["aml", "medallion", "mlops"],
) as dag:

    silver = BashOperator(
        task_id="silver_transform",
        bash_command=spark_job("silver"),
        inlets=[BRONZE_DS],
        outlets=[SILVER_TX_DS] + SILVER_CDC_DS,
    )

    gx = BashOperator(
        task_id="gx_validate",
        bash_command=spark_job("gx_validate"),
        inlets=[SILVER_TX_DS],
        outlets=[GX_DS],
    )

    gold = BashOperator(
        task_id="gold_aggregates",
        bash_command=spark_job("gold", extra_env={"SYNC_PG": "false"}),
        inlets=[SILVER_TX_DS] + SILVER_CDC_DS,
        outlets=GOLD_DS,
    )

    score = BashOperator(
        task_id="score_alerts",
        bash_command=spark_job("score_alerts"),
        inlets=[ds("gold/features")],
        outlets=[ALERTS_DS],
    )

    resync = BashOperator(
        task_id="pg_resync_gold",
        # SYNC_PG=false dans gold.py : Postgres gold.* n'est alimente que
        # par cette tache, qui reecrit les tables depuis Delta (JDBC overwrite)
        bash_command=spark_job("pg_resync_gold"),
        inlets=GOLD_DS + [ALERTS_DS],
    )

    train = BashOperator(
        task_id="ml_train",
        bash_command=spark_job("ml_train", master="local[*]"),
        inlets=[ds("gold/features")],
        outlets=[MODEL_DS],
    )

    silver >> gx >> gold >> [score, train]
    score >> resync


# ---------------------------------------------------------------------------
# DAG de rejeu Kappa : relit tout Kafka depuis le debut et reinsere en Bronze.
# A declencher manuellement pour demontrer le reprocessing (meme code que le
# streaming : un seul chemin de traitement).
# ---------------------------------------------------------------------------
with DAG(
    dag_id="aml_kappa_replay",
    description="Rejeu Kappa : re-lit Kafka (offset earliest) -> Bronze -> Silver -> Gold",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["aml", "kappa", "replay"],
) as replay_dag:

    backfill = BashOperator(
        task_id="bronze_backfill",
        bash_command=spark_job("backfill_bronze", master="local[*]"),
        outlets=[BRONZE_DS],
    )
    silver_r = BashOperator(
        task_id="silver_reprocess",
        # rejeu complet : on repart du journal Kafka dans son integralite
        bash_command=spark_job("silver", extra_env={"SILVER_FULL_REBUILD": "1"}),
        inlets=[BRONZE_DS],
        outlets=[SILVER_TX_DS] + SILVER_CDC_DS,
    )
    gold_r = BashOperator(
        task_id="gold_rebuild",
        bash_command=spark_job("gold", extra_env={"SYNC_PG": "false"}),
        inlets=[SILVER_TX_DS] + SILVER_CDC_DS,
        outlets=GOLD_DS,
    )
    backfill >> silver_r >> gold_r
