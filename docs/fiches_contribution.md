# Fiches de contribution individuelle

> À compléter par chaque membre (qui a fait quoi). Modèle :

## Membre 1 — Ingestion & Lakehouse / Qualité

- Producteur PaySim → Kafka (`python/producer.py`), CDC Postgres
  (`python/cdc_writer.py`, `postgres/init.sql`, connecteur Debezium).
- Bronze streaming + backfill (`spark/jobs/bronze_stream.py`,
  `backfill_bronze.py`).
- Silver : nettoyage, typage, dédup, pseudonymisation RGPD, merges Delta
  (`spark/jobs/silver.py`).
- Qualité Great Expectations (`spark/jobs/gx_validate.py`).
- Infrastructure : `docker-compose.yml` (Kafka, Connect, Postgres, LocalStack),
  `scripts/setup_connectors.sh`, `scripts/download_dataset.sh`.

**Fichiers clés** : `python/*`, `spark/jobs/{bronze_stream,backfill_bronze,silver,gx_validate,common}.py`,
`postgres/*`, `debezium/*`, `scripts/*`

## Membre 2 — Analytics & ML

- Gold : KPI, profils de risque, stats virements, features ML
  (`spark/jobs/gold.py`).
- Feature engineering (`spark/jobs/feature_cols.py`).
- Entraînement GBT + MLflow (`spark/jobs/ml_train.py`), scoring &
  alertes (`spark/jobs/score_alerts.py`), synchro Postgres.

**Fichiers clés** : `spark/jobs/{gold,ml_train,score_alerts,feature_cols}.py`

## Membre 3 — Orchestration, Visualisation & Gouvernance

- DAG Airflow pipeline + replay Kappa (`airflow/dags/aml_pipeline.py`),
  image Airflow (`airflow/Dockerfile`), OpenLineage.
- Superset : config + création auto connexion/datasets/dashboard
  (`superset/*`).
- Grafana + Prometheus + exporters (`config/*`).
- Marquez (catalogue), RGPD (rétention, pseudonymisation), rapport,
  slides, README, proposition.

**Fichiers clés** : `airflow/*`, `superset/*`, `config/*`, `docs/*`, `README.md`

---

### Répartition effective (si travail solo ou binôme)

| Tâche | Réalisé par |
|-------|-------------|
| | |
