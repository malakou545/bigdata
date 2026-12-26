# Scénario de démonstration en direct (~15 min)

> **Cible de la démo** : `lakehouse-sample` (échantillon 10 % PaySim,
> seed 42 — `scripts/make_sample.py`) + topic `transactions_sample` +
> topics CDC `bank.public.*`. Le bucket `lakehouse` contient le
> backfill complet 7,2M (Bronze) et reste disponible.

## 0. Préparation (avant la démo)

```bash
cd big
make full                       # stack + Marquez
docker exec aml-bigdata-airflow-1 airflow dags unpause aml_pipeline
# producteur sur l'echantillon (optionnel, flux continu) :
docker exec aml-bigdata-producer-1 python /app/producer.py \
  --csv /data/paysim_sample10.csv --topic transactions_sample || true
```

Vérifier que les dashboards sont peuplés :
`metabase_setup.py` a tourné une fois Gold écrit — sinon :

```bash
docker exec aml-bigdata-metabase-init-1 python /app/metabase_setup.py || true
# (ou relancer le service : docker compose up metabase-init)
```

## 1. Ingestion en flux (2 min)

- `docker logs -f aml-bigdata-producer-1` → PaySim → Kafka `transactions_sample`
  (replay de l'échantillon 10 %).
- `docker logs -f aml-bigdata-cdc-writer-1` → écritures Postgres core
  banking (clients, comptes, virements LCB-FT) captées par Debezium →
  `bank.public.{clients,accounts,wire_transfers}` (ingérées dans
  `lakehouse-sample` : silver clients 34 388, accounts 42 202,
  wire_transfers 74 328).
- `docker exec aml-bigdata-kafka-1 kafka-console-consumer --bootstrap-server
  localhost:9092 --topic bank.public.wire_transfers --from-beginning --max-messages 3`
  → enveloppes Debezium (op, ts_ms, after).

## 2. Lakehouse + qualité (3 min)

- `awslocal s3 ls s3a://lakehouse-sample/bronze/events` (via spark container
  ou awslocal) → Bronze brut, partitionné par jour, avec `ingested_at`
  et `topic` (source) sur chaque message.
- `docker exec -e LAKEHOUSE_BUCKET=lakehouse-sample aml-bigdata-spark-1 python3 /opt/aml/jobs/gx_validate.py`
  → suite Great Expectations sur Silver (rapport JSON dans
  `gold/gx_validation_result`).
- Montrer `silver/quarantine/` si un lot a été rejeté (payload + raison).

## 3. Gold + cube analytique (2 min)

```bash
docker exec -e LAKEHOUSE_BUCKET=lakehouse-sample aml-bigdata-spark-1 python3 /opt/aml/jobs/gold.py
```

- Spark SQL : `SELECT * FROM gold.tx_cube WHERE g_day=0 AND g_hour=0 ...`
  → cube GROUPING SETS (jour/heure/type/fraude + totaux).
- Postgres : `psql -U aml -d bank -c "SELECT * FROM gold.kpi_daily LIMIT 5"`.

> **Resync Postgres** : le DAG `aml_pipeline` exécute `gold.py` avec
> `SYNC_PG=false` (Delta = source de vérité) **puis** la tâche
> `pg_resync_gold` réécrit `gold.*` dans Postgres depuis Delta après le
> scoring — Metabase reste synchronisé à chaque cycle du DAG. Pour un
> resync manuel (sur l'hôte, voir README « Exécution sur l'hôte ») :
>
> ```bash
> LAKEHOUSE_BUCKET=lakehouse-sample python spark/jobs/pg_resync_gold.py
> ```
>
> Metabase se connecte avec le rôle **lecture seule** `metabase_ro`
> (script `postgres/metabase_ro.sql`, `SELECT` seul sur `gold.*`) :
> un `DELETE`/`UPDATE` est refusé par PostgreSQL.

## 4. Machine Learning + MLOps (3 min)

```bash
docker exec -e LAKEHOUSE_BUCKET=lakehouse-sample -e MLFLOW_TRACKING_URI=http://mlflow:5000 aml-bigdata-spark-1 python3 /opt/aml/jobs/ml_train.py
docker exec -e LAKEHOUSE_BUCKET=lakehouse-sample aml-bigdata-spark-1 python3 /opt/aml/jobs/score_alerts.py
```

- MLflow `http://localhost:5000` → expérience `aml-fraud` : AUC, PR-AUC,
  précision/rappel, matrice de confusion ; modèle enregistré + alias
  `Production`.
- `gold.alerts` → transactions scorées à risque.
- Airflow `http://localhost:8080` → DAG `aml_pipeline` : toutes les
  tâches `success` de bout en bout ; OpenLineage → Marquez.

## 5. Rejeu Kappa (3 min)

```bash
docker exec aml-bigdata-airflow-1 airflow dags trigger aml_kappa_replay
# ou : make spark-job JOB=backfill_bronze puis silver (SILVER_FULL_REBUILD=1) + gold
```

- Le journal Kafka est relu depuis `earliest` → Bronze → Silver → Gold.
- Comparer les KPI avant/après : identiques (dédup `content_key`
  idempotente) — la logique est unique, seul le rejeu change.
- Limite : rétention Kafka **14 j** (`retention.ms=1209600000`) — au-delà,
  le journal est purgé et le rejeu complet devient impossible (d'où
  l'archivage Bronze en Delta).

## 6. Restitution (2 min)

- **Metabase** `http://localhost:8088` → dashboard « AML — Pilotage LCB-FT »
  (connexion `gold_pg` sur le schéma `gold` Postgres).
- **Grafana** `http://localhost:3000` → dashboard `aml-realtime`
  (lag Kafka, débit producer, requêtes Postgres).
- **Marquez** `http://localhost:3001` → graphe de lignage OpenLineage
  (datasets bronze/silver/gold, jobs Airflow).

## 7. Gouvernance (1 min)

- PII : `silver.clients` ne contient que des hash SHA-256 + `birth_year`
  (requête `SELECT * FROM silver.clients LIMIT 3` — pas de nom/email).
- Secrets : `.env` gitignoré, `grep -r "password" --include="*.py"` ne
  remonte que des valeurs par défaut documentées.
- `docs/ETAT.md` : journal d'avancement factuel.
