# AML BigData — Plateforme décisionnelle Anti-Blanchiment (LCB-FT)

Plateforme décisionnelle de bout en bout pour la **détection de blanchiment
d'argent et de financement du terrorisme** : ingestion en flux, lakehouse
Delta Lake (médaillon Bronze/Silver/Gold), qualité Great Expectations,
analytics Spark SQL, Machine Learning Spark MLlib + MLflow, orchestration
Airflow, dashboards Metabase, monitoring Grafana et gouvernance (Marquez
OpenLineage + RGPD).

> **Architecture : Kappa** — un seul chemin de traitement (stream Kafka),
> le rejeu s'effectue en relisant le journal Kafka. Justification complète
> dans `docs/architecture.md` et `docs/rapport.md`.

## Vue d'ensemble

```
 Sources                        Ingestion                 Lakehouse (Delta/LocalStack)
 ┌──────────────┐   replay CSV   ┌──────────┐            ┌─────────────────────────┐
 │ PaySim.csv   │ ─────────────► │ producer │ ────────►  │ Bronze  events (brut)   │
 │ 6,36 M tx    │  topic         └──────────┘            │ Silver  transactions,   │
 └──────────────┘  "transactions"                        │         clients (hash), │
                                                       │         accounts,        │
 Postgres core      cdc_writer      Debezium    ┌────► │         wire_transfers  │
 banking (PII)  ──► (virements,      (Connect)    │      │ Gold    kpi_*, features│
 clients/accounts/  comptes, KYC)   topics       │      │        alerts           │
 wire_transfers                          bank.    │      └───────────┬─────────────┘
                                                       ▲              │
                                                       │        Spark jobs (Airflow)
                                                       │              │
 Services : Kafka(KRaft) · Connect/Debezium · Postgres · LocalStack(S3) · Spark ·
           Airflow · MLflow · Metabase · Grafana · Prometheus · Marquez
```

## Démarrage rapide

Prérequis : Docker Desktop (≥ 8 Go RAM alloués, 16 Go recommandés), Git,
Python 3.11+.

```bash
# 1. Dataset public PaySim (~470 Mo, CC BY-SA 4.0, miroir HuggingFace)
./scripts/download_dataset.sh          # ou bash scripts/download_dataset.sh sous Windows

# 2. Configuration
cp .env.example .env

# Démarrage rapide (ou : make full / make dev)
docker compose up -d --build    # stack de base
docker compose --profile catalog up -d   # + Marquez (catalogue)

# 4. Initialisation (une fois les conteneurs sains)
bash scripts/setup_connectors.sh       # enregistre le connecteur Debezium
```

### URLs locales

| Service      | URL                              | Identifiants            |
|--------------|----------------------------------|-------------------------|
| Metabase     | http://localhost:8088             | admin@aml.local / voir `.env` |
| Grafana      | http://localhost:3000             | admin / admin           |
| Airflow      | http://localhost:8080             | airflow / voir `.env`   |
| MLflow       | http://localhost:5000             | —                       |
| Marquez API  | http://localhost:5001             | —                       |
| Marquez Web  | http://localhost:3001             | —                       |
| LocalStack   | http://localhost:4566 (S3 API)    | test / test             |
| Kafka (ext.) | localhost:9092                    | PLAINTEXT               |
| Spark UI     | http://localhost:4040             | —                       |

## Pipeline de données

| Couche | Contenu | Écriture |
|--------|---------|----------|
| **Bronze** | Events bruts Kafka (topic, key, value, timestamp) — aucune transformation | `bronze_stream.py` (Structured Streaming, continu) + `backfill_bronze.py` (rejeu) |
| **Silver** | Transactions typées/dédupliquées, clients **pseudonymisés** (SHA-256 + sel), virements enrichis (flags smurfing/risque) | `silver.py` (batch incrémental par watermark, merge Delta idempotent) |
| **Gold** | `kpi_hourly`, `kpi_daily`, `account_stats`, `wire_daily`, `tx_cube` (cube Spark SQL GROUPING SETS), `features` (ML) | `gold.py` + `score_alerts.py`, synchro JDBC → Postgres `gold.*` |

Le contrôle qualité **Great Expectations** (`gx_gate()` dans `silver.py`)
s'exécute **avant** chaque écriture Silver : si la suite échoue ou si GX ne
peut pas tourner, le lot est isolé dans `silver/quarantine/<table>/` et le
job sort en erreur — aucun fallback silencieux. `gx_validate.py` rejoue la
même suite en audit post-écriture (unicité `content_key`).

## Machine Learning

- **Features** (`gold.features`) : montant (log), type de transaction
  (one-hot), heure/jour simulés, indicateur marchand, **historique glissant
  du donneur** (nombre et montant des transactions antérieures — feature
  engineering métier). Les **colonnes de solde PaySim et leurs dérivées
  sont exclues** (fuite vers le label `isFraud`). Dédup sur `content_key`
  (contenu PaySim d'origine) avant split — aucun doublon train/test.
- **Modèle** : `GBTClassifier` Spark MLlib, `weightCol` pour compenser le
  déséquilibre (0,13 % de fraude dans PaySim), split temporel
  (train step < 600 / test ≥ 600, pas de fuite).
- **MLOps** : tracking MLflow (expérience `aml-fraud`), registre
  `aml-fraud-model` avec alias `Production`, scoring planifié par Airflow
  → table `gold.alerts` → dashboard Superset.

## Orchestration

- `aml_pipeline` : DAG Airflow `*/10 min` — silver → gx → gold →
  [score_alerts, ml_train]. Exécution des jobs Spark via `docker exec`
  dans le conteneur `spark`.
- `aml_kappa_replay` : DAG manuel — rejoue tout Kafka (offset earliest)
  dans Bronze puis reconstruit Silver/Gold : **démonstration Kappa**.
- **OpenLineage** : le provider Airflow émet le lignage vers Marquez.

## Gouvernance et RGPD

- **Catalogue de métadonnées** : Marquez (OpenLineage) — graphe de lignage
  datasets/jobs; Great Expectations produit des data docs; MLflow tient le
  registre des modèles.
- **RGPD** : les tables `clients` (Postgres, source CDC) contiennent des
  données personnelles (nom, email, téléphone, naissance). En Silver, les
  PII sont **pseudonymisées** (SHA-256 + sel `PII_SALT`) et les dates de
  naissance réduites à l'année — minimisation. Le lakehouse ne conserve que
  des identifiants métier (`client_ref`, `account_ref`) et des hash.
- **Rétention** : Kafka 7 jours (`KAFKA_LOG_RETENTION_HOURS=168`), Bronze
  partitionné par jour (purgeable par `event_date`), Postgres pour les
  données opérationnelles.
- **Sécurité** : credentials dans `.env` (non commité), bucket S3 privé (LocalStack),
  ports exposés en local uniquement.

## Structure du dépôt

```
.
├── docker-compose.yml          # stack complete (profils : catalog, superset)
├── Makefile                    # make dev|full|spark-job JOB=...|test|lint
├── .env.example                # tous les secrets (jamais commité)
├── data/raw/paysim.csv         # dataset public (gitignoré, ~470 Mo)
├── python/                     # producer.py, cdc_writer.py
├── spark/jobs/                 # bronze_stream, backfill_bronze, silver
│                               # (gate GX + quarantaine), gx_validate,
│                               # gold (cube GROUPING SETS), ml_train,
│                               # score_alerts, dedup_tx, feature_cols
├── airflow/dags/aml_pipeline.py
├── metabase/metabase_setup.py  # provisionnement auto (connexion, dashboard)
├── config/{prometheus,grafana,marquez}/
├── postgres/init.sql           # core banking + schema gold
├── tests/                      # tests smoke (pytest)
├── scripts/                    # dataset, connecteurs
└── docs/                       # proposition, architecture, rapport, slides,
                                # ETAT.md (journal d'avancement)
```

## Commandes utiles

```bash
# État de la stack
docker compose ps

# Logs d'un service
docker compose logs -f bronze-stream spark airflow

# Rejeu Kappa (reprocessing complet depuis Kafka)
docker compose exec airflow airflow dags trigger aml_kappa_replay

# Job Spark manuel (nom réel du conteneur : aml-bigdata-spark-1)
make spark-job JOB=gold
# ou
docker exec aml-bigdata-spark-1 /opt/spark/bin/spark-submit --master local[*] \
  /opt/aml/jobs/gold.py

# Tests unitaires (sans Docker)
make test

# Explorer Bronze (Delta sur LocalStack S3)
docker exec spark python - <<'EOF'
# spark-shell / pyspark disponible dans le conteneur spark
EOF
```

## Exécution des jobs Spark sur l'hôte (sans conteneur)

Si Docker Desktop est instable ou trop chargé, les jobs Spark peuvent
tourner **directement sur l'hôte** pendant que l'infrastructure
(Kafka, Postgres, LocalStack, Marquez…) reste dans Docker. C'est le mode
utilisé pour les runs de validation du 25/12 (Silver 2,87M lignes, Gold).

Prérequis : Java 17, Python 3.11+ avec `pyspark`, `delta-spark`,
`great_expectations`, et les jars Spark dans `.spark-jars-min/`
(extraits de l'image `aml-spark` + `hadoop-aws` + `winutils.exe`/
`hadoop.dll` dans `.hadoop/bin` pour Windows).

```powershell
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.15.6-hotspot"
$env:JAVA_TOOL_OPTIONS = "-Djava.library.path=C:\Users\malak\Desktop\big\.hadoop\bin"
$env:HADOOP_HOME = "C:\Users\malak\Desktop\big\.hadoop"
$env:AML_JARS_DIR = ".spark-jars-min"
$env:SPARK_MASTER = "local[2]"
$env:SPARK_EXTRA_CONF = "spark.sql.shuffle.partitions=8,spark.driver.memory=3g"
$env:KAFKA_BOOTSTRAP = "localhost:9092"
$env:S3_ENDPOINT = "http://localhost:4566"
$env:AWS_ACCESS_KEY_ID = "test"; $env:AWS_SECRET_ACCESS_KEY = "test"
$env:PGHOST = "localhost"; $env:PGUSER = "aml"; $env:PGPASSWORD = "aml"

python spark/jobs/backfill_bronze.py --limit 3000000
python spark/jobs/silver.py            # SILVER_FULL_REBUILD=1 pour un rejeu
python spark/jobs/gold.py
python scripts/evidence.py             # métriques de preuve (split, dedup, GX)
```

`common.py` lit `AML_JARS_DIR`, `SPARK_EXTRA_CONF`, `PGHOST`, `PGDB`,
`S3_ENDPOINT`, `LAKEHOUSE_BUCKET` — aucun chemin en dur vers Docker.
Le mode hôte a été nécessaire car Docker Desktop crashait quand le
disque C: était plein (cause racine identifiée : VHDX WSL sans espace).

## Limites connues

- Le scoring ML tourne en micro-batch (cycle Airflow) et non en continu ;
  le flux Kafka sous-jacent est continu — suffisant pour la demo.
- `docker exec` depuis Airflow couple l'orchestrateur au runtime Docker
  local (acceptable en environnement pédagogique, à remplacer par un
  cluster Spark/K8s en production).
- PaySim est un dataset **simulé** (agent-based) — pas de données bancaires
  réelles ; le jeu `wire_transfers` (Debezium) compense avec des scénarios
  LCB-FT explicites.
- Le bucket `lakehouse-sample` (topic `transactions_sample`) contient un
  **échantillon aléatoire de 10 % de PaySim (seed 42)**, recréable via
  `python scripts/make_sample.py --input data/raw/paysim.csv
  --output data/raw/paysim_sample10.csv` : il valide la chaîne
  Bronze→Silver→Gold (transactions + CDC `bank.public.*`), le split
  temporel et le ML, mais ne couvre pas le volume complet 6,36M.
  Le DAG `aml_pipeline` cible ce bucket (variables `AML_BUCKET` /
  `AML_TX_TOPIC` surchargeables).
- LocalStack (S3) reste le maillon fragile : les snapshots ne sont
  écrits qu'à l'arrêt gracieux (`stop_grace_period: 300s`) — Kafka est
  la source de vérité pour tout rejeu.
- **Postgres `gold.*` est synchronisé par le DAG** : `gold.py` tourne
  avec `SYNC_PG=false` (Delta reste la source de vérité) et la tâche
  `pg_resync_gold` (`spark/jobs/pg_resync_gold.py`, après
  `score_alerts`) réécrit `kpi_daily`, `kpi_hourly` (sans
  `tx_day`/`tx_hour`, comme `gold.py`), `wire_daily`, `tx_cube` et
  `alerts` (filtrées `fraud_probability >= ALERT_THRESHOLD`, même
  sémantique que `score_alerts`) en JDBC `overwrite`. Pour un resync
  manuel hors DAG (mode hôte, mêmes variables d'environnement que
  ci-dessus) :

  ```bash
  LAKEHOUSE_BUCKET=lakehouse-sample python spark/jobs/pg_resync_gold.py
  ```

- **Metabase se connecte en lecture seule** : le rôle PostgreSQL
  `metabase_ro` (créé par `postgres/metabase_ro.sql`, idempotent,
  mot de passe `METABASE_RO_PASSWORD` dans `.env`) n'a que `SELECT`
  sur `gold.*` + `ALTER DEFAULT PRIVILEGES` pour survivre aux
  réécritures JDBC. À appliquer sur une install neuve :

  ```bash
  docker exec -i aml-bigdata-postgres-1 psql -U aml -d bank \
    -v mb_pass="$METABASE_RO_PASSWORD" -f - < postgres/metabase_ro.sql
  ```

- **Gate GX avant écriture Silver** : `silver.py` exécute la suite
  GX sur chaque lot (transactions + les 3 tables CDC : non-nullité
  des clés/`amount`/`balance`, domaines de valeurs) AVANT le merge
  Delta ; en cas d'échec le lot part en quarantaine
  (`silver/quarantine/<table>`) et le job sort en code 1 — rien
  n'entre dans Silver. Test rejouable sur un bucket dédié :

  ```bash
  awslocal s3 mb s3://lakehouse-evidence   # une seule fois
  docker exec -e LAKEHOUSE_BUCKET=lakehouse-evidence aml-bigdata-spark-1 \
    /opt/spark/bin/spark-submit --master local[2] /opt/aml/jobs/gx_bad_batch.py
  docker exec -e LAKEHOUSE_BUCKET=lakehouse-evidence \
    -e TX_TOPIC=transactions_sample aml-bigdata-spark-1 \
    /opt/spark/bin/spark-submit --master local[2] /opt/aml/jobs/silver.py
  # -> exit 1, silver/quarantine/transactions rempli, silver/transactions absent
  ```
