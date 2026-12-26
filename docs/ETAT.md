# ÉTAT D'AVANCEMENT — AML BigData

## Fait
- Repo complet : docker-compose (18 services), spark/jobs/*, python/*,
  airflow/dags, metabase/, superset/ (optionnel), config grafana/prometheus,
  postgres/init.sql, docs (rapport, slides, proposition, architecture).
- Dataset PaySim téléchargé : `data/raw/paysim.csv` (6,36 M lignes, 470 Mo).
- Stack UP : kafka, connect(Debezium RUNNING), postgres, localstack(S3),
  spark, bronze-stream, producer, cdc-writer, mlflow, airflow(+webserver),
  metabase(+init), prometheus, grafana, kafka-exporter, postgres-exporter.
- Connecteur Debezium `bank-connector` enregistré et RUNNING
  (topics bank.public.clients/accounts créés ; wire_transfers à venir).
- Choix d'images dus à réseau instable : spark base = image locale
  `architecturededoonnees-spark-master` (PySpark 3.5.5, py3.8) ;
  python services = même base ; airflow:2.8.1 ; cp-kafka:7.6.0 ;
  BI = Metabase (local) ; Superset+Marquez en profils optionnels
  (`--profile superset`, `--profile catalog`).

## État au 22/12 ~00:45
- Producer : a fini les 6,36M lignes PUIS a été relancé (2e passage) →
  topic `transactions` ≈ 12,7M msgs. Bug `producer.close()` corrigé
  (confluent n'a pas de close()).
- bronze-stream : OK, écrit s3a://lakehouse/bronze/events. Manquait
  spark-token-provider-kafka + commons-pool2 + kafka-clients jars.
- backfill_bronze.py exécuté : **17,96M lignes en bronze** (Kappa replay).
- silver.py : corrigé (annotations py3.8, timestamp+interval,
  CDC_AFTER_SCHEMA +amount, isFraud booléen, select explicites anti-PII,
  beneficiary hashé). Premier run : clients 138, accounts 164 insérés.
  Relancé sur tout l'historique (~13M tx) — long, en cours.
- cdc_writer.py : bug weights (11 pays / 10 poids) corrigé → wire_transfers
  inserés, topic bank.public.wire_transfers créé par Debezium.
- Metabase : port hôte 8088 (Grafana a 3000). Crash Liquibase réparé
  (release-locks puis reset volume H2 — DB jetable). Boot en cours.
- Airflow : SequentialExecutor (SQLite incompatible LocalExecutor).
  UI http://localhost:8080 (airflow/airflow). DAG aml_pipeline */10min.
- UIs : Grafana :3000 (admin/admin), MLflow :5000, Prometheus :9090,
  Connect :8083, LocalStack :4566, Metabase :8088, Airflow :8080.

## Correctifs déjà appliqués (suite)
- delta-core_2.12 inexistant en Delta 3.x → jar `delta-spark_2.12-3.2.0.jar`.
- producer compression lz4→gzip (lib absente) ; colonne CSV `newbalanceOrig`.
- python→python3 entrypoints ; build: retiré des services dupliqués.
- wal_level=logical sur postgres ; port 8080 réservé à airflow-webserver.
- kafka-python → confluent-kafka (producer.py, requirements.txt).
- kafka-clients-3.4.0.jar + spark-token-provider-kafka + commons-pool2
  ajoutés au Dockerfile spark (sinon NoClassDefFoundError streaming Kafka).
- s3-init : AWS_ENDPOINT_URL=http://localstack:4566 (awslocal ignorait
  l'endpoint → bucket jamais créé → NoSuchBucket côté Spark).
- silver.py : annotations py3.8, timestamp+interval via unix_timestamp,
  CDC_AFTER_SCHEMA +champ amount, isFraud BooleanType, selects explicites
  (PII hashée, jamais en clair), beneficiary → beneficiary_hash.
- cdc_writer.py : 11 pays / 10 poids → boucle d'erreurs.
- Metabase : volume H2 reset (lock Liquibase stale après crash Docker).
- Airflow : SequentialExecutor (SQLite + LocalExecutor incompatibles).

## État au 25/12 (branche feat/aml-hardening)
- Git : dépôt initialisé dans big/, branche `feat/aml-hardening`,
  commit baseline + commit Silver/GX/Gold/ML. `.env` et CSV ignorés,
  aucun secret en dur (vérifié).
- Silver réécrit : `content_key` = md5 des champs PaySim d'origine
  (dédup sur contenu, pas event_id) ; merge sur content_key ;
  `SILVER_FULL_REBUILD=1` pour rejeu complet depuis Bronze.
- GX réel : `gx_gate()` dans silver.py — suite GX 0.18 (Validator API)
  exécutée AVANT écriture ; échec → `silver/quarantine/<table>` + exit 1.
  gx_validate.py = audit post-écriture sur la même suite (unicité
  content_key). Testé OK sur Spark (7/7 expectations).
- Gold : cube Spark SQL `tx_cube` (GROUPING SETS jour/heure/type/fraude)
  + synchro Postgres gold.* ; features ML sans soldes ni dérivées.
- ML : ml_train dédup content_key avant split temporel step<600/>=600.
- Marquez : DÉPLOYÉ (API :5001, web :3001) — l'image `latest` exige
  MARQUEZ_CONFIG yaml (config/marquez/marquez.aml.yml) ; OpenLineage
  Airflow → http://marquez:5000.
- Kafka `transactions` : 24,1M msgs (producer relancé à chaque
  `compose up`, restart: unless-stopped) ; earliest offset = 0,
  rien encore purgé par la rétention 168h.
- Producteur : 3e passage PaySim en cours (~3,5M/6,36M).
- Rebuild Silver complet EN COURS (bash /tmp/silver_rebuild.log dans
  le conteneur spark) ; DAGs Airflow en pause pendant le rebuild.
- Tests : `make test` / `pytest tests/` (smoke, skip si pas de pyspark).
- Makefile créé : dev/full/up/down/spark-job/test/lint/demo.

## Incident 25/12 ~16:30 — perte lakehouse + rejeu Kappa
- **Cause** : LocalStack sans `PERSISTENCE=1` → toutes les données S3
  (Bronze 19M, Silver, Gold, checkpoints) perdues au redémarrage Docker.
- **Correctif** : `PERSISTENCE: "1"` ajouté au service localstack
  (état persisté dans le volume `localstackdata`).
- **Reprise** : Kafka = journal source de vérité (offset earliest=0,
  ~34M msgs) → `backfill_bronze.py` relit tout le journal → Bronze
  reconstruit. C'est la démonstration Kappa la plus forte : le lakehouse
  entier est récupérable depuis Kafka tant que la rétention 168h tient.
- **Effet de bord** : silver/transactions écrasé par un rebuild lancé
  pendant la fenêtre de perte (136k lignes) → reconstruit après backfill.
- Producteur : N passages PaySim (restart: unless-stopped) → Kafka
  ~34M msgs pour 6,36M transactions uniques ; dédup `content_key` en
  Silver absorbe les rejeux.

## Incident 25/12 ~22:00 — 2e perte lakehouse (snapshot absent)
- **Cause** : `PERSISTENCE=1` seul ne sauvegarde RIEN — il faut aussi
  `SNAPSHOT_SAVE_STRATEGY`. Avec la stratégie vide, les objets S3
  (stockés en mémoire par LocalStack, `/tmp/localstack-s3-storage` = 20K)
  sont perdus à chaque arrêt, même gracieux.
- **Correctif** : `SNAPSHOT_LOAD_STRATEGY=on_startup`,
  `SNAPSHOT_SAVE_STRATEGY=on_shutdown`, `stop_grace_period: 300s`
  (le snapshot de ~1 Go prend du temps — un SIGKILL à 10 s couperait
  la sauvegarde en deux).
- **Perte constatée par test** : `docker restart localstack` → bucket
  vide au retour. Toute la chaîne a été reconstruite depuis Kafka :
  `backfill_bronze.py --limit 7200000` (319 s) → 7,2M lignes Bronze
  (passage PaySim 1 complet steps 1–744 + ~840k doublons passage 2).
- **Rétention** : `retention.ms=1209600000` (14 j) posé dynamiquement
  sur le topic `transactions` + `KAFKA_LOG_RETENTION_HOURS=336`.
- **Recommandation** : ne JAMAIS `docker stop/kill/restart` localstack
  sans `stop_grace_period` suffisant ; idéalement backup
  `awslocal s3 sync` avant les ops lourdes.

## Échantillon de démonstration (25/12 soir) — LIMITE documentée
- Bucket `lakehouse-sample`, topic Kafka `transactions_sample`, fichier
  `data/raw/paysim_sample10.csv` = **10 % aléatoire de PaySim, seed 42**
  (636 262 lignes, steps 1–742, 817 fraudes).
- Chaîne complète rejouée : producer → Kafka → `backfill_bronze.py`
  (TOPIC_PATTERN=transactions_sample) → `silver.py` (TX_TOPIC=…,
  LAKEHOUSE_BUCKET=lakehouse-sample) → `gold.py` (SYNC_PG=false).
- Mesures : TRAIN step<600 = 625 811 lignes / 645 fraudes ;
  TEST step≥600 = 10 451 lignes / 172 fraudes ; GX 7/7 checks OK ;
  0 doublon content_key (passe unique, pas de rejeu dans cet échantillon).
- **Limite** : l'échantillon est aléatoire sur tout le dataset — il
  démontre la chaîne et le split temporel, mais ne représente pas le
  volume production (6,36M) ni les scénarios CDC (`bank.public.*`
  absents du bucket sample : silver clients/accounts/wire = 0).
- Le bucket `lakehouse` contient le backfill 7,2M (Bronze seul,
  Silver interrompu) — données conservées, non mélangées.

## Commandes clés
```bash
export PATH="$PATH:/c/Program Files/Docker/Docker/resources/bin"
cd "C:\Users\malak\Desktop\big"
docker compose ps
docker compose logs -f <service>
docker compose up -d --build   # retry si réseau KO
bash scripts/setup_connectors.sh   # si connecteur absent
```

## Finalisation sur lakehouse-sample (26/12) — état mesuré
- **CDC ingéré** : `backfill_bronze.py` avec
  `TOPIC_PATTERN="transactions_sample|bank\.public\..*"` → Bronze 1 423 442
  lignes (tx ré-échantillonnées + clients/accounts/wire_transfers Debezium).
  Silver incrémental : transactions 636 262 (dédup content_key absorbe le
  double passage), **clients 34 388, accounts 42 202, wire_transfers
  74 328 (GX OK)** → `gold/wire_daily` alimenté (plus "PATH_NOT_FOUND").
- **Gold** : kpi_hourly, kpi_daily, account_stats, wire_daily, tx_cube,
  features 636 262 lignes (SYNC_PG=false pour ne pas écraser gold.* PG).
- **Cube OLAP** : `tx_cube` (GROUPING SETS jour/heure/type/fraude) requêté
  en Spark SQL — détail, rollup jour, rollup fraude (817 fraude /
  635 445 legit = 636 262).
- **ML** : `ml_train.py` → train=13 314 (toutes fraudes + 2 % legit),
  test=10 451 ; **AUC=0,9434 PR-AUC=0,4010 Acc=0,8484 P=0,0886 R=0,8837** ;
  modèle `aml-fraud-model` v1, alias **Production**, run MLflow
  289c4997f5a749e195165c7ab7b02594. `score_alerts.py` : 6 902 transactions
  scorées (step≥670) → 2 790 suspects / **1 144 alertes** (seuil 0,5) →
  `gold.alerts` Delta + sync Postgres.
- **Correctif ML** : `probability` est un VectorUDT — extraction via
  `pyspark.ml.functions.vector_to_array` (ml_train.py, score_alerts.py).
- **Metabase** : dashboard id=3 « AML — Pilotage LCB-FT », 5 cards
  (TX/jour, fraude/légitime, virements/risque, smurfing, top alertes) —
  card 44 vérifiée : 50 lignes retournées. `metabase_setup.py` rendu
  idempotent (setup 403, database existante, PUT /dashboard/:id avec
  dashcards id négatif — API Metabase ≥ 0.50).
- **Grafana** : kafka-exporter réparé (`command: --kafka.server=kafka:29092`
  — l'env KAFKA_BROKERS seule était ignorée) → **3/3 targets Prometheus UP**
  (prometheus, kafka-exporter, postgres-exporter).
- **Airflow** : `aml_pipeline` cible désormais `lakehouse-sample` via env
  par tâche (`LAKEHOUSE_BUCKET`, `TX_TOPIC`, `TOPIC_PATTERN`, `SYNC_PG`)
  + `inlets/outlets` Dataset (lineage Marquez). Correctif : valeurs `-e`
  quotées (le `|` de TOPIC_PATTERN cassait la commande bash).

## Run DAG complet vérifié (26/12 ~00:30)
- `aml_pipeline` run `scheduled__2026-12-26T00:10:00` : **SUCCESS** de bout
  en bout, toutes tâches au premier essai — silver (0 nouvelles,
  incrémental) → gx_validate → gold_aggregates → score_alerts
  (2 790 suspects / 1 144 alertes, sync PG) ∥ ml_train
  (AUC=0,9434 PR-AUC=0,4010, modèle v2 alias Production).
- Précédent run `scheduled__2026-12-25T23:50:00` : SUCCESS aussi
  (score_alerts et ml_train après retry — correctifs ci-dessous).
- **Marquez datasets RÉELS** : inlets/outlets passés en
  `airflow.lineage.entities.Table` (seul type converti par
  l'extracteur OpenLineage — `airflow.datasets.Dataset` est ignoré).
  13 datasets visibles : `bronze.events` → `silver.*` → `gold.*`
  (namespace `s3a://lakehouse-sample`) + `mlflow/registry.aml-fraud-model`.
- **Correctifs infra** : volume `mlflowartifacts` monté dans le
  conteneur spark (load/log_model) + `chmod 777` (user spark non-root)
  + `--serve-artifacts` sur le serveur MLflow (URI proxy
  `mlflow-artifacts:/` pour les prochains runs — fini les chemins
  `/mlflow-artifacts` locaux qui fuyaient sur l'hôte : les artefacts du
  run hôte ont été copiés dans le volume).
- `kafka-exporter` : flag `--kafka.server` (l'env `KAFKA_BROKERS`
  était ignorée par le binaire) → 3/3 targets Prometheus UP.

## Rejeu Kappa sur lakehouse-sample (26/12) — DAG SUCCESS
- `aml_kappa_replay` run `manual__2026-12-26T10:06:23` : **SUCCESS**
  (bronze_backfill 68 s → silver_reprocess FULL_REBUILD → gold_rebuild).
- Comparaison avant/après : `silver.transactions` = **636 262 lignes
  avant ET après** (dédup `content_key` absorbe le double backfill) ;
  `gold.features` = 636 262 lignes réécrites ; tables gold.* identiques.
  Les tables CDC ont grandi (clients 34 388→39 757, accounts 42 202→
  48 843, wire 74 328→86 260) car `cdc-writer` continue de produire —
  la dédup `dedup_key` garde l'idempotence.
- Incident annexe : le dagrun manuel restait `queued` car le DAG était
  en pause (`is_paused=1`) — unpause requis pour qu'un trigger manuel
  démarre (comportement Airflow standard).
