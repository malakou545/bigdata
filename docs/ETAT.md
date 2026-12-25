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

## Commandes clés
```bash
export PATH="$PATH:/c/Program Files/Docker/Docker/resources/bin"
cd "C:\Users\malak\Desktop\big"
docker compose ps
docker compose logs -f <service>
docker compose up -d --build   # retry si réseau KO
bash scripts/setup_connectors.sh   # si connecteur absent
```
