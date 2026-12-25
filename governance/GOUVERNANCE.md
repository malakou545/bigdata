# Gouvernance — AML BigData

## Catalogue de métadonnées

- **Marquez** (OpenLineage) : déployé via `docker compose --profile catalog up -d`.
  - API : http://localhost:5001 — Web : http://localhost:3001
  - Airflow émet les événements OpenLineage (`OPENLINEAGE_ENDPOINT=http://marquez:5000`,
    namespace `aml-bigdata`) à chaque run de DAG : datasets `bronze/events`,
    `silver/*`, `gold/*`, jobs `silver_transform`, `gold_aggregates`, etc.
  - Config : `config/marquez/marquez.aml.yml` (base Postgres `marquez`,
    search désactivé — pas d'OpenSearch dans la stack locale).
- **MLflow** : registre de modèles (`aml-fraud-model`, alias `Production`),
  paramètres et métriques de chaque entraînement.
- **Great Expectations** : suites d'expectations versionnées dans
  `silver.py::gx_expectations` ; rapports d'audit dans
  `gold/gx_validation_result/` ; lots rejetés dans `silver/quarantine/`.

## Sécurité

- Secrets dans `.env` (gitignoré) / `.env.example` (valeurs factices).
  Aucun credential en dur dans les fichiers suivis.
- Bucket S3 LocalStack privé, credentials limités au périmètre local.
- Mots de passe UI forts (`AIRFLOW_PASSWORD`, `METABASE_PASSWORD` dans `.env`).
- Réseau : tous les ports publiés sur localhost uniquement.

## RGPD — minimisation et pseudonymisation

| Donnée | Couche | Traitement |
|---|---|---|
| nom, email, téléphone client | Postgres `public.clients` (source CDC) | conservés (donnée opérationnelle) |
| idem | `silver.clients` | **hash SHA-256 + `PII_SALT`** (`full_name_hash`, `email_hash`, `phone_hash`) |
| date de naissance | `silver.clients` | réduite à `birth_year` (année seulement) |
| bénéficiaire de virement | `silver.wire_transfers` | `beneficiary_hash` |
| PII | `gold/*`, features ML | **aucune** — uniquement identifiants métier et métriques |

- Base légale pédagogique : jeu de données **synthétique** PaySim
  (agent-based, CC BY-SA 4.0) + données de démonstration générées par
  `cdc_writer.py` — pas de données personnelles réelles.
- Rétention : Kafka 168 h (`KAFKA_LOG_RETENTION_HOURS`), Bronze partitionné
  par jour (`event_date`) → purgeable ; Silver/Gold = agrégats sans PII.
- Droit à l'effacement : rejouer Silver avec un `PII_SALT` différent
  ré-invalide tous les hash (rotation de sel documentée).

## Qualité et conformité

- Gate GX **bloquant** avant écriture Silver (voir `silver.py::gx_gate`) :
  échec → quarantaine + arrêt du pipeline, pas de fallback silencieux.
- Audit post-écriture : `gx_validate.py` (même suite + unicité `content_key`).
- Traçabilité : chaque ligne Bronze porte `ingested_at`, `source`, `topic`,
  `offset` Kafka ; Silver ajoute `dedup_key`/`content_key`.
