# Fiche de proposition — Projet Processus Décisionnel BigData

## 1. Titre et problème métier

**« AML Decision Platform — détection de blanchiment d'argent et de
financement du terrorisme (LCB-FT) »**

Problème : une banque/mobile-money doit analyser des millions de
transactions pour repérer les schémas suspects (smurfing, structuration,
corridors à risque, comptes dormants réactivés) avant qu'ils ne deviennent
des alertes pour la conformité. Les faux positifs coûtent cher, les faux
négatifs exposent à des sanctions. L'objectif est une plateforme
décisionnelle temps réel + batch produisant des scores de risque et des
alertes explicables.

## 2. Sources de données

| Source | Nature | Volumétrie | Accès |
|--------|--------|-----------|-------|
| **PaySim** (dataset public, CC BY-SA 4.0) | Transactions mobile money simulées, 6 362 620 lignes, 743 heures simulées, 8 213 fraudes (0,13 %) | ~470 Mo CSV, ~6,4 M événements | Fichier CSV rejoué en **flux Kafka** |
| **Core banking PostgreSQL** | Tables `clients` (PII), `accounts`, `wire_transfers` (virements internationaux avec scénarios LCB-FT : smurfing < 10 k€, corridors HIGH) | Continu, ~3 evt/s | **CDC via Debezium** (WAL Postgres → Kafka) |

Au moins une source en flux/CDC : **les deux** (replay Kafka + CDC).

## 3. Architecture : **Kappa**

Justification : les transactions sont des événements nativement streamés ;
le cas métier exige une logique unique (score → alerte) pour ne pas dupliquer
la détection batch/stream. Le rejeu se fait en relisant Kafka (rétention 7 j,
backfill possible sur tout l'historique PaySim) — démontré par le DAG
`aml_kappa_replay`. Limites assumées : rejeu limité par la rétention Kafka
(en prod : tiering vers objet storage) ; fenêtre de rejeu à planifier.

## 4. Question analytique et indicateurs

- **Prédictif** : `P(transaction = fraude | features)` — modèle Spark MLlib
  (GBT), features : montants/log, soldes, ratios, type, heure, historique
  glissant du donneur.
- **Décision** : alertes `gold.alerts` (probabilité ≥ seuil), KPI
  `kpi_daily`/`kpi_hourly`, `account_stats` (risk_tier), `wire_daily`
  (smurfing, corridors à risque).
- Indicateurs visés : taux de détection, précision/rappel, volumétrie
  d'alertes, exposition aux corridors HIGH.

## 5. Données personnelles et RGPD

- `clients` contient nom, email, téléphone, date de naissance → **PII**.
- Mesures : pseudonymisation SHA-256 + sel dès la couche Silver,
  naissance réduite à l'année, minimisation (pas de PII brute dans le
  lakehouse), rétention Kafka 7 j, bucket S3 privé, credentials hors
  git (`.env`).

## 6. Répartition des rôles et stack

| Rôle | Périmètre | Livrables |
|------|-----------|-----------|
| Membre 1 — Ingestion & lakehouse | producteur PaySim→Kafka, Debezium/Postgres, Bronze→Silver→Gold, GX | `python/`, `spark/jobs/{bronze*,silver,gx*}`, `postgres/` |
| Membre 2 — Analytics & ML | features, GBT MLlib, MLflow, scoring, alertes | `spark/jobs/{gold,ml_train,score_alerts,feature_cols}` |
| Membre 3 — Orchestration, viz, gouvernance | DAG Airflow, Superset, Grafana, Marquez, RGPD, rapport | `airflow/`, `superset/`, `config/`, `docs/` |

**Stack** : Kafka (KRaft) · Debezium · PostgreSQL · LocalStack (S3) ·
Delta Lake · Spark (Structured Streaming + MLlib) · Great Expectations ·
Airflow · MLflow · Superset · Grafana/Prometheus · Marquez (OpenLineage) ·
Docker Compose.
