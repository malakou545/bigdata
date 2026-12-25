# Architecture — AML Decision Platform (Kappa)

## Schéma d'architecture

```mermaid
flowchart LR
    subgraph Sources
        P[PaySim.csv<br/>6,36 M tx]
        DB[(Postgres<br/>core banking<br/>clients/accounts/wires)]
    end

    subgraph Ingestion
        PR[producer.py<br/>replay -> Kafka]
        CW[cdc_writer.py<br/>evenements metier]
        K[(Kafka KRaft<br/>topics: transactions,<br/>bank.public.*)]
        DBZ[Debezium Connect<br/>CDC Postgres -> Kafka]
    end

    subgraph Lakehouse["Lakehouse Delta Lake (LocalStack S3)"]
        B[Bronze<br/>events bruts]
        S[Silver<br/>transactions, clients*, accounts,<br/>wire_transfers]
        G[Gold<br/>kpi_hourly/daily, account_stats,<br/>wire_daily, features, alerts]
    end

    subgraph Traitement["Traitement Spark"]
        BS[bronze_stream.py<br/>Structured Streaming]
        BF[backfill_bronze.py<br/>replay Kafka]
        SV[silver.py<br/>nettoyage + merge]
        GX[gx_validate.py<br/>Great Expectations]
        GD[gold.py<br/>aggregats + features]
        MT[ml_train.py<br/>GBT + MLflow]
        SC[score_alerts.py<br/>scoring -> alerts]
    end

    subgraph Orchestration
        AF[Airflow<br/>aml_pipeline +<br/>aml_kappa_replay]
        OL[OpenLineage -> Marquez]
    end

    subgraph Restitution
        SU[Superset<br/>dashboard metier]
        GR[Grafana<br/>monitoring temps reel]
        PR2[Prometheus +<br/>kafka-exporter]
    end

    P --> PR --> K
    DB --> CW --> DB
    DB -->|WAL| DBZ --> K
    K --> BS --> B
    K --> BF --> B
    B --> SV --> S --> GX --> GD --> G
    G --> MT
    G --> SC --> G
    AF -->|docker exec spark-submit| BS & BF & SV & GX & GD & MT & SC
    AF -.->|lineage| OL
    G -.->|sync JDBC| DB2[(Postgres schema gold)]
    DB2 --> SU
    K --> PR2 --> GR
```

## Flux de données

1. **Ingestion**
   - `producer.py` rejoue `paysim.csv` (6 362 620 lignes) vers le topic
     `transactions` au format JSON, avec `event_id` (UUID) et timestamps.
     Mode `--rate` pour contrôler le débit ; rejouable à volonté.
   - `cdc_writer.py` génère en continu des événements métier dans Postgres
     (virements internationaux avec scénarios LCB-FT, mouvements de soldes,
     mises à jour KYC). **Debezium** (Connect) capture le WAL
     (`wal_level=logical`, plugin `pgoutput`) et publie sur
     `bank.public.{clients,accounts,wire_transfers}`.

2. **Bronze** — `bronze_stream.py` (Structured Streaming, checkpoint S3)
   écrit chaque message brut (`topic`, `key`, `value`, `timestamp`) dans
   `bronze/events`, partitionné par `event_date`. `backfill_bronze.py` lit
   Kafka depuis `earliest` et écrit dans la **même table** — même code,
   même schéma : c'est le rejeu Kappa.

3. **Silver** — `silver.py` consomme Bronze de façon incrémentale
   (watermark `ingested_at` persisté dans `_meta/silver_state`), parse le
   JSON (schéma PaySim pour `transactions`, enveloppe Debezium `after`
   pour `bank.public.*`), déduplique (merge Delta sur `event_id` /
   `dedup_key`), type les colonnes, calcule `tx_ts` depuis `step`, et
   **pseudonymise les PII** (`sha2(sel+valeur)`).

4. **Qualité** — `gx_validate.py` applique une suite Great Expectations
   sur `silver/transactions` et `silver/wire_transfers` ; échec ⇒ code
   retour ≠ 0 ⇒ le DAG s'arrête (gate qualité avant Gold).

5. **Gold** — `gold.py` construit le cube analytique :
   `kpi_hourly`, `kpi_daily`, `account_stats` (risk_tier), `wire_daily`
   (smurfing, corridors), `features` (vecteur ML avec historique glissant).
   Les tables de restitution sont synchronisées en JDBC vers Postgres
   (`gold.*`) pour Superset. `score_alerts.py` charge le modèle MLflow
   (`aml-fraud-model@Production`) et écrit `gold.alerts`.

6. **Orchestration** — Airflow `aml_pipeline` (toutes les 10 min) enchaîne
   silver → gx → gold → [score, train] ; `aml_kappa_replay` (manuel)
   rejoue tout Kafka puis reconstruit Silver/Gold. OpenLineage émet le
   lignage vers Marquez.

## Pourquoi Kappa (et pas Lambda)

| Critère | Kappa (choisi) | Lambda (écarté) |
|---------|----------------|------------------|
| Données | Événementielles par nature (transactions, CDC) | Historique PaySim = replay Kafka, pas besoin de batch séparé |
| Logique | **Une seule** base de code (Silver/Gold) pour batch et stream | Duplication batch/speed à maintenir |
| Rejeu | Offset Kafka `earliest` → même pipeline (démontré) | Nécessite de réconcilier deux chemins en Gold |
| Limite | Rétention Kafka (7 j) + coût de rejeu long | Complexité de fusion |

**Limites Kappa assumées** : le rejeu est borné par `KAFKA_LOG_RETENTION_HOURS=168`
(en production : tiering Kafka → S3 ou augmentation de rétention) ; les
jobs Silver/Gold sont en micro-batch (cycle 10 min) et non en streaming
continu — la latence reste < 10 min, suffisante pour l'AML temps réel
au sens métier (les alertes réglementaires ne sont pas à la milliseconde).

## Médaillon et gouvernance

- Bronze = source de vérité brute, jamais modifiée, partitionnée par jour
  (rétention/purge facile — RGPD).
- Silver = données conformes, PII pseudonymisées (minimisation RGPD),
  qualité garantie par GX avant exposition à Gold.
- Gold = orienté métier, consommé par SQL (Superset), ML (MLlib) et
  alerting.
- Catalogue : Marquez (OpenLineage) pour le lignage, GX data docs pour la
  qualité, MLflow registry pour les modèles.
