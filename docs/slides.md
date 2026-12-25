# Support de soutenance — AML Decision Platform (12 diapositives)

---

## 1. Titre

**AML Decision Platform** — Détection de blanchiment d'argent (LCB-FT)
Plateforme décisionnelle BigData de bout en bout · Architecture **Kappa**

*Projet Processus Décisionnel BigData*

---

## 2. Problématique

- Des **millions de transactions** à surveiller en continu
- Détecter les schémas LCB-FT : **smurfing, structuration, corridors à
  risque, comptes dormants**
- Contraintes : volume distribué + délai court + **faux positifs coûteux**

→ Besoin d'une plateforme **batch + temps réel**, gouvernée, de
l'ingestion au dashboard.

---

## 3. Données

| Source | Volume | Accès |
|--------|--------|-------|
| **PaySim** (public, CC BY-SA) | 6 362 620 transactions, 743 h simulées, 8 213 fraudes (0,13 %) | CSV → **flux Kafka** |
| **Postgres core banking** | clients (PII), comptes, **virements internationaux** (scénarios LCB-FT) | **CDC Debezium** |

Deux sources en flux/CDC ✔ · volume justifiant le distribué ✔

---

## 4. Architecture — Kappa

- **Un seul chemin** : Kafka → Bronze → Silver → Gold
- Données **nativement événementielles** → pas de double logique batch/stream
- **Rejeu = relecture Kafka** (offset earliest) — démontré par DAG dédié
- Limites : rétention 14 j, micro-batch 10 min

> Pourquoi pas Lambda ? Logique unique, pas de réconciliation batch/speed.

---

## 5. Schéma d'architecture

```
PaySim.csv ──► producer ──► Kafka ──► bronze_stream ──► Bronze ─┐
Postgres ──► Debezium ──► Kafka ────────────────────────────────┤
                                              silver.py ─► Silver
                                              gx_validate (gate)
                                              gold.py ─► Gold ─► Metabase
                                              ml_train / score ─► MLflow ─► alerts
Airflow orchestre tout + OpenLineage → Marquez · Grafana ← Kafka/Postgres
```

Médaillon **Delta Lake sur LocalStack S3** : Bronze brut → Silver conforme →
Gold métier.

---

## 6. Ingestion

- `producer.py` : replay PaySim → topic `transactions` (~20 k msg/s,
  UUID + timestamps, compression lz4)
- `cdc_writer.py` : événements métier → Postgres
- **Debezium** : WAL (`wal_level=logical`, pgoutput) →
  `bank.public.{clients,accounts,wire_transfers}`
- Deux sources : **batch-replay** + **CDC temps réel**

---

## 7. Médaillon Delta Lake

| Couche | Contenu | Traitement |
|--------|---------|-----------|
| **Bronze** | events bruts (topic/key/value/ts), partition jour | Structured Streaming + backfill (même code) |
| **Silver** | transactions typées, clients **pseudonymisés**, wires flaggés | batch incrémental, watermark, **merge Delta idempotent** |
| **Gold** | `kpi_hourly/daily`, `account_stats`, `wire_daily`, `features`, `alerts` | Spark SQL + sync JDBC → Postgres |

---

## 8. Qualité — Great Expectations

- Suite sur `silver/transactions` : non-null, **unicité content_key**,
  bornes métier, type autorisé, step ∈ [0,743]
- **Gate qualité** : échec ⇒ code ≠ 0 ⇒ le DAG Airflow s'arrête avant Gold
- Résultats persistés (`gold/gx_validation_result`) + data docs

---

## 9. Analytics

Cube Gold (grain jour/heure/type/pays/risque) :

- Volume & valeur par canal (CASH_IN/OUT, PAYMENT, TRANSFER, DEBIT)
- Fraude : montants, taux par compte, `risk_tier`
- LCB-FT : corridors à risque, **smurfing < 10 k€**, pays bénéficiaires

Consommé par Metabase (via repli JDBC Postgres) et Spark SQL.

---

## 10. Machine Learning

- **Features** : montant log, type one-hot, heure/jour, marchand,
  **historique glissant du donneur** (pas de soldes : fuite) (rupture de comportement)
- **Modèle** : GBTClassifier MLlib, `weightCol` (fraude 0,13 %),
  split temporel train<600 / test≥600 (pas de fuite)
- **Métriques** : AUC, PR-AUC, précision/rappel — loguées MLflow
- **Sortie** : `gold.alerts` → dashboard Metabase

---

## 11. MLOps — Airflow + MLflow

```
*/10min : silver → gx_validate → gold → [score_alerts, ml_train]
manuel  : aml_kappa_replay → backfill Kafka → silver → gold   (rejeu Kappa)
```

- Jobs Spark via `docker exec` · `max_active_runs=1`
- MLflow : expérience `aml-fraud`, registre `aml-fraud-model`,
  alias **Production** → scoring toujours sur le modèle promu
- **OpenLineage** → Marquez : lignage datasets/jobs

---

## 12. Restitution & temps réel

- **Metabase** : dashboard « AML — Pilotage LCB-FT » auto-provisionné
  (5 charts : volume, fraude, corridors, smurfing, top alertes)
- **Grafana** : lag consumer groups, messages/s Kafka, bytes,
  transactions Postgres/s — refresh 10 s

---

## 13. Gouvernance & RGPD

- **Catalogue** : Marquez (lignage), GX data docs, MLflow registry
- **RGPD** : PII (nom/email/tél/naissance) **pseudonymisées SHA-256+sel**
  en Silver, naissance→année, minimisation ; rétention Kafka 7 j,
  Bronze partitionné par jour (purge granulaire)
- Secrets hors git, bucket privé, ports locaux

---

## 14. Limites & perspectives

**Limites** : micro-batch 10 min (Kappa assumé) · rétention Kafka 7 j ·
`docker exec` local (→ K8s/SparkOperator en prod) · PaySim simulé · **démo sur échantillon 10 %** (seed 42) ·
repli JDBC pour Metabase.

**Perspectives** : scoring streaming <1 min · data/model drift ·
feature store · isolation forest non supervisé · tiering Kafka→S3.

---

## 15. Conclusion

Chaîne complète ingestion→dashboard sur données massives :
**Kappa justifié**, médaillon Delta Lake, qualité en gate, ML
opérationnel MLflow, orchestration Airflow avec **rejeu démontrable**,
restauration temps réel et gouvernance RGPD.
