# Rapport technique — AML Decision Platform

**Projet Processus Décisionnel BigData — Anti-Blanchiment (LCB-FT)**
Architecture **Kappa**, médaillon Bronze/Silver/Gold sur Delta Lake.

---

## 1. Problématique

### 1.1 Contexte métier

Les établissements financiers doivent détecter les flux financiers
susceptibles de constituer du blanchiment de capitaux ou du financement du
terrorisme. La réglementation (LCB-FT, directives européennes AMLD,
TRACFIN en France) impose une surveillance continue des transactions et
une déclaration des soupçons (DS). Deux contraintes opérationnelles
majeures :

- **Volume** : des millions de transactions par jour à analyser — un
  traitement séquentiel est impossible.
- **Délai** : les schémas de blanchiment (structuration/smurfing,
  fractionnement sous les seuils de déclaration, corridors à risque,
  comptes dormants réactivés) doivent être détectés tôt, sans noyer les
  équipes conformité dans les faux positifs.

### 1.2 Objectifs du projet

1. Ingérer des données transactionnelles en **flux** (Kafka) et en **CDC**
   (Debezium/Postgres).
2. Stocker en **lakehouse Delta Lake** (Bronze/Silver/Gold) avec contrôle
   qualité **Great Expectations**.
3. Exposer un **cube analytique** (Spark SQL) et des **scores ML**
   (Spark MLlib) pour la détection de fraude.
4. Orchestrer en continu avec **Airflow** + suivi **MLflow**.
5. Restituer via **Metabase** (métier) et **Grafana** (temps réel).
6. Assurer la **gouvernance** : catalogue (Marquez/OpenLineage), sécurité,
   conformité **RGPD**.

### 1.3 Critères de validation du sujet

| Critère | Réponse |
|---------|---------|
| Données réelles ou réalistes, volume distribué | PaySim : 6 362 620 transactions réelles simulées par un MABS calibré sur des logs mobiles money africains ; + flux CDC Postgres |
| Dimension batch **et** temps réel | Batch : replay CSV→Kafka, backfill, ré-entraînement ; Temps réel : streaming Bronze, CDC, cycle Airflow 10 min, Grafana |
| Cas ML exploitable Spark MLlib | Classification binaire fraude (8 213 positifs), GBT + feature engineering métier |
| Faisabilité Docker Compose local | 18 conteneurs, stack unique `docker compose up` |
| Sujet distinct | Anti-blanchiment (vs churn/fraude carte dans les autres groupes — fraude transactionnelle LCB-FT avec scenarios virements) |

---

## 2. Architecture et justification

### 2.1 Choix : architecture **Kappa**

Le cahier des charges impose Lambda **ou** Kappa, en médaillon. Nous
choisissons **Kappa** pour trois raisons :

1. **Données nativement événementielles** : transactions et événements CDC
   sont des flux ; il n'existe pas de « gros historique à recouper en batch
   séparé » — l'historique PaySim est lui-même rejoué *via* Kafka.
2. **Logique unique** : la détection (features → score → alerte) est
   identique en batch et en temps réel. En Lambda, il faudrait maintenir
   deux implémentations (batch + speed) et leur réconciliation en Gold —
   source classique de bugs de cohérence.
3. **Rejeu démontrable** : le critère Kappa « rejeu depuis Kafka après
   changement de logique » est couvert par le DAG `aml_kappa_replay`
   (offset `earliest` → même code Bronze→Silver→Gold).

**Limites assumées** (traitées dans le rapport et la soutenance) :

- La rétention Kafka (14 jours) borne la fenêtre de rejeu ; en production,
  un tiering Kafka→S3 ou une rétention accrue serait nécessaire pour
  rejouer au-delà.
- Les transformations Silver/Gold tournent en **micro-batch** (cycle
  Airflow 10 min) et non en streaming continu : latence ≤ 10 min,
  cohérente avec l'AML (pas d'exigence sub-seconde).
- Le rejeu complet de 6,4 M événements a un coût mesurable (dizaines de
  minutes en local) — à planifier en production.

### 2.2 Schéma d'architecture

Voir `docs/architecture.md` (diagramme Mermaid complet). En résumé :

- **Sources** : PaySim.csv (replay) + Postgres core banking (CDC).
- **Ingestion** : `producer.py` → topic `transactions` ; `cdc_writer.py`
  → Postgres → **Debezium Connect** → topics `bank.public.*`.
- **Lakehouse** : Delta Lake sur LocalStack (S3A), trois couches médaillon.
- **Traitement** : jobs PySpark (Structured Streaming pour Bronze,
  batch incrémental pour Silver/Gold/ML).
- **Orchestration** : Airflow (2 DAG), OpenLineage → Marquez.
- **Restitution** : Metabase (dashboard auto-provisionné), Grafana +
  Prometheus (Kafka exporter, Postgres exporter).

### 2.3 Composants et stack

| Composant | Technologie | Rôle |
|-----------|-------------|------|
| Broker | Apache Kafka (KRaft, cp-kafka 7.6) | Bus d'événements, rétention 14 j |
| CDC | Debezium 2.7 (Connect) | Postgres WAL → Kafka |
| Core banking | PostgreSQL 16 (`wal_level=logical`) | clients/accounts/wire_transfers |
| Objet storage | LocalStack | S3 pour Delta Lake |
| Table format | Delta Lake 3.2 | ACID, time travel, merge |
| Moteur | Apache Spark 3.5 (PySpark) | batch + structured streaming + MLlib |
| Qualité | Great Expectations 0.18 | Suite bloquante **avant** écriture Silver + quarantaine |
| Orchestration | Apache Airflow 2.10 | DAG pipeline + replay |
| Expérimentation | MLflow 2.16 | Tracking, registry, alias Production |
| BI | Metabase (latest) | Dashboard métier (équivalent Superset, autorisé par le CDC) |
| Monitoring | Prometheus + Grafana + kafka-exporter | TPS, lag, transactions Postgres |
| Catalogue | Marquez (OpenLineage) | Lignage datasets/jobs/runs |
| Conteneurisation | Docker Compose | Stack local reproductible |

---

## 3. Données

### 3.1 PaySim (source batch/stream principale)

- **Nature** : simulateur agent-based (MABS) de paiement mobile money,
  calibré sur des logs réels d'un service africain (Lopez-Rojas et al.,
  EMSS 2016). Dataset Kaggle `ealaxi/paysim1`, CC BY-SA 4.0.
- **Volume** : 6 362 620 transactions, 743 pas de temps horaires
  (~31 jours simulés), 5 canaux (CASH_IN, CASH_OUT, DEBIT, PAYMENT,
  TRANSFER), 8 213 fraudes (**0,129 %** — déséquilibre extrême,
  réaliste pour l'AML).
- **Schéma** : `step, type, amount, nameOrig, oldbalanceOrg,
  newbalanceOrg, nameDest, oldbalanceDest, newbalanceDest, isFraud,
  isFlaggedFraud`.
- **Accès** : CSV → `producer.py` → Kafka (JSON + `event_id` UUID +
  timestamps d'ingestion). Débit configurable (`--rate`), rejeu par
  `--start-step`/`--max-rows`.

### 3.2 Core banking PostgreSQL (source CDC)

- `clients` : données **personnelles** (nom, email, téléphone, naissance,
  pays, risque KYC) — utilisé pour la démonstration RGPD.
- `accounts` : comptes clients (type, devise, solde).
- `wire_transfers` : virements internationaux générés avec **scénarios
  LCB-FT explicites** : smurfing (montants 8-10 k€ sous le seuil),
  corridors à haut risque (TN, DZ, MA, NG, PA, KY, SC…), structuration
  en rafales, virements normaux.
- `cdc_writer.py` produit ~3 événements/seconde ; **Debezium** capture le
  WAL (`pgoutput`, slot `debezium_slot`) vers `bank.public.*`.

---

## 4. Ingestion

| Flux | Mécanisme | Topic Kafka | Latence |
|------|-----------|-------------|---------|
| Transactions PaySim | Producer Python (replay CSV) | `transactions` | configurable (débit `--rate`) |
| Clients/comptes/virements | Debezium CDC (WAL) | `bank.public.clients`, `.accounts`, `.wire_transfers` | temps réel (~ms) |

Le producer ajoute `event_id` (UUID) et `ingested_at` à chaque événement —
clé de dédoublonnage et traçabilité Bronze. La compression `lz4` et le
`linger_ms` optimisent le débit (~20 k msg/s visés).

---

## 5. Lakehouse Delta Lake (médaillon)

### 5.1 Bronze — `bronze/events`

- Contenu : `(topic, msg_key, payload, timestamp, partition, offset,
  event_date, ingested_at)` — **brut, sans transformation**.
- Écriture : `bronze_stream.py` en **Structured Streaming**
  (`subscribePattern = transactions|bank\.public\..*`), checkpoint sur
  S3, micro-batches 30 s.
- `backfill_bronze.py` : lecture batch Kafka `earliest→latest` → **même
  table** (preuve du rejeu Kappa).
- Partition : `event_date` → purge/rétention granulaire (RGPD).

### 5.2 Silver — nettoyage, typage, dédup, RGPD

`silver.py` traite Bronze **de façon incrémentale** : watermark
`ingested_at` par flux persisté dans `_meta/silver_state`, puis **merge
Delta idempotent** sur clé de dédup.

**Déduplication sur le contenu d'origine** : chaque rejeu Kafka produit un
nouvel `event_id` (UUID) pour une même transaction — dédupliquer sur
`event_id` seul laisserait passer les doublons de rejeu. La clé de dédup
est donc `content_key = md5(step|type|amount|nameOrig|oldbalances|
nameDest|newbalances|isFraud)` pour `transactions` (champs PaySim
bruts) et `md5(table|id|lsn|op|ts_ms)` pour le CDC. Le merge Silver
s'effectue sur `content_key` → **rejeu idempotent** : rejouer N fois le
journal ne duplique jamais Silver.

| Table | Contenu | Particularités |
|-------|---------|----------------|
| `silver.transactions` | Transactions PaySim typées | `tx_ts` dérivé de `step` (base 2024-01-01 + step h), `tx_hour`, `tx_day`, `is_fraud`, `is_merchant_dest`, `amount_log`, `content_key` |
| `silver.clients` | Clients du core banking | **PII pseudonymisées** : `full_name_hash`, `email_hash`, `phone_hash` (SHA-256 + sel), `birth_year` seulement |
| `silver.accounts` | Comptes | solde, type, devise, statut |
| `silver.wire_transfers` | Virements | `is_smurfing_amount` (8-10 k€), `is_high_risk` |

### 5.3 Gold — orienté métier

| Table | Grain | Indicateurs |
|-------|-------|-------------|
| `kpi_hourly` | jour simulé × heure × type | tx_count, total/fraud amount, avg |
| `kpi_daily` | jour simulé × type | + unique_senders |
| `account_stats` | compte (`nameOrig`) | tx_count, total, fraud_count, fraud_rate, risk_tier (FRAUD_SEEN / HIGH_ACTIVITY / HIGH_VALUE / STANDARD) |
| `wire_daily` | jour × pays × risque | wire_count/total, smurfing_count, high_risk_count, max_wire |
| `tx_cube` | multi-niveaux (GROUPING SETS) | cube analytique Spark SQL : (jour,heure,type,fraude), (jour,type), (jour), (type), (is_fraud), () — flags `g_*` pour identifier le niveau de regroupement |
| `features` | transaction | vecteur ML complet + label + `content_key` |
| `alerts` | transaction suspecte | fraud_probability, pred_label, modèle |

Les tables `kpi_hourly`, `kpi_daily`, `wire_daily`, `tx_cube` et `alerts`
sont **repliquées en JDBC vers Postgres** (schéma `gold`) pour Metabase —
le Delta Lake reste la source de vérité, Postgres sert la restitution BI.

---

## 6. Qualité — Great Expectations (gate bloquant)

Contrairement à une validation *a posteriori*, la suite GX est exécutée
par `gx_gate()` dans `silver.py` **avant toute écriture** Silver, sur le
DataFrame transformé de chaque lot :

- `content_key`, `event_id` non nuls ;
- `amount ≥ 0` ; `type ∈ {CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER}` ;
- `0 ≤ step ≤ 744` ; `tx_day ∈ [0,31]` ; cardinalité > 0 ;
- suites analogues pour `wire_transfers` (corridor_risk, amount),
  `clients` (risk_rating) et `accounts` (balance ≥ 0).

**Comportement en cas d'échec** (exigence CDC : bloquer, pas rapporter) :

1. Le lot est **isolé** dans `silver/quarantine/<table>/` (Delta, avec
   `quarantine_reason` et `quarantined_at`) pour audit.
2. Le job **termine avec un code de sortie ≠ 0** → le DAG Airflow échoue,
   Gold et ML ne consomment pas de données non conformes.
3. **Aucun fallback silencieux** : si GX ne peut pas s'exécuter
   (import, contexte, validation), le job échoue — les assertions Spark
   ne sont pas substituées.

`gx_validate.py` rejoue ensuite la **même suite** en audit post-écriture
sur les tables fusionnées (+ unicité `content_key`) et persiste le
rapport JSON dans `gold/gx_validation_result/`. GX 0.18 (dernière
version compatible Python 3.8 de l'image Spark) via l'API `Validator`
sur DataFrame Spark — vérifié fonctionnel (7/7 expectations sur un
échantillon réel).

---

## 7. Analytics — cube et indicateurs

Le cube analytique est une **vraie table de cube Spark SQL**
`gold.tx_cube` produite par `GROUP BY GROUPING SETS` en un seul scan :

```sql
GROUP BY GROUPING SETS (
  (tx_day, tx_hour, type, is_fraud),
  (tx_day, type), (tx_day), (type), (is_fraud), ()
)
```

Les flags `g_day/g_hour/g_type/g_fraud` (`GROUPING()`) identifient le
niveau de regroupement — les dimensions non regroupées sont NULL.
Requêtes cubiques directes possibles :

```sql
SELECT type, SUM(tx_count), SUM(total_amount)
FROM tx_cube WHERE g_day = 1 AND g_hour = 1 AND g_type = 0 AND g_fraud = 1
GROUP BY type;   -- total par canal sur la fraude
```

Indicateurs exposés (tables Gold, SQL Spark ou Postgres) :

- **Volume & valeur** : transactions, montants, panier moyen par canal.
- **Fraude** : nombre/montant de fraude par jour, taux par compte
  (`account_stats.fraud_rate`), répartition `risk_tier`.
- **LCB-FT** : virements par corridor (`corridor_risk`), volume smurfing
  (montants 8-10 k€), concentration par pays bénéficiaire.

---

## 8. Machine Learning

### 8.1 Feature engineering (`gold.features`)

| Feature | Description |
|---------|-------------|
| `amount_log` | log10(montant) — compression des outliers |
| `tx_hour` | heure simulée (0-23) |
| `is_merchant_dest` | destinataire marchand (`M…`) |
| one-hot `type` | CASH_IN/CASH_OUT/DEBIT/PAYMENT/TRANSFER |
| `prior_tx_count`, `prior_amount_sum` | **historique glissant** du donneur (fenêtre `Window` sur `step`) — feature métier clé : la fraude se détecte par *rupture de comportement* |

> **Exclusion des soldes PaySim** : `oldbalanceOrg/newbalanceOrg/
> oldbalanceDest/newbalanceDest` et leurs dérivées (ratios, différences)
> sont **volontairement exclues** des features. Ces champs décrivent
> l'état du compte *après* la transaction simulée et font fuite vers le
> label `isFraud` ; ils ne constituent pas des features métier
> légitimes de détection. La sélection est garantie par
> `feature_cols.NUMERIC_COLS` (test `test_feature_cols_exclut_soldes`).
> La dédup `content_key` garantit en outre l'absence de doublon
> train/test.

### 8.2 Modèle et évaluation

- **Algorithme** : `GBTClassifier` (Gradient Boosted Trees, MLlib) —
  robuste sur features hétérogènes, non linéaire, peu de tuning.
- **Déséquilibre** : 0,13 % de fraude → `weightCol` (poids 30 sur les
  fraudes) + sous-échantillonnage des légitimes (2 %) pour la faisabilité
  locale ; évaluation sur données **non sous-échantillonnées** côté test.
- **Split temporel** : train `step < 600`, test `step ≥ 600` — pas de
  fuite temporelle (les features glissantes respectent l'ordre `step`).
- **Métriques** : AUC ROC, PR-AUC (plus parlant que ROC sous fort
  déséquilibre), accuracy, précision/rappel au seuil 0,5, matrice de
  confusion — loguées dans MLflow.

### 8.3 Résultats

Run mesuré sur `lakehouse-sample` (échantillon 10 % PaySim, seed 42,
636 262 transactions, split temporel step < 600 / ≥ 600) — MLflow
expérience `aml-fraud`, run `289c4997f5a749e195165c7ab7b02594` :

| Métrique | Valeur |
|---|---|
| train / test | 13 314 / 10 451 lignes |
| AUC ROC | **0,9434** |
| PR-AUC | **0,4010** |
| Accuracy | 0,8484 |
| Précision / Rappel (seuil 0,5) | 0,0886 / 0,8837 |

Le train est sous-échantillonné (toutes les fraudes + 2 % des légitimes)
mais le **test garde le taux de fraude réel** de la période → les
métriques reflètent la production. Le rappel élevé (0,88) traduit la
priorité métier « ne pas rater une fraude » ; la précision faible
(0,09) illustre le coût des faux positifs — attendu à 0,13 % de fraude.

Le modèle est enregistré dans le registre `aml-fraud-model` (version 1,
alias **Production**) ; `score_alerts.py` l'a chargé pour scorer
6 902 transactions récentes (step ≥ 670) → **2 790 suspects,
1 144 alertes** au seuil 0,5, écrites dans `gold.alerts` (Delta) et
synchronisées vers Postgres `gold.alerts` pour Metabase.

### 8.4 Scoring et alertes

`score_alerts.py` (cycle Airflow) charge `models:/aml-fraud-model@
Production`, score les transactions récentes (`gold.features`, fenêtre
`SCORE_LOOKBACK_STEPS=72`), écrit `gold.alerts` (probabilité, prédiction,
contexte transaction) et synchronise le top vers Postgres pour Metabase.
Le seuil `ALERT_THRESHOLD=0.5` est configurable.

---

## 9. MLOps — orchestration et suivi

### 9.1 DAG `aml_pipeline` (toutes les 10 min)

```
silver_transform → gx_validate → gold_aggregates → [score_alerts, ml_train]
```

- Exécution des jobs Spark via `docker exec spark spark-submit` dans le
  conteneur Spark (isolation, ressources maîtrisées).
- `max_active_runs=1` + `catchup=False` : pas de chevauchement de cycles.
- `retries=1` pour la robustesse.

### 9.2 DAG `aml_kappa_replay` (manuel)

`bronze_backfill` (Kafka earliest→latest) → `silver_reprocess` →
`gold_rebuild` : **rejeu complet du journal Kafka** — la démonstration
Kappa exigée (reprocessing après changement de logique sans chemin batch
dédié).

### 9.3 MLflow

- Backend SQLite + artefacts locaux (volume `mlflowartifacts`).
- Expérience `aml-fraud`, runs horodatés avec params/metrics/modèle.
- **Registre** `aml-fraud-model`, alias `Production` positionné sur la
  dernière version → le scoring charge toujours le modèle promu.

### 9.4 OpenLineage → Marquez

Le provider Airflow OpenLineage émet automatiquement les événements
`RunEvent` (START/SUCCEED/FAIL) et le graphe de lignage
(dataset→job→dataset) vers Marquez — consultable sur
`http://localhost:3001` : catalogue de métadonnées du pipeline.

---

## 10. Restitution

### 10.1 Metabase (métier)

`metabase/metabase_setup.py` provisionne automatiquement via l'API REST :

- admin + connexion `gold_pg` (Postgres, schéma `gold`) ;
- dashboard **« AML — Pilotage LCB-FT »** adossé aux tables Gold
  (`kpi_daily`, `kpi_hourly`, `wire_daily`, `tx_cube`, `alerts`).

Metabase remplace Apache Superset : l'image Superset n'était pas
disponible dans l'environnement de build et le cahier des charges
autorise « Superset **ou équivalent** ». Metabase offre le même
périmètre (connexion JDBC, datasets, dashboards, questions SQL).

### 10.2 Grafana (temps réel)

Dashboard « AML — Monitoring temps réel » (refresh 10 s) :

- messages Kafka/s par topic (`rate(kafka_topic_partition_current_offset)`) ;
- offsets courants par topic (`kafka_topic_partition_current_offset`,
  `kafka_topic_partition_oldest_offset`) ;
- membres des consumer groups (`kafka_consumergroup_members`) ;
- transactions Postgres/s (commit/rollback, `pg_stat_database`).

Sources : `kafka-exporter` (broker JMX→Prometheus), `postgres-exporter`.

---

## 11. Gouvernance et RGPD

### 11.1 Catalogue de métadonnées

- **Marquez/OpenLineage** : lignage complet des datasets et jobs.
- **Great Expectations** : data docs + résultats de validation persistés.
- **MLflow** : registre des modèles (versioning, alias, artefacts).
- Documentation : schéma d'architecture, dictionnaire de données
  (README + code), tags Marquez PII/SENSITIVE.

### 11.2 RGPD

| Donnée | Localisation | Mesure |
|--------|--------------|--------|
| Nom, email, téléphone, naissance | Postgres `clients` (source CDC) | **Pseudonymisation SHA-256+sel en Silver** ; naissance → année ; jamais de PII brute dans le lakehouse |
| Identifiants métier (`client_ref`, `account_ref`, `nameOrig`) | Partout | Pseudonymes par conception (pas de noms) |
| Transactions | Kafka, Bronze, Silver, Gold | Pas de PII directe ; rétention bornée |
| Rétention | Kafka 14 j ; Bronze partitionné par jour | Purge granulaire possible par `event_date` |
| Accès | Ports locaux ; credentials `.env` hors git | bucket S3 privé, Postgres local |

Base légale (démo) : interest légitime / obligation légale LCB-FT ; en
production : registre des traitements, DPO, durées de conservation
conformément aux obligations TRACFIN (5-10 ans pour les données de
transactions).

### 11.3 Sécurité

- Secrets hors git (`.env`, non commité — `.gitignore`).
- Connecteurs et topics à accès authentifié en production (SASL/ACL non
  couverts en local).
- Chiffrement S3 à activer en production.

---

## 12. Limites et perspectives

### 12.1 Limites assumées

1. **Latence** : micro-batch 10 min (Kappa assumé) — pas de scoring
   continu à la milliseconde.
2. **Rétention Kafka 14 j** (`retention.ms=1209600000`) : borne le
   rejeu ; tiering S3 en prod.
3. **Couplage Docker local** : `docker exec` Airflow→Spark ; en prod,
   cluster Spark sur K8s + `SparkKubernetesOperator`.
4. **Dataset simulé** : PaySim est agent-based (pas de données bancaires
   réelles) ; les virements `wire_transfers` sont générés avec scénarios
   LCB-FT explicites pour compenser.
5. **Metabase** lit un **repli** JDBC de Gold (Postgres) — le Delta Lake
   reste la source ; un engine SQL distribué (Trino) serait plus pur.
6. **Modèle unique** : GBT binaire ; des modèles par segment
   (corridor, canal) et l'explicabilité (SHAP) sont des perspectives.
7. **Échantillon de démonstration** : la chaîne validée tourne sur
   `lakehouse-sample` = 10 % aléatoire de PaySim (seed 42,
   `scripts/make_sample.py`, topic `transactions_sample`). Le bucket
   `lakehouse` conserve le backfill complet 7,2M (Bronze). L'échantillon
   prouve chaîne, split temporel et ML ; il ne représente ni le volume
   production ni l'historique complet des rejeux.

### 12.2 Perspectives

- Streaming continu du scoring (Structured Streaming + MLflow) pour
  latence < 1 min.
- Data drift / model monitoring (MLflow + Great Expectations sur les
  features en production).
- Feature store (entités client/compte versionnées).
- Détection non supervisée (isolation forest) en complément du supervisé.
- Rejeu planifié et rétention longue (Kafka → Iceberg/Delta tiering).

---

## 13. Conclusion

La plateforme couvre l'ensemble de la chaîne décisionnelle exigée :
ingestion flux + CDC, lakehouse Delta Lake en médaillon, contrôle qualité
Great Expectations en gate, analytics Spark SQL, ML Spark MLlib avec
feature engineering métier et suivi MLflow, orchestration Airflow avec
rejeu Kappa démontrable, restitution Metabase + Grafana temps réel, et
gouvernance (catalogue OpenLineage, RGPD par pseudonymisation et
rétention). L'architecture Kappa est justifiée par la nature
événementielle des données et la logique unique batch/stream, avec des
limites explicitement traitées (rétention, micro-batch).
