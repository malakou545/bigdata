#!/usr/bin/env bash
# Enregistrement du connecteur Debezium PostgreSQL -> Kafka
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
PGHOST="${PGHOST:-postgres}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-aml}"
PGPASSWORD="${PGPASSWORD:-aml}"
PGDB="${PGDB:-bank}"

# Debezium a besoin d'un slot de replication : on s'assure que postgres est en wal_level=logical
# (postgres:16-alpine utilise wal_level=replica par defaut -> voir docker-compose commande custom si besoin)

echo "[setup] Debezium connector bank-connector -> $CONNECT_URL"
curl -sf -X PUT "$CONNECT_URL/connectors/bank-connector/config" \
  -H 'Content-Type: application/json' \
  -d "{
    \"connector.class\": \"io.debezium.connector.postgresql.PostgresConnector\",
    \"database.hostname\": \"$PGHOST\",
    \"database.port\": \"$PGPORT\",
    \"database.user\": \"$PGUSER\",
    \"database.password\": \"$PGPASSWORD\",
    \"database.dbname\": \"$PGDB\",
    \"database.server.name\": \"bank\",
    \"plugin.name\": \"pgoutput\",
    \"slot.name\": \"debezium_slot\",
    \"publication.name\": \"debezium_pub\",
    \"publication.autocreate.mode\": \"filtered\",
    \"table.include.list\": \"public.clients,public.accounts,public.wire_transfers\",
    \"topic.prefix\": \"bank\",
    \"key.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
    \"value.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
    \"key.converter.schemas.enable\": \"false\",
    \"value.converter.schemas.enable\": \"false\",
    \"tombstones.on.delete\": \"false\"
  }" && echo "[setup] connecteur enregistre" || {
    echo "[setup] PUT echoue (peut-etre deja present), on tente POST idempotent"
    curl -sf -X POST "$CONNECT_URL/connectors" \
      -H 'Content-Type: application/json' \
      -d "$(cat <<EOF
{
    "name": "bank-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "$PGHOST",
      "database.port": "$PGPORT",
      "database.user": "$PGUSER",
      "database.password": "$PGPASSWORD",
      "database.dbname": "$PGDB",
      "database.server.name": "bank",
      "plugin.name": "pgoutput",
      "slot.name": "debezium_slot",
      "publication.name": "debezium_pub",
      "publication.autocreate.mode": "filtered",
      "table.include.list": "public.clients,public.accounts,public.wire_transfers",
      "topic.prefix": "bank",
      "key.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "key.converter.schemas.enable": "false",
      "value.converter.schemas.enable": "false",
      "tombstones.on.delete": "false"
    }
}
EOF
)" && echo "[setup] connecteur cree"
}

echo "[setup] statut:"
curl -s "$CONNECT_URL/connectors/bank-connector/status" | python -m json.tool || true
