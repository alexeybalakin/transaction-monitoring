#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${RTM_CONNECT_URL:-http://localhost:8083}"
DB_HOST="${RTM_DB_HOST:-postgres}"

echo "Waiting for Kafka Connect at ${CONNECT_URL}..."
until curl -sf "${CONNECT_URL}/" > /dev/null; do
  sleep 5
done

echo "Registering Debezium PostgreSQL connector..."
curl -sf -X POST "${CONNECT_URL}/connectors" \
  -H "Content-Type: application/json" \
  -d "{
    \"name\": \"rtm-transactions-connector\",
    \"config\": {
      \"connector.class\": \"io.debezium.connector.postgresql.PostgresConnector\",
      \"database.hostname\": \"${DB_HOST}\",
      \"database.port\": \"5432\",
      \"database.dbname\": \"transactions_db\",
      \"database.user\": \"rtm_user\",
      \"database.password\": \"rtm_password\",
      \"topic.prefix\": \"rtm_server\",
      \"table.include.list\": \"public.transactions\",
      \"plugin.name\": \"pgoutput\",
      \"slot.name\": \"rtm_slot\",
      \"publication.name\": \"rtm_pub\",
      \"snapshot.mode\": \"initial\",
      \"decimal.handling.mode\": \"string\",
      \"transforms\": \"unwrap\",
      \"transforms.unwrap.type\": \"io.debezium.transforms.ExtractNewRecordState\",
      \"transforms.unwrap.drop.tombstones\": \"true\",
      \"transforms.unwrap.delete.handling.mode\": \"drop\",
      \"key.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
      \"value.converter\": \"org.apache.kafka.connect.json.JsonConverter\",
      \"key.converter.schemas.enable\": \"false\",
      \"value.converter.schemas.enable\": \"false\"
    }
  }"

echo
echo "Connector status:"
curl -sf "${CONNECT_URL}/connectors/rtm-transactions-connector/status"
echo
