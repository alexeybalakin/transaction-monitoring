#!/usr/bin/env bash
set -euo pipefail

APP_URL="${RTM_APP_URL:-http://localhost:8080}"

post_tx() {
  local user_id="$1"
  local amount="$2"
  local channel="$3"
  curl -sf -X POST "${APP_URL}/api/v1/transactions" \
    -H "Content-Type: application/json" \
    -d "{\"userId\": ${user_id}, \"amount\": ${amount}, \"currency\": \"USD\", \"channel\": \"${channel}\"}" > /dev/null
}

echo "1. Sending normal transactions for user 101..."
for i in 1 2 3; do
  post_tx 101 "25.50" "POS"
  sleep 1
done

echo "2. Triggering HIGH_AMOUNT rule (single transfer of 6000 USD for user 202)..."
post_tx 202 "6000.00" "WIRE"

echo "3. Triggering VELOCITY_COUNT rule (6 rapid payments for user 303)..."
for i in $(seq 1 6); do
  post_tx 303 "15.00" "ONLINE"
done

echo "4. Triggering VELOCITY_AMOUNT rule (4 payments x 4000 USD for user 404)..."
for i in $(seq 1 4); do
  post_tx 404 "4000.00" "ATM"
done

echo "Done. Waiting a few seconds for CDC and Kafka Streams processing..."
sleep 5

echo "Open fraud alerts:"
curl -sf "${APP_URL}/api/v1/alerts?status=OPEN"
echo
