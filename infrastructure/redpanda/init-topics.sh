#!/usr/bin/env bash
set -euo pipefail

BROKERS="${REDPANDA_BROKERS:-redpanda:9092}"
TOPICS=(
  "${REDPANDA_TOPIC_EVENTS:-retail-events}:6"
  "${REDPANDA_TOPIC_DLQ:-dlq-events}:3"
  "${REDPANDA_TOPIC_ALERTS:-alerts.stockout}:3"
  "${REDPANDA_TOPIC_ORDERS_RAW:-orders.raw}:6"
  "${REDPANDA_TOPIC_INVENTORY:-inventory.updates}:3"
)

echo "Waiting for Redpanda broker at ${BROKERS}..."
until rpk cluster info --brokers "${BROKERS}" >/dev/null 2>&1; do
  sleep 2
done

for entry in "${TOPICS[@]}"; do
  topic="${entry%%:*}"
  partitions="${entry##*:}"
  echo "Ensuring topic '${topic}' with ${partitions} partitions..."
  rpk topic create "${topic}" -p "${partitions}" -r 1 --brokers "${BROKERS}" || true
done

echo "Redpanda topics initialized:"
rpk topic list --brokers "${BROKERS}"

