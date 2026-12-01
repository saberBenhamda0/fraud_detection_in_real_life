#!/usr/bin/env bash
# Create the replicated Kafka topics. Safe to run more than once.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}"
PARTITIONS="${KAFKA_TRANSACTIONS_PARTITIONS:-6}"
REPLICATION="${KAFKA_REPLICATION_FACTOR:-3}"
TRANSACTIONS_TOPIC="${KAFKA_TRANSACTIONS_TOPIC:-transactions}"
ALERTS_TOPIC="${KAFKA_ALERTS_TOPIC:-alertes}"
KAFKA_TOPICS="${KAFKA_TOPICS_BIN:-/opt/kafka/bin/kafka-topics.sh}"
MIN_ISR="${KAFKA_MIN_INSYNC_REPLICAS:-2}"
if [[ "${REPLICATION}" -lt "${MIN_ISR}" ]]; then
  MIN_ISR="${REPLICATION}"
fi

echo "Waiting for Kafka at ${BOOTSTRAP}"
ready=0
for _ in $(seq 1 60); do
  if "${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
if [[ "${ready}" -ne 1 ]]; then
  echo "Kafka did not become ready" >&2
  exit 1
fi

create_topic() {
  local topic="$1"
  "${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION}" \
    --config "min.insync.replicas=${MIN_ISR}"
  echo "Topic ${topic} is ready (${PARTITIONS} partitions, replication ${REPLICATION})"
}

create_topic "${TRANSACTIONS_TOPIC}"
create_topic "${ALERTS_TOPIC}"
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP}" --describe
