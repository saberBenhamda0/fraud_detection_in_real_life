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
for _ in {1..6}; do
  if timeout 15 "${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; then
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
  timeout 30 "${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION}" \
    --config "min.insync.replicas=${MIN_ISR}"

  local description
  description="$(timeout 30 "${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP}" --describe --topic "${topic}")"
  if ! awk -v topic="${topic}" -v partitions="${PARTITIONS}" -v replication="${REPLICATION}" '
    $1 == "Topic:" && $2 == topic {
      count = factor = 0
      for (i = 3; i < NF; i++) {
        if ($i == "PartitionCount:") count = $(i + 1)
        if ($i == "ReplicationFactor:") factor = $(i + 1)
      }
      if (count == partitions && factor == replication) valid = 1
    }
    END { exit !valid }
  ' <<< "${description}"; then
    printf 'Topic %s has incompatible metadata. Expected %s partitions and replication factor %s.\n%s\n' \
      "${topic}" "${PARTITIONS}" "${REPLICATION}" "${description}" >&2
    return 1
  fi
  echo "Topic ${topic} is ready (${PARTITIONS} partitions, replication ${REPLICATION})"
}

create_topic "${TRANSACTIONS_TOPIC}"
create_topic "${ALERTS_TOPIC}"
