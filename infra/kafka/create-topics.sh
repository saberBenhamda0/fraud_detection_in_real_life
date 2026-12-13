#!/usr/bin/env bash
# Create Kafka topics. --benchmark selects the isolated single-broker contract.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka-1:19092}"
PARTITIONS="${KAFKA_TRANSACTIONS_PARTITIONS:-6}"
REPLICATION="${KAFKA_REPLICATION_FACTOR:-3}"
TRANSACTIONS_TOPIC="${KAFKA_TRANSACTIONS_TOPIC:-transactions}"
ALERTS_TOPIC="${KAFKA_ALERTS_TOPIC:-alertes}"
SPARK_BENCH_TOPIC="${KAFKA_SPARK_BENCHMARK_ALERTS_TOPIC:-alerts-spark-benchmark}"
FLINK_BENCH_TOPIC="${KAFKA_FLINK_BENCHMARK_ALERTS_TOPIC:-alerts-flink-benchmark}"
KAFKA_TOPICS="${KAFKA_TOPICS_BIN:-/opt/kafka/bin/kafka-topics.sh}"
MIN_ISR="${KAFKA_MIN_INSYNC_REPLICAS:-2}"
if [[ "${REPLICATION}" -lt "${MIN_ISR}" ]]; then
  MIN_ISR="${REPLICATION}"
fi

if [[ "${1:-}" == "--benchmark" ]]; then
  BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
  PARTITIONS=6
  REPLICATION=1
  MIN_ISR=1
  TRANSACTIONS_TOPIC="${KAFKA_TRANSACTIONS_TOPIC:-transactions}"
  SPARK_TOPIC="${KAFKA_SPARK_BENCHMARK_ALERTS_TOPIC:-alerts-spark-benchmark}"
  FLINK_TOPIC="${KAFKA_FLINK_BENCHMARK_ALERTS_TOPIC:-alerts-flink-benchmark}"
  if [[ "$TRANSACTIONS_TOPIC" == "$SPARK_TOPIC" || "$TRANSACTIONS_TOPIC" == "$FLINK_TOPIC" ||
        "$SPARK_TOPIC" == "$FLINK_TOPIC" || "$TRANSACTIONS_TOPIC" == "alertes" ||
        "$SPARK_TOPIC" == "alertes" || "$FLINK_TOPIC" == "alertes" ]]; then
    echo "The benchmark requires three distinct topics separate from alertes." >&2
    exit 2
  fi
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

if [[ "${1:-}" == "--benchmark" ]]; then
  for topic in "$TRANSACTIONS_TOPIC" "$SPARK_TOPIC" "$FLINK_TOPIC"; do
    if [[ ! "$topic" =~ ^[a-zA-Z0-9._-]{1,249}$ || "$topic" == "." || "$topic" == ".." || "$topic" == __* ]]; then
      echo "Invalid benchmark topic name: $topic" >&2
      exit 2
    fi
    "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" \
      --create --if-not-exists --topic "$topic" --partitions "$PARTITIONS" \
      --replication-factor "$REPLICATION" --config "min.insync.replicas=$MIN_ISR" \
      --config cleanup.policy=delete
    description=$("$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" --describe --topic "^\\Q$topic\\E$")
    summary="${description%%$'\n'*}"
    if [[ ! "$summary" =~ PartitionCount:[[:space:]]+6[[:space:]] ||
          ! "$summary" =~ ReplicationFactor:[[:space:]]+1[[:space:]] ||
          "$summary" != *"min.insync.replicas=1"* || "$summary" != *"cleanup.policy=delete"* ||
          "$summary" == *"compact"* ]]; then
      echo "Unexpected benchmark topic configuration: $summary" >&2
      exit 1
    fi
    printf '%s\n' "$description"
  done
  exit 0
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

# The four topics must be distinct, otherwise engines and the monitor would mix results.
if [[ "${TRANSACTIONS_TOPIC}" == "${ALERTS_TOPIC}" || "${TRANSACTIONS_TOPIC}" == "${SPARK_BENCH_TOPIC}" ||
      "${TRANSACTIONS_TOPIC}" == "${FLINK_BENCH_TOPIC}" || "${ALERTS_TOPIC}" == "${SPARK_BENCH_TOPIC}" ||
      "${ALERTS_TOPIC}" == "${FLINK_BENCH_TOPIC}" || "${SPARK_BENCH_TOPIC}" == "${FLINK_BENCH_TOPIC}" ]]; then
  echo "transactions, alertes and the two benchmark topics must all be distinct." >&2
  exit 2
fi

create_topic "${TRANSACTIONS_TOPIC}"
create_topic "${ALERTS_TOPIC}"
create_topic "${SPARK_BENCH_TOPIC}"
create_topic "${FLINK_BENCH_TOPIC}"
"${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP}" --describe