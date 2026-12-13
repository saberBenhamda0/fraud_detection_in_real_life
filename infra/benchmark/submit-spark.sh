#!/usr/bin/env bash
set -euo pipefail

shopt -s nullglob
jars=(/opt/paytanja/kafka-jars/*.jar)
if (( ${#jars[@]} == 0 )); then
  echo "No Kafka connector jars found in the Spark benchmark image." >&2
  exit 1
fi
printf -v jar_list '%s,' "${jars[@]}"

exec /opt/spark/bin/spark-submit \
  --master "local[${BENCHMARK_SPARK_THREADS}]" \
  --driver-memory "${BENCHMARK_SPARK_DRIVER_MEMORY}" \
  --jars "${jar_list%,}" \
  --conf "spark.sql.shuffle.partitions=${BENCHMARK_SPARK_THREADS}" \
  /opt/paytanja/streaming/benchmark.py "$@"
