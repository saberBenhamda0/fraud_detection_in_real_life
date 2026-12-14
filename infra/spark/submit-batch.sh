#!/usr/bin/env bash
set -euo pipefail
job=${1:?expected batch job name}
shift
exec /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=4 \
  "/opt/app/batch/${job}.py" "$@"
