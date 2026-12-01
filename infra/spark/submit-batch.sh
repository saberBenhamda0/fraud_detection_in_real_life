#!/usr/bin/env bash
set -euo pipefail

export SPARK_DRIVER_HOST="${SPARK_DRIVER_HOST:-spark-master}"
if (( $# == 0 )); then
  set -- /opt/app/batch/job.py
fi
exec /bin/bash /opt/app/infra/spark/submit.sh "$@"
