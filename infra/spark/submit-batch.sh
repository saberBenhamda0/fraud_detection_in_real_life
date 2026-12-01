#!/usr/bin/env bash
set -euo pipefail

export SPARK_DRIVER_HOST="${SPARK_DRIVER_HOST:-spark-batch}"
export SPARK_APP=/opt/app/batch/job.py
exec /opt/app/infra/spark/submit-streaming.sh
