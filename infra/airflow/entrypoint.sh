#!/usr/bin/env bash
# Single-container Airflow (scheduler + webserver) to stay light on an 8 GB machine.
set -euo pipefail

airflow db migrate

airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:?AIRFLOW_ADMIN_PASSWORD not set}" \
  --firstname Admin --lastname PayTanja --role Admin \
  --email admin@paytanja.local 2>/dev/null || echo "[airflow] admin user already exists"

airflow scheduler &
exec airflow webserver