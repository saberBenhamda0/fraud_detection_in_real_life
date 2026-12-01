#!/usr/bin/env bash
# Single-container Airflow (scheduler + webserver) to stay light on an 8 GB machine.
set -euo pipefail

airflow db migrate

admin_user="${AIRFLOW_ADMIN_USER:-admin}"
admin_state="$(airflow users list --output json | python -c '
import json, sys
print("present" if any(user["username"] == sys.argv[1] for user in json.load(sys.stdin)) else "missing")
' "${admin_user}")"
if [[ "${admin_state}" == missing ]]; then
  airflow users create \
    --username "${admin_user}" \
    --password "${AIRFLOW_ADMIN_PASSWORD:?AIRFLOW_ADMIN_PASSWORD not set}" \
    --firstname Admin --lastname PayTanja --role Admin \
    --email admin@paytanja.local
fi

airflow scheduler &
exec airflow webserver
