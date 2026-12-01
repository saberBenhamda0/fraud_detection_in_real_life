#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"; require_env
"${COMPOSE[@]}" --profile airflow stop airflow airflow-postgres