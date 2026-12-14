#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v reader_password="$ML_READER_PASSWORD" <<'SQL'
CREATE ROLE dashboard LOGIN PASSWORD :'reader_password';
CREATE TABLE scores (
  model_date date, transaction_id text, event_time timestamp, amount double precision,
  currency text, merchant_id text, risky boolean, recent_count bigint, holdout boolean,
  score double precision, prediction boolean, actual boolean,
  PRIMARY KEY (model_date, transaction_id)
);
CREATE TABLE evaluation (
  model_date date PRIMARY KEY, training bigint, tp bigint, fp bigint, tn bigint, fn bigint,
  auc double precision
);
GRANT SELECT ON scores, evaluation TO dashboard;
SQL
