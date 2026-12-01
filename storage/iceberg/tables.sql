-- Applied by storage/iceberg/ddl.py. {{catalog}} is replaced with ICEBERG_CATALOG.
-- evaluation_label is persisted for offline scoring only. Rules and batch aggregates do not read it.

CREATE NAMESPACE IF NOT EXISTS {{catalog}}.bronze;

CREATE NAMESPACE IF NOT EXISTS {{catalog}}.gold;

CREATE TABLE IF NOT EXISTS {{catalog}}.bronze.transactions (
    transaction_id STRING,
    card_id STRING,
    merchant_id STRING,
    amount DOUBLE,
    currency STRING,
    city STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    event_timestamp TIMESTAMP,
    ingestion_timestamp TIMESTAMP,
    evaluation_label BOOLEAN
) USING iceberg
PARTITIONED BY (days(event_timestamp))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS {{catalog}}.bronze.alerts (
    alert_id STRING,
    transaction_id STRING,
    card_id STRING,
    rule STRING,
    fraud_score DOUBLE,
    detected_at TIMESTAMP,
    event_timestamp TIMESTAMP,
    details STRING
) USING iceberg
PARTITIONED BY (days(event_timestamp))
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS {{catalog}}.gold.card_averages (
    card_id STRING,
    average_amount DOUBLE,
    transaction_count BIGINT,
    calculated_at TIMESTAMP,
    period_start TIMESTAMP,
    period_end TIMESTAMP
) USING iceberg
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS {{catalog}}.gold.daily_risk_stats (
    stat_date DATE,
    transaction_count BIGINT,
    distinct_cards BIGINT,
    total_amount DOUBLE,
    average_amount DOUBLE,
    p95_amount DOUBLE,
    transactions_above_10x BIGINT,
    alert_count BIGINT,
    alerts_unusual_amount BIGINT,
    alerts_transaction_burst BIGINT,
    alerts_impossible_travel BIGINT,
    alerts_risky_merchant BIGINT,
    calculated_at TIMESTAMP
) USING iceberg
TBLPROPERTIES ('format-version'='2');
