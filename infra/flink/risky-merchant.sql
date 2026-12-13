-- Render this template with python -m benchmark.flink_sql.
SET 'pipeline.name' = $job_name;
SET 'execution.runtime-mode' = 'streaming';
SET 'table.dml-sync' = 'false';
SET 'table.local-time-zone' = 'UTC';
SET 'parallelism.default' = $parallelism;
SET 'execution.checkpointing.interval' = $checkpoint_interval;
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = $checkpoint_dir;
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
$restore_statement

CREATE TEMPORARY TABLE benchmark_transactions (
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = $transactions_topic,
    'properties.bootstrap.servers' = $bootstrap_servers,
    'properties.group.id' = $group_id,
    'properties.enable.auto.commit' = 'false',
    'properties.allow.auto.create.topics' = 'false',
    'properties.auto.offset.reset' = 'none',
    'scan.startup.mode' = $starting_mode,
    'scan.topic-partition-discovery.interval' = '0 ms',
    'value.format' = 'raw',
    'value.raw.charset' = 'UTF-8'
);

CREATE TEMPORARY TABLE benchmark_alerts (
    transaction_id STRING,
    run_id STRING,
    phase STRING,
    sent_at STRING,
    engine STRING,
    rule STRING,
    fraud_score DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = $alerts_topic,
    'properties.bootstrap.servers' = $bootstrap_servers,
    'properties.acks' = 'all',
    'key.fields' = 'transaction_id',
    'key.format' = 'raw',
    'key.raw.charset' = 'UTF-8',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'value.json.encode.ignore-null-fields' = 'false',
    'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TEMPORARY VIEW benchmark_metadata AS
SELECT
    payload,
    $run_id_text AS run_id,
    $phase_text AS phase,
    $sent_at_text AS sent_at
FROM benchmark_transactions
WHERE payload IS JSON OBJECT;

CREATE TEMPORARY VIEW benchmark_fields AS
SELECT
    $transaction_id_text AS transaction_id,
    $card_id_text AS card_id,
    $merchant_id_text AS merchant_id,
    $event_timestamp_text AS event_timestamp_text,
    $amount_text AS amount_text,
    $latitude_text AS latitude_text,
    $longitude_text AS longitude_text,
    run_id,
    phase,
    sent_at
FROM benchmark_metadata
WHERE run_id = $run_id;

CREATE TEMPORARY VIEW benchmark_typed AS
SELECT
    transaction_id, card_id, merchant_id, event_timestamp_text,
    TRY_CAST(amount_text AS DOUBLE) AS amount,
    latitude_text, TRY_CAST(latitude_text AS DOUBLE) AS latitude,
    longitude_text, TRY_CAST(longitude_text AS DOUBLE) AS longitude,
    run_id, phase, sent_at
FROM benchmark_fields;

-- Event time only gates validity. Use an RFC 3339 timestamp with an explicit
-- offset and up to six fractional digits. Validate the calendar date separately.
INSERT INTO benchmark_alerts
SELECT
    transaction_id,
    run_id,
    CASE WHEN phase IN ('warmup', 'measure') THEN phase ELSE NULL END,
    sent_at,
    'flink',
    'risky_merchant',
    CAST($fraud_score AS DOUBLE)
FROM benchmark_typed
WHERE CHAR_LENGTH(transaction_id) > 0
  AND CHAR_LENGTH(card_id) > 0
  AND REGEXP(event_timestamp_text, CONCAT(
      '^[0-9]{4}-[0-9]{2}-[0-9]{2}T',
      '([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{1,6})?',
      '(Z|[+-]((0[0-9]|1[0-7]):[0-5][0-9]|18:00))$$'
  ))
  AND TRY_CAST(SUBSTRING(event_timestamp_text, 1, 10) AS DATE) IS NOT NULL
  AND amount > 0
  AND amount <= CAST('1.7976931348623157E308' AS DOUBLE)
  AND (latitude_text IS NULL OR latitude BETWEEN -90 AND 90)
  AND (longitude_text IS NULL OR longitude BETWEEN -180 AND 180)
  AND $watchlist_predicate;
