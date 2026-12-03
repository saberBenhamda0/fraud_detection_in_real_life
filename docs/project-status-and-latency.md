# Project Status and Latency Measurement

## Summary: what remains

### Already implemented

- The producer generates transactions and periodically injects test fraud scenarios.
- The streaming pipeline checks for four alert types: `unusual_amount`, `transaction_burst`, `impossible_travel`, and `risky_merchant`. See [`streaming/app.py`](../streaming/app.py).
- The “impossible travel” and “risky merchant” bonus options are present. Confirm with the instructor how these count toward the bonus.

### Still to do

- Pseudonymize card IDs at ingestion using a secret-keyed method such as HMAC. Keep the secret outside the codebase.
- Write a Law 09-08 compliance note describing the data collected, purpose, protections, access, and retention. Pseudonymization alone does not guarantee legal compliance.
- Add a real-time alert dashboard using Grafana, Streamlit, or Superset.
- Rewrite one detection rule in Flink SQL and compare its latency with Spark.
- Train a fraud score/model with Spark MLlib using the Silver data.

## Latency objective

The project’s [`infra/.env`](../infra/.env) sets `STREAM_TRIGGER=3 seconds`, below the 5-second target. This is the Spark micro-batch trigger interval; it is not a measured or guaranteed end-to-end latency. Measure transaction-to-alert latency under realistic load to verify the objective.

## How to measure latency

Measure two delays:

1. **Detection delay:** when Spark creates the alert minus the transaction’s event time.
2. **End-to-end delay:** when a separate Kafka consumer receives the alert minus when the transaction was sent.

Comparing `detected_at` and `event_timestamp` in alert messages is a useful first approximation. It is not a complete end-to-end measurement: Spark sets `detected_at` before writing the alert to Kafka, and a producer’s `event_timestamp` may be earlier than its actual send time.

For a reliable end-to-end measurement:

1. Send test transactions and record each send time and `transaction_id`.
2. Consume the resulting alerts and record each receive time.
3. Match alerts to transactions by `transaction_id`.
4. Calculate `receive_time - send_time`.
5. Run enough transactions under normal and peak load to report median, p95, maximum, and the percentage taking over 5 seconds.
6. Measure each alert rule separately. Keep producer, Spark, and consumer clocks synchronized.

## Important caveat

A 3-second trigger does not guarantee an alert within 5 seconds. In particular, the burst rule uses a one-minute event-time window and watermark, so it may wait longer for the window to close. If burst alerts must meet the 5-second target, the rule’s windowing/output design may need to change.
