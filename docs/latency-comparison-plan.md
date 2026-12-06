# Latency Measurement and Spark–Flink Comparison

## Goal

Measure transaction-to-alert latency and determine whether one detection rule implemented in Flink SQL is faster or slower than its Spark implementation. Keep the existing Spark pipeline; add Flink as a parallel benchmark service, not as a replacement.

## Measurement plan

1. The producer adds a `sent_at` timestamp immediately before publishing each transaction to Kafka. Keep its existing `transaction_id`.
2. Both Spark and Flink independently consume the same `transactions` topic, each with its own Kafka consumer group. Each runs the same selected rule and preserves `transaction_id` and `sent_at` in any resulting alert.
3. Publish Spark and Flink results to separate topics, for example `alerts-spark-benchmark` and `alerts-flink-benchmark`. Include the engine and rule name in each record or identify them by topic.
4. A latency monitor consumes both alert topics. On receipt, it records the local receive time, matches the alert to the transaction by `transaction_id`, and calculates:

   **end-to-end latency = alert receive time − transaction send time**

5. Export the measurements as **Prometheus metrics**, not as a new field in the business alert. Record latency in a histogram in seconds, labeled by engine and rule, and count alerts exceeding 5 seconds. Use Prometheus histogram quantiles to report p50/p95, along with maximum and the percentage over 5 seconds. A CSV can additionally be saved for a fixed benchmark run.

```mermaid
flowchart LR
    P[Producer<br/>transaction_id + sent_at] --> T[(Kafka: transactions)]
    T -->|consumer group: Spark| S[Spark rule]
    T -->|consumer group: Flink| F[Flink SQL rule]
    S -->|alert + transaction_id + sent_at| ST[(alerts-spark-benchmark)]
    F -->|alert + transaction_id + sent_at| FT[(alerts-flink-benchmark)]
    ST --> M[Latency monitor]
    FT --> M
    M -->|match transaction_id; receive time - sent_at| R[Prometheus metrics<br/>latency histogram + over-5s count]
```

## Will this work with a `flinkSQL` service?

Yes. A separate `flinkSQL` service can read the same Kafka input as Spark without taking messages away from Spark, provided it uses a **different Kafka consumer group**. Separate output topics prevent duplicate Spark and Flink alerts from being confused. The monitor can then compare both engines by transaction ID.

For a meaningful comparison:

- Implement the same rule semantics and thresholds in both engines.
- Preserve the producer's `sent_at` and transaction ID through both alert outputs.
- Use the same input transactions, ideally by replaying a fixed test dataset, and measure the same rule separately.
- Synchronize clocks on the producer and monitoring consumer; use the same monitor for both output topics.
- Keep Kafka topic settings and test load consistent. Record the engine resource allocations, and repeat runs; running both engines concurrently can create resource contention and affect results.
- Treat unmatched alerts as missing detections, not as zero-latency results. Compare detection coverage as well as latency.
- Use only bounded metric labels such as `engine` and `rule`; do not use `transaction_id` as a Prometheus label because that creates excessive time series.

`event_timestamp` to `detected_at` can provide a Spark-side detection-delay approximation, but it does not measure end-to-end delivery. The monitor's receive time minus producer `sent_at` includes the full path through Kafka, rule processing, alert publishing, and alert consumption.

## Important limitation

A 3-second Spark micro-batch trigger is not a 3-second latency guarantee. A rule using a one-minute event-time window, such as the current transaction-burst rule, may emit only after its window closes. Choose a rule with immediate per-transaction output for the simplest comparison, or ensure both implementations use the same window and emission behavior.
