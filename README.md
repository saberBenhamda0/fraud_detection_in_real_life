# PayTanja | Payment fraud detection with Spark and Flink

**Authors:** Inass Alilou and Saber Ben Hamda  
**Supervised by:** Prof. Hassan Zili  
**Degree Program:** Master's in IT Security and Big Data

PayTanja is a school project that processes **synthetic card payments**. It explores three questions.

1. Which suspicious payments can we flag as they arrive?
2. Can a model trained on historical transactions recognize injected fraud on cards it has never seen?
3. How long do Spark Structured Streaming and Flink SQL take to report the same risky merchant?

The live system uses four explicit rules. A separate daily Spark MLlib job learns a fraud score from historical data. Keeping these paths separate lets us evaluate the model without changing live alerts.

**Demonstration result, 14 December 2026.** The model scored 10,964 transactions. On 1,951 transactions from held-out cards, it achieved a ROC-AUC of 0.831 and detected 45 of 134 injected frauds. The [evaluation](#model-evaluation) explains why the second number matters.

## System architecture

```mermaid
flowchart TD
    P[Python payment generator] --> H[HMAC card pseudonymization]
    H --> K[(Kafka transactions)]
    K --> S[Spark Structured Streaming]
    S --> A[(Kafka alertes)]
    A --> G[Grafana fraud dashboard]
    A --> R[Spark alert archive]
    R --> B[(Iceberg Bronze)]
    S --> B
    S --> C[(Cassandra)]
    C --> API[FastAPI card history]
    B --> D[Daily Spark jobs via Airflow]
    D --> L[(Iceberg Silver and Gold)]
    L -. Card averages .-> S
    K --> Q[Spark and Flink latency experiment]
    Q --> M[Prometheus and Grafana]
```

The [producer](producer/generator.py) generates ordinary purchases and injects scenarios such as six payments on one card five seconds apart. Kafka distributes the events to independent consumers. Cassandra supports fast card-history lookups. Iceberg retains transaction and alert history for analysis.

### Card privacy at ingestion

The [live producer](producer/main.py) and [campaign replay](benchmark/replay.py) call the same [HMAC-SHA256 function](producer/privacy.py) before publishing. The Kafka key and JSON field `card_id` both contain the resulting 64-character hexadecimal pseudonym. This lets Spark group payments by card without receiving the original card identifier.

The demonstration key `CARD_HMAC_KEY` is tracked in `infra/.env`. Anyone with the key can recompute pseudonyms for candidate IDs. Changing it breaks continuity with existing card histories. This project uses synthetic data only. The [Moroccan Law 09-08 note](docs/loi-09-08.md) discusses the remaining privacy risks and compliance requirements in French.

### Live detection rules

| Rule | When Spark raises an alert | Example |
|---|---|---|
| [Unusual amount](streaming/rules/amount.py) | Amount exceeds 10 times a positive historical card average | A €450 payment on a card averaging €40 |
| [Transaction burst](streaming/rules/burst.py) | More than five transactions fall in the same one-minute window for a card | Six purchases between 10:00:00 and 10:00:59 |
| [Impossible travel](streaming/rules/travel.py) | Two payments on the same card are over 300 km apart within 30 minutes | Paris and Marseille eight minutes apart |
| [Risky merchant](streaming/rules/merchant.py) | Merchant ID appears on the configured watchlist | A payment to a listed merchant, regardless of amount |

The unusual-amount rule needs a previous Gold aggregation. A new installation can produce other alerts before card averages exist. The injected fraud label never enters the live rules.

## Daily processing and machine learning

The [Airflow DAG](infra/airflow/dags/paytanja_daily.py) runs at **02:00 UTC**. Its four tasks run sequentially in the dedicated `spark-batch` container, which shares the Iceberg warehouse with streaming. The diagram shows data dependencies. Both Gold jobs read Silver.

```mermaid
flowchart TD
    B[(Bronze transactions)] --> C[Clean and deduplicate]
    C --> S[(Silver transactions)]
    S --> A[Compute historical aggregates]
    R[(Bronze alerts)] --> A
    A --> G[(Gold card averages and daily statistics)]
    S --> F[Build four features]
    W[Merchant watchlist] --> F
    F --> J[Join by transaction ID]
    B -. Training and evaluation labels only .-> J
    J --> T[Training cards]
    J --> E[Held-out cards]
    T --> LR[MLlib logistic regression]
    LR --> V[Evaluate predictions]
    E --> V
    LR --> P[Score the selected day]
    F --> P
    P --> O[(Gold ML fraud scores)]
    O --> DB[(PostgreSQL reporting tables)]
    V --> DB
    DB --> UI[Grafana ML dashboards]
```

| Airflow task | Responsibility |
|---|---|
| [bronze_to_silver](batch/bronze_to_silver.py) | Validate required values, positive amounts and coordinate ranges. Deduplicate by transaction ID for the selected UTC day. |
| [silver_to_gold](batch/silver_to_gold.py) | Calculate per-card averages and daily risk statistics over the configured lookback window. |
| [ml_fraud](batch/ml_fraud.py) | Fit logistic regression, evaluate it on held-out cards, save the pipeline and write daily scores. |
| [publish_ml](batch/publish_ml.py) | Copy the selected day's scores and held-out evaluation into the reporting database for Grafana. |

### What the model learns

The training window covers up to 30 days ending on the selected day. The producer labels injected scenarios with `fraude_injectee`. Bronze stores this value as `evaluation_label`. Silver excludes it, so the training job joins the label back by transaction ID **only as the prediction target**.

| Feature | Calculation | Why it may help |
|---|---|---|
| `log_amount` | Natural logarithm of 1 plus the amount | Represents large purchases while reducing the influence of extreme amounts |
| `utc_hour` | UTC hour from 0 to 23 | Allows the model to learn differences by time of day |
| `risky_merchant` | 1 for watchlist membership, otherwise 0 | Identifies purchases involving known risky merchants |
| `recent_count` | Earlier payments on the same card in the preceding 60 seconds, excluding the current second | Captures rapid spending |

Spark hashes the pseudonymous card ID into five buckets and reserves one for testing. All transactions for a card stay on the same side of the split. Card IDs and transaction IDs are excluded from the feature vector. This experiment tests generalization to unseen cards within the same period. A future-period test would answer a different question about performance over time.

The saved pipeline assigns a score between 0 and 1. Scores of at least **0.5** produce `ml_prediction = 1`. The job can score unlabelled rows. It skips training if the day has no Silver data or the training subset lacks either class.

## Model evaluation

The following results come from the **14 December 2026** demonstration. New synthetic runs will produce different values.

| Dataset | Ordinary | Injected fraud | Total |
|---|---:|---:|---:|
| Training cards | 8,487 | 526 | 9,013 |
| Held-out cards | 1,817 | 134 | 1,951 |
| All cards | 10,304 | 660 | 10,964 |

### Predictions on held-out cards

| Actual outcome | Predicted ordinary | Predicted fraud |
|---|---:|---:|
| Ordinary | 1,800 | 17 |
| Injected fraud | 89 | 45 |

| Metric | Result | Interpretation |
|---|---:|---|
| Precision | 72.58% | 45 of 62 flagged payments were injected frauds. |
| Recall | 33.58% | The model detected 45 of 134 injected frauds. |
| F1 | 45.92% | Harmonic mean of precision and recall at the chosen threshold. |
| ROC-AUC | 0.831 | Measures how well the model ranks fraud above ordinary payments across thresholds. |

**The main limitation is recall.** At the chosen threshold, the model missed 89 injected frauds. For example, the live travel rule compares locations, while the model receives no distance feature. A useful follow-up experiment would add distance and elapsed time, then compare recall at a similar precision.

The Gold table contains **321 positive predictions across all 10,964 payments**, including training cards. Only the 62 positive predictions on held-out cards contribute to test precision. The [verification job](batch/check_ml.py) reloaded the saved model and reproduced all 10,964 scores and decisions with unique transaction IDs. This checks storage and reproducibility separately from predictive accuracy.

## Spark versus Flink latency

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka
    participant S as Spark
    participant F as Flink SQL
    participant M as Latency monitor
    participant G as Prometheus and Grafana
    P->>K: Publish payment with sent_at
    par Same risky merchant rule
        K->>S: Read transaction
        S->>K: Write Spark benchmark alert
    and
        K->>F: Read transaction
        F->>K: Write Flink benchmark alert
    end
    K->>M: Deliver alerts from separate topics
    M->>M: Compute received_at minus sent_at
    M-->>G: Expose latency metrics by engine
```

The [monitor](benchmark/monitor.py) measures end-to-end delivery time, including Kafka transport, engine processing and alert consumption. Grafana displays median and P95 estimates, mean, maximum and the percentage above five seconds. In a live check, all 68 benchmark alerts in the shared observation window matched the original transaction IDs and timestamps across both engines.

**Workload matters.** With `BENCHMARK_SPARK_ONLY=0`, Spark also runs four rules, transaction storage and alert archival. Flink runs the benchmark rule alone. These timings describe the deployed system. For a controlled comparison, use a fresh campaign, the same watchlist and input, comparable resources and separate warm-up and measurement periods. Setting `BENCHMARK_SPARK_ONLY=1` pauses the regular Spark queries, including the Bronze ingestion needed by ML training.

See the [benchmark protocol](docs/latency-benchmark.md) and [campaign guide](docs/benchmark-tests.md) for the isolated experiment.

## Reproduce the demonstration

### 1. Start the local stack

Use Docker Engine with Docker Compose v2 and Bash. Run the following from the repository root on Linux. The exports override machine-specific paths and the Docker socket group in the supplied demo configuration. Airflow uses that socket to launch batch jobs, so run this stack on a trusted development machine.

```bash
export BENCHMARK_CAMPAIGN_DIR="$PWD/campaign"
export DOCKER_GID="$(stat -c '%g' /var/run/docker.sock)"
docker compose --env-file infra/.env -f infra/docker-compose.yaml up -d --build spark-batch ml-db
docker compose --env-file infra/.env -f infra/docker-compose.yaml up -d
docker compose --env-file infra/.env -f infra/docker-compose.yaml ps -a
```

The first start builds images and downloads dependencies. Wait for Spark to log a stored transaction batch before starting the daily jobs. A successful initialization or SQL submission container may show `Exited (0)`.

```bash
docker logs --tail 100 spark-streaming 2>&1 | grep 'stored .* transactions'
docker exec airflow airflow tasks list paytanja_daily --tree
```

If an existing Airflow installation has the DAG paused, run `docker exec airflow airflow dags unpause paytanja_daily`.

### 2. Inspect the live system

| Interface | What to inspect |
|---|---|
| [Kafka UI](http://localhost:8088) | Open the transactions topic and compare the message key with the JSON card pseudonym. |
| [Grafana fraud alerts](http://localhost:3000/d/paytanja-fraud-alerts) | Inspect alerts grouped by rule. |
| [Grafana latency comparison](http://localhost:3000/d/paytanja-latency-comparison) | Compare the two engines over the same observation period. |
| [FastAPI](http://localhost:8000/docs) | Query a recent card history using a pseudonym copied from Kafka. |
| [Airflow](http://localhost:8082) | Open the daily DAG and inspect the training task logs. |

### Present the ML dashboards

1. Open [ML model performance](http://localhost:3000/d/paytanja-ml-performance) and select a model date. Explain how many held-out frauds the model detected and how many it missed. Compare precision with recall.
2. Open [ML prediction explorer](http://localhost:3000/d/paytanja-ml-predictions). The default view includes all payments scored on that day. The histogram groups scores into ten percentage bands. The table lists the highest 500 matching scores.
3. Set **Cards** to **Held out** and **Outcome** to **Missed fraud**. Pick a payment just below 50% and compare its amount, earlier payments and watchlist status with a detected fraud. Change the outcome to **False alarm** to illustrate the trade-off of lowering the threshold.

The performance dashboard covers the entire model lookback window. The explorer covers one UTC day. Counts can differ when a model uses multiple days. Grafana queries a read-only PostgreSQL account. Airflow updates the reporting tables after training, so incoming Kafka events appear after the next batch. To refresh an existing model without retraining, use the date of a saved model.

```bash
docker exec spark-batch bash /opt/app/infra/spark/submit-batch.sh publish_ml --date 2026-12-14
```

### 3. Train and verify without waiting overnight

Choose a UTC day with stored Bronze transactions. Run these commands outside an active Airflow run or timed benchmark. The verification command is a manual check after the four scheduled tasks.

```bash
day=$(date -u +%F)
for job in bronze_to_silver silver_to_gold ml_fraud publish_ml check_ml; do
  docker exec spark-batch bash /opt/app/infra/spark/submit-batch.sh "$job" --date "$day" || break
done
```

The training log reports class counts and evaluation metrics. In the final verification output, `total`, `unique_ids` and `verified` should be equal and positive. Reprocessing a day replaces its model and score partition.

### 4. Examine the saved predictions

The pipeline is stored under `/opt/warehouse/models/ml_fraud/YYYY-MM-DD` in the shared warehouse. The following query shows the highest scores for held-out cards in the latest scored partition.

```bash
docker exec -i spark-batch /opt/spark/bin/spark-sql --master 'local[2]' <<'SQL'
SELECT transaction_id, event_timestamp, ml_fraud_score, ml_prediction
FROM paytanja.gold.ml_fraud_scores
WHERE holdout = true
  AND model_date = (SELECT MAX(model_date) FROM paytanja.gold.ml_fraud_scores)
ORDER BY ml_fraud_score DESC
LIMIT 10;
SQL
```

To stop the stack while preserving the warehouse and model volumes, run `docker compose --env-file infra/.env -f infra/docker-compose.yaml down`.
