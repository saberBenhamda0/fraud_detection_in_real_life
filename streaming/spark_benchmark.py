"""Spark side of the Spark-vs-Flink latency benchmark: the risky_merchant rule only.

The query reads the transactions topic with its own consumer group and checkpoint, applies the same
watchlist file as the Flink job (verified by SHA-256), and publishes one JSON alert per matching
transaction to the Spark benchmark topic. It is independent of the production alert queries that
write to the alertes topic.

Environment (set in infra/.env and passed by docker-compose to the streaming container):
  BENCHMARK_RUN_ID                      required to enable the query
  BENCHMARK_WATCHLIST_SHA256            required, SHA-256 of the frozen watchlist file
  BENCHMARK_WATCHLIST_PATH_IN_CONTAINER default /campaign/risky_merchants.json
  BENCHMARK_SPARK_ALERTS_TOPIC          default alerts-spark-benchmark
  BENCHMARK_SPARK_GROUP_PREFIX          default paytanja-spark-benchmark
  BENCHMARK_SPARK_TRIGGER               default "3 seconds"
  BENCHMARK_STARTING_OFFSETS            default latest (same as the Flink job)
  BENCHMARK_SPARK_ONLY                  1/true: run only this query (fair latency measurement)
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from config.settings import Settings
from streaming.rules.merchant import risky_merchant_alerts
from streaming.sinks import _checkpoint
from streaming.sources import kafka_source
from streaming.spark_parse import detection_frame, parse_transactions

logger = logging.getLogger(__name__)

VALID_PHASES = ("warmup", "measure")
WATCHLIST_SCHEMA = StructType(
    [
        StructField("merchant_id", StringType(), False),
        StructField("reason", StringType(), False),
    ]
)


@dataclass(frozen=True)
class BenchmarkConfig:
    run_id: str
    alerts_topic: str
    group_prefix: str
    watchlist_path: str
    watchlist_sha256: str
    trigger: str
    starting_offsets: str
    only: bool

    @classmethod
    def from_env(cls) -> BenchmarkConfig | None:
        """Return None when the benchmark is not enabled (no BENCHMARK_RUN_ID)."""
        run_id = os.environ.get("BENCHMARK_RUN_ID", "").strip()
        if not run_id:
            return None
        expected_sha = os.environ.get("BENCHMARK_WATCHLIST_SHA256", "").strip().lower()
        if not expected_sha:
            raise RuntimeError("BENCHMARK_WATCHLIST_SHA256 must be set when BENCHMARK_RUN_ID is set")
        return cls(
            run_id=run_id,
            alerts_topic=os.environ.get("BENCHMARK_SPARK_ALERTS_TOPIC", "alerts-spark-benchmark"),
            group_prefix=os.environ.get("BENCHMARK_SPARK_GROUP_PREFIX", "paytanja-spark-benchmark"),
            watchlist_path=os.environ.get(
                "BENCHMARK_WATCHLIST_PATH_IN_CONTAINER", "/campaign/risky_merchants.json"
            ),
            watchlist_sha256=expected_sha,
            trigger=os.environ.get("BENCHMARK_SPARK_TRIGGER", "3 seconds"),
            starting_offsets=os.environ.get("BENCHMARK_STARTING_OFFSETS", "latest"),
            only=os.environ.get("BENCHMARK_SPARK_ONLY", "").strip().lower() in ("1", "true", "yes"),
        )


def load_campaign_watchlist(spark, path: str, expected_sha256: str):
    """Read the frozen watchlist, verify its SHA-256 and return a (merchant_id, reason) DataFrame."""
    payload = Path(path).read_bytes()
    actual = hashlib.sha256(payload).hexdigest()
    if actual != expected_sha256:
        raise RuntimeError(
            f"Watchlist {path} has SHA-256 {actual}, expected {expected_sha256}. "
            "Update BENCHMARK_WATCHLIST_SHA256 or restore the frozen file."
        )
    try:
        records = json.loads(payload)
    except ValueError as error:
        raise RuntimeError(f"Invalid watchlist JSON in {path}: {error}") from error
    if not isinstance(records, list) or not records:
        raise RuntimeError(f"Watchlist {path} must be a non-empty JSON array")

    rows = []
    seen = set()
    for index, record in enumerate(records, start=1):
        if not isinstance(record, dict):
            raise RuntimeError(f"Watchlist entry {index} must be an object")
        merchant_id = record.get("merchant_id")
        reason = record.get("reason")
        if not isinstance(merchant_id, str) or not merchant_id.strip():
            raise RuntimeError(f"Watchlist entry {index} needs a nonblank merchant_id")
        if not isinstance(reason, str) or not reason.strip():
            raise RuntimeError(f"Watchlist entry {index} needs a nonblank reason")
        if merchant_id in seen:
            raise RuntimeError(f"Duplicate merchant_id {merchant_id!r} in watchlist")
        seen.add(merchant_id)
        rows.append((merchant_id, reason))
    logger.info("Benchmark watchlist loaded: %d merchants sha256=%s", len(rows), actual)
    return spark.createDataFrame(rows, WATCHLIST_SCHEMA)


def start_benchmark_query(spark, settings: Settings, config: BenchmarkConfig):
    watchlist = load_campaign_watchlist(spark, config.watchlist_path, config.watchlist_sha256)
    raw = kafka_source(
        spark,
        settings,
        settings.kafka_transactions_topic,
        f"{config.group_prefix}-{config.run_id}",
        starting_offsets=config.starting_offsets,
    )
    # Records of other runs are dropped inside parse_transactions; run_id/phase/sent_at are kept.
    transactions = detection_frame(parse_transactions(raw, benchmark_run_id=config.run_id))
    alerts = risky_merchant_alerts(
        transactions, watchlist, settings, passthrough=("run_id", "phase", "sent_at")
    )
    # Same JSON shape as the Flink alert so the latency monitor treats both engines alike.
    payload = alerts.select(
        F.col("transaction_id").cast("string").alias("key"),
        F.to_json(
            F.struct(
                F.col("transaction_id"),
                F.col("run_id"),
                F.when(F.col("phase").isin(*VALID_PHASES), F.col("phase")).alias("phase"),
                F.col("sent_at"),
                F.lit("spark").alias("engine"),
                F.col("rule"),
                F.col("fraud_score").cast("double").alias("fraud_score"),
            )
        ).alias("value"),
    )
    return (
        payload.writeStream.queryName("benchmark-spark-risky-merchant")
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("topic", config.alerts_topic)
        .option("kafka.acks", "all")
        .option("checkpointLocation", _checkpoint(settings, f"benchmark-{config.run_id}"))
        .outputMode("append")
        .trigger(processingTime=config.trigger)
        .start()
    )