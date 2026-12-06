"""Expose a read-only SQLite snapshot of one benchmark campaign to Prometheus."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
import logging
from pathlib import Path
import sqlite3
from threading import Lock
from time import monotonic

from prometheus_client import CollectorRegistry, start_http_server
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, HistogramMetricFamily, Metric

from benchmark.monitor_store import RULE, open_database, read_latency_histogram, read_operational_metrics

logger = logging.getLogger(__name__)

PREFIX = "paytanja_benchmark_"
ENGINES = ("spark", "flink")
LABELS = ("engine", "rule")
BUCKETS_US = (100_000, 250_000, 500_000, 1_000_000, 2_000_000, 3_000_000, 5_000_000,
              10_000_000, 20_000_000, 30_000_000, 60_000_000)

OPERATIONAL_COUNTERS = {
    "messages_received": "Attributed Kafka messages at distinct offsets, all phases of the current campaign.",
    "logical_alerts": "Distinct attributed logical alerts, all phases of the current campaign.",
    "invalid_messages": "Attributed Kafka messages with validation anomalies, all phases.",
    "duplicates": "Attributed logical duplicates at distinct Kafka offsets, all phases.",
    "kafka_replays": "Reprocessed Kafka offsets for attributed messages, all phases.",
}


def _snapshot_metrics(operations: list[sqlite3.Row], latency: list[sqlite3.Row]) -> list[Metric]:
    current = {row["metric_engine"]: row for row in operations if row["metric_scope"] == "current"}
    separate = {row["metric_scope"]: row for row in operations if row["metric_scope"] != "current"}
    measure = {row["engine"]: row for row in latency}

    metrics = []
    for counter, help_text in OPERATIONAL_COUNTERS.items():
        family = CounterMetricFamily(PREFIX + counter + "_total", help_text, labels=LABELS)
        for engine in ENGINES:
            row = current.get(engine)
            family.add_metric((engine, RULE), row[counter] if row is not None else 0)
        metrics.append(family)

    for name, scope, column, help_text in (
        ("unattributed_invalid_messages", "unattributed", "messages_received",
         "Invalid Kafka messages without a trusted engine and rule attribution."),
        ("unattributed_kafka_replays", "unattributed", "kafka_replays",
         "Reprocessed Kafka offsets without a trusted engine and rule attribution."),
        ("other_run_messages", "other", "messages_received",
         "Distinct Kafka offsets for other campaigns, excluded from this campaign."),
        ("other_run_kafka_replays", "other", "kafka_replays",
         "Reprocessed Kafka offsets for other campaigns."),
    ):
        row = separate.get(scope)
        metrics.append(CounterMetricFamily(PREFIX + name + "_total", help_text, row[column] if row is not None else 0))

    histogram = HistogramMetricFamily(
        PREFIX + "latency_seconds", "First valid end-to-end latencies in the measure phase.", labels=LABELS,
    )
    valid = CounterMetricFamily(
        PREFIX + "valid_measurements_total", "First valid latency measurements in the measure phase.", labels=LABELS,
    )
    over = CounterMetricFamily(
        PREFIX + "over_five_seconds_total", "Valid measurements strictly above five seconds in the measure phase.",
        labels=LABELS,
    )
    maximum = GaugeMetricFamily(
        PREFIX + "latency_max_seconds", "Exact maximum persisted latency in the measure phase.", labels=LABELS,
    )
    for engine in ENGINES:
        labels = (engine, RULE)
        row = measure.get(engine)
        count = row["sample_count"] if row is not None else 0
        buckets = [
            (format(limit / 1_000_000, "g"), row[f"bucket_{index}"] if row is not None else 0)
            for index, limit in enumerate(BUCKETS_US)
        ]
        buckets.append(("+Inf", count))
        total_us = (row["whole_seconds"] * 1_000_000 + row["fractional_us"]) if row is not None else 0
        histogram.add_metric(labels, buckets, total_us / 1_000_000)
        valid.add_metric(labels, count)
        over.add_metric(labels, row["over_five_seconds"] if row is not None else 0)
        if row is not None:
            maximum.add_metric(labels, row["maximum_us"] / 1_000_000)
    return [*metrics, histogram, valid, over, maximum]


class SQLiteCollector:
    def __init__(self, database: Path, run_id: str):
        self.database = database.resolve()
        self.run_id = run_id
        self._lock = Lock()
        self._errors = 0

    def collect(self) -> Iterator[Metric]:
        # Serialize scrapes within the exporter. The Kafka writer has its own
        # connection and is never held by this lock.
        with self._lock:
            try:
                deadline = monotonic() + 2.0
                with closing(open_database(self.database, read_only=True, timeout=1.0)) as db, db:
                    # Bound long-running scrapes without extending the Kafka writer's transactions.
                    db.set_progress_handler(lambda: int(monotonic() >= deadline), 10_000)
                    db.execute("BEGIN")
                    run = db.execute("SELECT run_id FROM monitor_run WHERE singleton = 1").fetchone()
                    if run is None or run["run_id"] != self.run_id:
                        raise RuntimeError("Metrics database does not belong to the active campaign")
                    operations = read_operational_metrics(db)
                    latency = read_latency_histogram(db, BUCKETS_US)
            except (OSError, RuntimeError, sqlite3.Error) as error:
                self._errors += 1
                logger.warning("Prometheus collection failed (%s)", type(error).__name__)
                healthy = 0
                metrics = []
            else:
                healthy = 1
                metrics = _snapshot_metrics(operations, latency)
            errors = self._errors

        yield GaugeMetricFamily(PREFIX + "collector_up", "Whether the SQLite snapshot was read successfully.", healthy)
        yield CounterMetricFamily(
            PREFIX + "collection_errors_total", "Failed SQLite metric collections since this exporter started.", errors,
        )
        yield from metrics


@contextmanager
def serve_metrics(database: Path, run_id: str, host: str, port: int) -> Iterator[None]:
    registry = CollectorRegistry()
    registry.register(SQLiteCollector(database, run_id))
    server, thread = start_http_server(port, addr=host, registry=registry)
    try:
        logger.info("Prometheus metrics listening on port %d at /metrics", port)
        yield
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
