"""Verify the collector against deterministic, persisted monitor measurements."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
import json

import pytest
from prometheus_client import CollectorRegistry

from benchmark.metrics import BUCKETS_US, SQLiteCollector
from benchmark.monitor import observe
from benchmark.monitor_store import open_database, persist, read_latency_histogram


def sample_map(families):
    return {
        (sample.name, tuple(sorted(sample.labels.items()))): sample.value
        for family in families for sample in family.samples
    }


def metric(samples, name, *, engine=None, le=None):
    labels = {}
    if engine is not None:
        labels.update(engine=engine, rule="risky_merchant")
    if le is not None:
        labels["le"] = le
    return samples["paytanja_benchmark_" + name, tuple(sorted(labels.items()))]


def test_histogram_measure_phase_and_operational_counters(partitioned_monitor_db, monitor_config):
    path, db = partitioned_monitor_db
    sent = datetime(2026, 12, 6, 10, 0, 0, 125001, tzinfo=UTC)
    run_id = monitor_config["run_id"]

    def write(engine, offset, transaction_id, latency_us, **changes):
        payload = {
            "transaction_id": transaction_id, "run_id": run_id, "phase": "measure",
            "sent_at": "2026-12-06T10:00:00.125001Z", "engine": engine,
            "rule": "risky_merchant", "fraud_score": 0.7, **changes,
        }
        result = observe(json.dumps(payload).encode(), transaction_id.encode(), run_id=run_id,
                         engine=engine, received_at=sent + timedelta(microseconds=latency_us))
        persist(db, monitor_config[f"{engine}_topic"], 0, offset, result)

    latencies = (100_000, 4_999_000, 5_000_000, 5_001_000, 5_000_001)
    for offset, latency in enumerate(latencies):
        write("spark", offset, f"spark-{offset}", latency)
    write("spark", 5, "warmup", 50_000_000, phase="warmup")
    write("spark", 6, "spark-0", 40_000_000)
    write("spark", 0, "spark-0", 30_000_000)
    write("spark", 7, "foreign", 25_000_000, run_id="foreign-run")
    write("spark", 7, "foreign", 25_000_000, run_id="foreign-run")
    write("spark", 8, "bad-timestamp", 20_000_000, sent_at=None)
    write("spark", 9, "untrusted-rule", 35_000_000, rule="untrusted")
    write("spark", 9, "untrusted-rule", 35_000_000, rule="untrusted")
    write("flink", 0, "spark-0", 250_000)

    assert BUCKETS_US == (
        100_000, 250_000, 500_000, 1_000_000, 2_000_000, 3_000_000, 5_000_000,
        10_000_000, 20_000_000, 30_000_000, 60_000_000,
    )
    integer_rows = {row["engine"]: row for row in read_latency_histogram(db, BUCKETS_US)}
    spark_row = integer_rows["spark"]
    assert spark_row["whole_seconds"] * 1_000_000 + spark_row["fractional_us"] == sum(latencies)
    assert spark_row["maximum_us"] == 5_001_000

    registry = CollectorRegistry()
    registry.register(SQLiteCollector(path, run_id))
    samples = sample_map(registry.collect())
    buckets = ["0.1", "0.25", "0.5", "1", "2", "3", "5", "10", "20", "30", "60", "+Inf"]
    assert [metric(samples, "latency_seconds_bucket", engine="spark", le=label) for label in buckets] == [
        1, 1, 1, 1, 1, 1, 3, 5, 5, 5, 5, 5,
    ]
    assert [metric(samples, "latency_seconds_bucket", engine="flink", le=label) for label in buckets] == [
        0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    ]
    for engine, count, total_us, max_us, above in (
        ("spark", 5, sum(latencies), 5_001_000, 2), ("flink", 1, 250_000, 250_000, 0),
    ):
        assert metric(samples, "latency_seconds_bucket", engine=engine, le="+Inf") == count
        assert metric(samples, "latency_seconds_count", engine=engine) == count
        assert metric(samples, "valid_measurements_total", engine=engine) == count
        assert metric(samples, "latency_seconds_sum", engine=engine) == total_us / 1_000_000
        assert metric(samples, "latency_max_seconds", engine=engine) == max_us / 1_000_000
        assert metric(samples, "over_five_seconds_total", engine=engine) == above

    for name, expected in {
        "messages_received_total": 8, "logical_alerts_total": 7, "invalid_messages_total": 1,
        "duplicates_total": 1, "kafka_replays_total": 1,
    }.items():
        assert metric(samples, name, engine="spark") == expected
    for name in (
        "unattributed_invalid_messages_total", "unattributed_kafka_replays_total",
        "other_run_messages_total", "other_run_kafka_replays_total", "collector_up",
    ):
        assert metric(samples, name) == 1
    assert metric(samples, "collection_errors_total") == 0

    for name, label_pairs in samples:
        labels = dict(label_pairs)
        assert set(labels) in (set(), {"engine", "rule"}, {"engine", "rule", "le"})
        assert not {"run_id", "transaction_id", "card_id"} & labels.keys()
        if labels:
            assert labels["engine"] in {"spark", "flink"}
            assert labels["rule"] == "risky_merchant"
        if name.endswith("_bucket"):
            assert labels["le"] in buckets
    assert sample_map(registry.collect()) == samples
    assert sample_map(SQLiteCollector(path, run_id).collect()) == samples


def test_empty_database_reports_zero_counts_without_a_maximum(monitor_db, monitor_config):
    path, _ = monitor_db
    samples = sample_map(SQLiteCollector(path, monitor_config["run_id"]).collect())
    assert metric(samples, "collector_up") == 1
    assert metric(samples, "collection_errors_total") == 0
    assert all(not name.endswith("latency_max_seconds") for name, _ in samples)
    for engine in ("spark", "flink"):
        assert metric(samples, "latency_seconds_bucket", engine=engine, le="+Inf") == 0
        assert metric(samples, "latency_seconds_count", engine=engine) == 0
        assert metric(samples, "latency_seconds_sum", engine=engine) == 0
        assert metric(samples, "valid_measurements_total", engine=engine) == 0
        assert metric(samples, "over_five_seconds_total", engine=engine) == 0


def test_collector_reports_sqlite_failure_then_recovers(monitor_db, monitor_config, tmp_path):
    path, _ = monitor_db
    offline = tmp_path / "unavailable.sqlite"
    collector = SQLiteCollector(offline, monitor_config["run_id"])
    for failure_count in (1, 2):
        samples = sample_map(collector.collect())
        assert metric(samples, "collector_up") == 0
        assert metric(samples, "collection_errors_total") == failure_count
        assert len(samples) == 2

    # Back up through SQLite to include pages still present in the WAL.
    with closing(open_database(path, read_only=True)) as source, closing(open_database(offline)) as target:
        source.backup(target)
    recovered = sample_map(collector.collect())
    assert metric(recovered, "collector_up") == 1
    assert metric(recovered, "collection_errors_total") == 2
    assert metric(recovered, "valid_measurements_total", engine="spark") == 0
    assert metric(sample_map(SQLiteCollector(offline, monitor_config["run_id"]).collect()), "collection_errors_total") == 0


@pytest.mark.parametrize("run_id", ["another-run", ""])
def test_collector_refuses_foreign_database(monitor_db, run_id):
    path, _ = monitor_db
    samples = sample_map(SQLiteCollector(path, run_id).collect())
    assert metric(samples, "collector_up") == 0
    assert metric(samples, "collection_errors_total") == 1
    assert len(samples) == 2
