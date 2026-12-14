"""Shared fixtures for local Spark tests and the benchmark validation suite."""

import json
from contextlib import closing
from pathlib import Path

import pytest


@pytest.fixture(scope="session")
def parity_dataset():
    path = Path(__file__).parent / "fixtures" / "risky-merchant-parity.json"
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def benchmark_watchlist():
    return Path(__file__).resolve().parents[1] / "schemas" / "risky_merchants.json"


@pytest.fixture
def monitor_config():
    return {
        "run_id": "monitor-001",
        "group_id": "paytanja-latency-monitor-monitor-001",
        "bootstrap_servers": "kafka.test:9092",
        "spark_topic": "alerts-spark-benchmark",
        "flink_topic": "alerts-flink-benchmark",
        "starting_offsets": "earliest",
    }


@pytest.fixture
def monitor_db(tmp_path, monitor_config):
    from benchmark.monitor_store import initialize, open_database

    path = tmp_path / "latency.sqlite"
    with closing(open_database(path)) as db:
        initialize(db, **monitor_config)
        yield path, db


@pytest.fixture
def partitioned_monitor_db(monitor_db, monitor_config):
    from benchmark.monitor_store import PartitionBounds, assign_offsets

    _, db = monitor_db
    assign_offsets(
        db,
        [PartitionBounds(monitor_config[f"{engine}_topic"], 0, 0, 0, None) for engine in ("spark", "flink")],
        monitor_config["starting_offsets"],
    )
    return monitor_db


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("PayTanja-UnitTests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture
def card_secret(monkeypatch):
    monkeypatch.setenv("CARD_HMAC_KEY", "a" * 64)
