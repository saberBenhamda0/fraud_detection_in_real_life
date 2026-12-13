"""Monitor message validation, SQLite persistence and mocked Kafka recovery."""

from argparse import Namespace
from contextlib import closing, nullcontext
import csv
from datetime import UTC, datetime, timedelta
import json
import signal
import sqlite3
import sys
from threading import Event
from unittest.mock import Mock

from confluent_kafka import KafkaError, KafkaException, OFFSET_INVALID, TopicPartition
import pytest

from benchmark import monitor
from benchmark.monitor_store import (
    PartitionBounds, assign_offsets, export_csv, initialize, iter_measurements, open_database, persist,
    read_statistics,
)


SENT = datetime(2026, 12, 6, 10, 0, 0, 125001, tzinfo=UTC)
SENT_TEXT = "2026-12-06T10:00:00.125001Z"


@pytest.fixture
def alert(monitor_config):
    return {
        "transaction_id": "tx-001", "run_id": monitor_config["run_id"], "phase": "measure",
        "sent_at": SENT_TEXT, "engine": "spark", "rule": "risky_merchant", "fraud_score": 0.7,
    }


def observe_alert(payload, *, elapsed_us=1, engine="spark", run_id="monitor-001"):
    key = payload["transaction_id"].encode("utf-8")
    return monitor.observe(json.dumps(payload).encode(), key, run_id=run_id, engine=engine,
                           received_at=SENT + timedelta(microseconds=elapsed_us))


@pytest.mark.parametrize(("value", "scope", "anomaly"), [
    (None, "unattributed", "invalid_json"),
    (b"{", "unattributed", "invalid_json"),
    (b"\xff", "unattributed", "invalid_json"),
    (b'{"run_id":"monitor-001","run_id":"monitor-001"}', "unattributed", "invalid_json"),
    (b'{"number":NaN}', "unattributed", "invalid_json"),
    (b"[]", "unattributed", "invalid_structure"),
    (b"{}", "unattributed", "missing_required_field"),
    (b'{"run_id":123}', "unattributed", "invalid_identifier"),
    (b'{"run_id":"other-run"}', "other", "other_run"),
])
def test_observe_rejects_unattributable_payload(value, scope, anomaly):
    observed = monitor.observe(value, None, run_id="monitor-001", engine="spark", received_at=SENT)
    assert (observed.scope, observed.anomalies, observed.latency_us, observed.transaction_id) == (
        scope, (anomaly,), None, None,
    )


@pytest.mark.parametrize(("changes", "omit", "key", "anomalies", "trusted_identity"), [
    ({}, ("sent_at",), b"tx-001", ("missing_required_field", "timestamp_missing"), True),
    ({}, ("phase",), b"tx-001", ("missing_required_field", "phase_missing"), True),
    ({}, ("transaction_id",), b"tx-001", ("missing_required_field", "invalid_identifier"), False),
    ({"transaction_id": ""}, (), b"", ("invalid_identifier",), False),
    ({"transaction_id": 123}, (), b"123", ("invalid_identifier",), False),
    ({"engine": "flink"}, (), b"tx-001", ("engine_mismatch",), False),
    ({}, (), b"bad-key", ("key_mismatch",), False),
    ({"rule": "unknown"}, (), b"tx-001", ("unknown_rule",), False),
    ({"fraud_score": "0.7"}, (), b"tx-001", ("invalid_fraud_score",), False),
    ({"fraud_score": True}, (), b"tx-001", ("invalid_fraud_score",), False),
    ({"fraud_score": 0.6}, (), b"tx-001", ("invalid_fraud_score",), False),
    ({"phase": "setup"}, (), b"tx-001", ("phase_invalid",), True),
    ({"phase": None}, (), b"tx-001", ("phase_missing",), True),
    ({"sent_at": None}, (), b"tx-001", ("timestamp_missing",), True),
    ({"sent_at": "broken"}, (), b"tx-001", ("timestamp_invalid",), True),
    ({"sent_at": "2026-12-06T10:00:00.125001"}, (), b"tx-001", ("timestamp_invalid",), True),
    ({"sent_at": "2026-02-30T10:00:00.125001Z"}, (), b"tx-001", ("timestamp_invalid",), True),
    ({"sent_at": 1765000000}, (), b"tx-001", ("timestamp_invalid",), True),
    ({"card_id": "unexpected"}, (), b"tx-001", ("invalid_structure",), False),
])
def test_observe_rejects_invalid_alert_fields(alert, changes, omit, key, anomalies, trusted_identity):
    payload = {**alert, **changes}
    for field in omit:
        del payload[field]
    observed = monitor.observe(json.dumps(payload).encode(), key, run_id=alert["run_id"], engine="spark",
                               received_at=SENT)
    assert observed.scope == "current"
    assert observed.anomalies == anomalies
    assert observed.latency_us is None
    assert observed.transaction_id == (alert["transaction_id"] if trusted_identity else None)


@pytest.mark.parametrize(("elapsed_us", "over_five_seconds"), [
    (0, 0), (1, 0), (4_999_000, 0), (5_000_000, 0), (5_001_000, 1), (5_000_001, 1),
])
def test_exact_latency_and_strict_threshold(alert, partitioned_monitor_db, monitor_config,
                                            elapsed_us, over_five_seconds):
    _, db = partitioned_monitor_db
    observed = observe_alert({**alert, "sent_at": "2026-12-06T11:00:00.125001+01:00"}, elapsed_us=elapsed_us)
    assert observed.anomalies == ()
    assert observed.sent_at == SENT_TEXT
    assert observed.latency_us == elapsed_us
    persist(db, monitor_config["spark_topic"], 0, 0, observed)
    statistic, = read_statistics(db)
    assert (statistic["valid_measurements"], statistic["maximum_us"], statistic["over_five_seconds"]) == (
        1, elapsed_us, over_five_seconds,
    )


def test_negative_latency_is_invalid(alert):
    observed = observe_alert(alert, elapsed_us=-1)
    assert observed.anomalies == ("negative_latency",)
    assert observed.received_at == "2026-12-06T10:00:00.125000Z"
    assert observed.latency_us is None


def test_initialization_is_repeatable_and_second_run_needs_its_own_database(
        monitor_db, monitor_config, alert, tmp_path):
    _, db = monitor_db
    initialize(db, **monitor_config)
    assert db.execute("SELECT COUNT(*) FROM monitor_run").fetchone()[0] == 1
    other_run = {**monitor_config, "run_id": "monitor-002", "group_id": "paytanja-latency-monitor-monitor-002"}
    with pytest.raises(RuntimeError, match="belongs to a different run"):
        initialize(db, **other_run)
    topic = monitor_config["spark_topic"]
    bounds = [PartitionBounds(topic, 0, 0, 1, None)]
    assign_offsets(db, bounds, "earliest")
    persist(db, topic, 0, 0, observe_alert(alert))
    with closing(open_database(tmp_path / "other.sqlite")) as other_db:
        initialize(other_db, **other_run)
        assign_offsets(other_db, bounds, "earliest")
        persist(other_db, topic, 0, 0, observe_alert(
            {**alert, "run_id": other_run["run_id"]}, run_id=other_run["run_id"],
        ))
        assert [(row["run_id"], row["transaction_id"]) for row in iter_measurements(other_db)] == [
            ("monitor-002", "tx-001"),
        ]
    assert [(row["run_id"], row["transaction_id"]) for row in iter_measurements(db)] == [
        ("monitor-001", "tx-001"),
    ]


def test_deduplication_keeps_first_valid_measurement_per_engine_and_phase(
        partitioned_monitor_db, monitor_config, alert):
    _, db = partitioned_monitor_db
    spark_topic, flink_topic = monitor_config["spark_topic"], monitor_config["flink_topic"]
    cases = [
        {**alert, "sent_at": None}, alert, alert, {**alert, "sent_at": None},
        {**alert, "phase": "warmup"}, {**alert, "sent_at": "2026-12-06T10:00:00.125000Z"},
        {**alert, "transaction_id": "warmup-001", "phase": "warmup"},
        {**alert, "run_id": "other-run"},
    ]
    for offset, payload in enumerate(cases):
        persist(db, spark_topic, 0, offset, observe_alert(payload, elapsed_us=offset))
    persist(db, spark_topic, 0, 1, observe_alert(alert, elapsed_us=1_000))
    persist(db, flink_topic, 0, 0, observe_alert({**alert, "engine": "flink"}, engine="flink", elapsed_us=8))

    assert [(row["engine"], row["transaction_id"], row["latency_us"]) for row in iter_measurements(db)] == [
        ("flink", "tx-001", 8), ("spark", "tx-001", 1), ("spark", "warmup-001", 6),
    ]
    assert len(list(iter_measurements(db, phase="measure"))) == 2
    assert [(row["offset_id"], row["reason"]) for row in db.execute(
        "SELECT offset_id, reason FROM anomalies WHERE topic = ? ORDER BY offset_id, reason", (spark_topic,),
    )] == [
        (0, "timestamp_missing"), (3, "timestamp_missing"),
        (4, "metadata_conflict"), (5, "metadata_conflict"), (7, "other_run"),
    ]
    stats = {(row["scope"], row["engine"], row["phase"]): row for row in read_statistics(db)}
    measure = stats["current", "spark", "measure"]
    assert (measure["messages_received"], measure["valid_measurements"], measure["invalid_measurements"],
            measure["duplicates"], measure["kafka_replays"], measure["logical_alerts"]) == (5, 1, 3, 4, 1, 1)
    assert stats["other", "spark", None]["valid_measurements"] == 0


def test_csv_export_is_identical_after_database_reopen(tmp_path, monitor_config, alert):
    database = tmp_path / "export.sqlite"
    topic = monitor_config["spark_topic"]
    with closing(open_database(database)) as db:
        initialize(db, **monitor_config)
        assign_offsets(db, [PartitionBounds(topic, 0, 0, 2, None)], "earliest")
        persist(db, topic, 0, 0, observe_alert(alert, elapsed_us=5_000_001))
        persist(db, topic, 0, 1, observe_alert({**alert, "sent_at": None}))
    files = [tmp_path / name for name in ("measurements.csv", "anomalies.csv", "counts.csv")]
    export_csv(database, *files)
    saved = [path.read_bytes() for path in files]
    export_csv(database, *files)
    assert [path.read_bytes() for path in files] == saved
    with files[0].open(encoding="utf-8", newline="") as stream:
        measurement, = csv.DictReader(stream)
    assert measurement == {
        "run_id": "monitor-001", "engine": "spark", "rule": "risky_merchant", "transaction_id": "tx-001",
        "phase": "measure", "sent_at": SENT_TEXT, "received_at": "2026-12-06T10:00:05.125002Z",
        "latency_seconds": "5.000001",
    }
    with files[1].open(encoding="utf-8", newline="") as stream:
        anomaly, = csv.DictReader(stream)
    assert (anomaly["reason"], anomaly["offset_id"]) == ("timestamp_missing", "1")
    with files[2].open(encoding="utf-8", newline="") as stream:
        counts, = csv.DictReader(stream)
    assert (counts["valid_measurements"], counts["duplicates"], counts["over_five_seconds"]) == ("1", "1", "1")


@pytest.mark.parametrize(("mode", "expected"), [("earliest", 5), ("latest", 9)])
def test_new_kafka_positions_follow_explicit_start(monitor_db, monitor_config, mode, expected):
    _, db = monitor_db
    topic = monitor_config["spark_topic"]
    assert assign_offsets(db, [PartitionBounds(topic, 0, 5, 9, None)], mode) == [expected]
    recorded, = db.execute("SELECT start_offset, next_offset FROM kafka_positions")
    assert tuple(recorded) == (expected, expected)


def test_kafka_group_with_commit_but_no_ledger_is_rejected(monitor_db, monitor_config):
    _, db = monitor_db
    with pytest.raises(RuntimeError, match="without a SQLite ledger"):
        assign_offsets(db, [PartitionBounds(monitor_config["spark_topic"], 0, 0, 3, 1)], "earliest")
    assert db.execute("SELECT COUNT(*) FROM kafka_positions").fetchone()[0] == 0


@pytest.mark.parametrize(("earliest", "committed", "diagnostic"), [
    (0, 1, "ahead of SQLite"), (1, None, "outside retention"),
])
def test_kafka_cannot_resume_after_a_gap(monitor_db, monitor_config, earliest, committed, diagnostic):
    _, db = monitor_db
    topic = monitor_config["spark_topic"]
    assign_offsets(db, [PartitionBounds(topic, 0, 0, 2, None)], "earliest")
    with pytest.raises(RuntimeError, match=diagnostic):
        assign_offsets(db, [PartitionBounds(topic, 0, earliest, 2, committed)], "earliest")
    next_offset, = db.execute("SELECT next_offset FROM kafka_positions").fetchone()
    assert next_offset == 0


def test_kafka_rejects_skipping_and_allows_expiry_of_a_persisted_offset(monitor_db, monitor_config, alert):
    _, db = monitor_db
    topic = monitor_config["spark_topic"]
    assign_offsets(db, [PartitionBounds(topic, 0, 0, 2, None)], "earliest")
    observed = observe_alert(alert)
    with pytest.raises(RuntimeError, match="refusing to skip messages"):
        persist(db, topic, 0, 1, observed)
    assert list(iter_measurements(db)) == []
    persist(db, topic, 0, 0, observed)
    assert assign_offsets(db, [PartitionBounds(topic, 0, 1, 2, 0)], "earliest") == [1]


def mocked_consumer(alert, topic):
    consumer = Mock()
    message = consumer.poll.return_value
    message.error.return_value = None
    message.topic.return_value = topic
    message.partition.return_value = 0
    message.offset.return_value = 0
    message.value.return_value = json.dumps(alert).encode()
    message.key.return_value = alert["transaction_id"].encode()
    return consumer, message


def test_assignment_uses_mocked_broker_metadata_and_explicit_positions(monitor_db, monitor_config):
    _, db = monitor_db
    topics = {monitor_config[f"{engine}_topic"]: engine for engine in ("spark", "flink")}
    partitions = [TopicPartition(topic, 0) for topic in topics]
    client = Mock()
    args = Namespace(run_id=monitor_config["run_id"], kafka_timeout=5, starting_offsets="earliest")
    stop = Event()
    stop.set()
    monitor.consume(db, client, args, stop, topics)
    on_assign = client.subscribe.call_args.kwargs["on_assign"]
    client.list_topics.side_effect = lambda *, topic, timeout: Namespace(
        topics={topic: Namespace(error=None, partitions={0: object()})},
    )
    client.committed.return_value = [TopicPartition(topic, 0, OFFSET_INVALID) for topic in topics]
    client.get_watermark_offsets.side_effect = [(5, 9), (10, 12)]

    on_assign(client, partitions)

    assigned, = client.assign.call_args.args
    assert [(position.topic, position.partition, position.offset) for position in assigned] == [
        (monitor_config["spark_topic"], 0, 5), (monitor_config["flink_topic"], 0, 10),
    ]
    client.committed.assert_called_once_with(partitions, timeout=5)
    with pytest.raises(RuntimeError, match="only consumer"):
        on_assign(client, partitions[:1])
    client.assign.assert_called_once()
    client.commit.assert_not_called()


def test_commit_follows_durable_sqlite_write(partitioned_monitor_db, monitor_config, alert):
    path, db = partitioned_monitor_db
    topic = monitor_config["spark_topic"]
    consumer, message = mocked_consumer(alert, topic)
    stop = Event()

    def commit(*, message, asynchronous):
        assert not asynchronous
        with closing(open_database(path, read_only=True)) as reader:
            row, = iter_measurements(reader)
            assert (row["transaction_id"], row["latency_us"]) == ("tx-001", 1)
            assert reader.execute("SELECT next_offset FROM kafka_positions WHERE topic = ?", (topic,)).fetchone()[0] == 1
        stop.set()
        return [TopicPartition(topic, 0, message.offset() + 1)]

    consumer.commit.side_effect = commit
    args = Namespace(run_id=alert["run_id"], poll_timeout=0.1)
    monitor.consume(db, consumer, args, stop, {topic: "spark"}, clock=lambda: SENT + timedelta(microseconds=1))
    consumer.commit.assert_called_once_with(message=message, asynchronous=False)
    consumer.subscribe.assert_called_once()
    assert consumer.subscribe.call_args.args == ([topic],)


def test_sqlite_failure_rolls_back_before_kafka_commit(partitioned_monitor_db, monitor_config, alert):
    _, db = partitioned_monitor_db
    topic = monitor_config["spark_topic"]
    db.executescript("""
        CREATE TRIGGER reject_advance BEFORE UPDATE ON kafka_positions
        BEGIN SELECT RAISE(ABORT, 'simulated SQLite failure'); END;
    """)
    consumer, _ = mocked_consumer(alert, topic)
    args = Namespace(run_id=alert["run_id"], poll_timeout=0.1)
    with pytest.raises(sqlite3.IntegrityError, match="simulated SQLite failure"):
        monitor.consume(db, consumer, args, Event(), {topic: "spark"}, clock=lambda: SENT)
    consumer.commit.assert_not_called()
    for table in ("kafka_messages", "logical_alerts", "anomalies"):
        assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
    assert db.execute("SELECT next_offset FROM kafka_positions WHERE topic = ?", (topic,)).fetchone()[0] == 0


@pytest.mark.parametrize("committed_before_failure", [None, 0])
def test_resume_after_commit_failure(tmp_path, monitor_config, alert, committed_before_failure):
    path = tmp_path / "resume.sqlite"
    topic = monitor_config["spark_topic"]
    consumer, message = mocked_consumer(alert, topic)
    consumer.commit.side_effect = KafkaException(KafkaError(KafkaError._TRANSPORT))
    args = Namespace(run_id=alert["run_id"], poll_timeout=0.1)
    with closing(open_database(path)) as db:
        initialize(db, **monitor_config)
        assign_offsets(db, [PartitionBounds(topic, 0, 0, 1, None)], "earliest")
        with pytest.raises(KafkaException):
            monitor.consume(db, consumer, args, Event(), {topic: "spark"}, clock=lambda: SENT)
        consumer.commit.assert_called_once_with(message=message, asynchronous=False)
    with closing(open_database(path)) as reopened:
        initialize(reopened, **monitor_config)
        offset, = assign_offsets(
            reopened, [PartitionBounds(topic, 0, 0, 1, committed_before_failure)], "earliest",
        )
        if committed_before_failure is not None:
            assert offset == 0
            persist(reopened, topic, 0, offset, observe_alert(alert, elapsed_us=99))
        else:
            assert offset == 1
        row, = iter_measurements(reopened)
        assert row["latency_us"] == 0
        statistic, = read_statistics(reopened)
        assert statistic["valid_measurements"] == 1
        assert statistic["kafka_replays"] == (1 if committed_before_failure is not None else 0)


def test_critical_consumer_error_propagates_without_commit(partitioned_monitor_db, monitor_config, alert):
    _, db = partitioned_monitor_db
    topic = monitor_config["spark_topic"]
    consumer, message = mocked_consumer(alert, topic)
    message.error.return_value = KafkaError(KafkaError._TRANSPORT)
    args = Namespace(run_id=alert["run_id"], poll_timeout=0.1)
    with pytest.raises(KafkaException):
        monitor.consume(db, consumer, args, Event(), {topic: "spark"}, clock=lambda: SENT)
    consumer.commit.assert_not_called()
    assert list(iter_measurements(db)) == []


@pytest.mark.parametrize("critical_error", [False, True])
def test_monitor_closes_consumer_on_signal_or_error(monkeypatch, tmp_path, critical_error):
    handlers = Mock()
    consumer = Mock()
    create_consumer = Mock(return_value=consumer)

    def use_consumer(_db, client, _args, stop, _topics):
        assert client is consumer
        assert not stop.is_set()
        if critical_error:
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))
        captured = dict(call.args for call in handlers.call_args_list)
        captured[signal.SIGTERM](signal.SIGTERM, None)
        assert stop.is_set()

    monkeypatch.setattr(monitor.signal, "signal", handlers)
    monkeypatch.setattr(monitor, "Consumer", create_consumer)
    monkeypatch.setattr(monitor, "serve_metrics", lambda *_: nullcontext())
    monkeypatch.setattr(monitor, "consume", use_consumer)
    monkeypatch.setattr(sys, "argv", [
        "benchmark.monitor", "consume", "--run-id", "monitor-001", "--bootstrap-servers", "kafka.test:9092",
        "--database", str(tmp_path / "cli.sqlite"),
    ])
    assert monitor.main() == int(critical_error)
    assert create_consumer.call_args.args[0]["enable.auto.commit"] is False
    consumer.close.assert_called_once_with()
