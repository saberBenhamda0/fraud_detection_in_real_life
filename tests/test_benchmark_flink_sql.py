"""Flink SQL rendering and opt-in parity against running benchmark engines."""

from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic

import pytest

from benchmark import flink_sql


@pytest.fixture
def flink_arguments(monkeypatch, benchmark_watchlist):
    monkeypatch.delenv("KAFKA_ALERTS_TOPIC", raising=False)
    monkeypatch.delenv("KAFKA_TRANSACTIONS_TOPIC", raising=False)
    digest = sha256(benchmark_watchlist.read_bytes()).hexdigest()
    return [
        "benchmark.flink_sql", "--bootstrap-servers", "kafka.test:9092, [::1]:9092", "--run-id", "parity-001",
        "--watchlist", str(benchmark_watchlist), "--watchlist-sha256", digest,
        "--checkpoint-dir", "file:///checkpoints", "--render-only",
    ]


def test_flink_rendered_sql_contract(monkeypatch, flink_arguments, capsys):
    monkeypatch.setattr(sys, "argv", flink_arguments)
    flink_sql.main()
    sql = capsys.readouterr().out
    flink_sql.main()
    assert capsys.readouterr().out == sql
    assert not re.search(r"\$\{?\w+", sql)

    source = sql.split("CREATE TEMPORARY TABLE benchmark_transactions", 1)[1].split(");", 1)[0]
    sink = sql.split("CREATE TEMPORARY TABLE benchmark_alerts", 1)[1].split(");", 1)[0]
    for fragment in (
        "'topic' = 'transactions'", "'properties.bootstrap.servers' = 'kafka.test:9092,[::1]:9092'",
        "'properties.group.id' = 'paytanja-flink-benchmark-parity-001'",
        "'scan.startup.mode' = 'latest-offset'", "'properties.enable.auto.commit' = 'false'",
        "'properties.allow.auto.create.topics' = 'false'", "'value.format' = 'raw'",
    ):
        assert fragment in source
    for fragment in (
        "'topic' = 'alerts-flink-benchmark'", "'key.fields' = 'transaction_id'", "'key.format' = 'raw'",
        "'value.format' = 'json'", "'value.fields-include' = 'ALL'",
        "'value.json.encode.ignore-null-fields' = 'false'", "'properties.acks' = 'all'",
        "'sink.delivery-guarantee' = 'at-least-once'",
    ):
        assert fragment in sink
    assert re.search(r"transaction_id STRING,\s+run_id STRING,\s+phase STRING,\s+sent_at STRING,"
                     r"\s+engine STRING,\s+rule STRING,\s+fraud_score DOUBLE", sink)
    assert "SET 'execution.checkpointing.interval' = '10000 ms';" in sql
    assert "SET 'execution.checkpointing.storage' = 'filesystem';" in sql
    assert "SET 'execution.checkpointing.dir' = 'file:///checkpoints/flink-benchmark/run-parity-001';" in sql
    assert "SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';" in sql
    assert "execution.state-recovery.path" not in sql
    assert 'JSON_QUERY(payload, \'strict $.sent_at\' WITH UNCONDITIONAL ARRAY WRAPPER' in sql
    assert "WHERE run_id = 'parity-001'" in sql
    assert re.search(
        r"INSERT INTO benchmark_alerts\s+SELECT\s+transaction_id,\s+run_id,\s+"
        r"CASE WHEN phase IN \('warmup', 'measure'\) THEN phase ELSE NULL END,\s+sent_at,\s+"
        r"'flink',\s+'risky_merchant',\s+CAST\(0\.7 AS DOUBLE\)",
        sql,
    )
    assert not any(label in sql for label in ("fraude_injectee", "fraud_injected", "evaluation_label"))


def test_flink_restoration_and_special_merchant_literals(monkeypatch, flink_arguments, capsys, tmp_path):
    merchant = "marchand-d'\u00e9t\u00e9\\\u5546\u5e97"
    path = tmp_path / "watchlist.json"
    path.write_bytes(json.dumps([{"merchant_id": merchant, "reason": "test"}], ensure_ascii=False).encode("utf-8"))
    args = flink_arguments + [
        "--watchlist", str(path), "--watchlist-sha256", sha256(path.read_bytes()).hexdigest(),
        "--restore-from", "file:///checkpoints/it's-a-checkpoint", "--starting-offsets", "earliest",
        "--parallelism", "3", "--checkpoint-interval-ms", "2500",
    ]
    monkeypatch.setattr(sys, "argv", args)
    flink_sql.main()
    sql = capsys.readouterr().out
    assert f"merchant_id IN (DECODE(UNHEX('{merchant.encode('utf-8').hex()}'), 'UTF-8'))" in sql
    assert merchant not in sql
    assert "SET 'execution.state-recovery.path' = 'file:///checkpoints/it''s-a-checkpoint';" in sql
    assert "'scan.startup.mode' = 'earliest-offset'" in sql
    assert "SET 'parallelism.default' = '3';" in sql
    assert "SET 'execution.checkpointing.interval' = '2500 ms';" in sql


def test_flink_empty_watchlist_uses_false_predicate(monkeypatch, flink_arguments, capsys, tmp_path):
    path = tmp_path / "empty.json"
    path.write_bytes(b"[]")
    monkeypatch.setattr(sys, "argv", flink_arguments + [
        "--watchlist", str(path), "--watchlist-sha256", sha256(b"[]").hexdigest(),
    ])
    flink_sql.main()
    assert capsys.readouterr().out.rstrip().endswith("AND FALSE;")


@pytest.mark.parametrize(("flag", "value", "diagnostic"), [
    ("--run-id", "Bad-ID", "must match the Spark benchmark run ID format"),
    ("--transactions-topic", "topic,other", "must be a single Kafka topic"),
    ("--alerts-topic", "alertes", "must be a dedicated Flink benchmark topic"),
    ("--group-prefix", "paytanja-spark-benchmark", "must use the paytanja-flink-benchmark namespace"),
    ("--bootstrap-servers", "kafka.test:65536", "must list Kafka host:port addresses"),
    ("--checkpoint-dir", "./relative", "expected an absolute storage URI"),
    ("--restore-from", "file:///state?invalid", "expected an absolute storage URI"),
    ("--starting-offsets", "stored", "invalid choice"),
    ("--parallelism", "0", "expected a positive integer"),
    ("--checkpoint-interval-ms", "0", "expected a positive integer"),
    ("--rest-port", "65536", "invalid JobManager hostname or REST port"),
    ("--watchlist-sha256", "short", "must be a 64-digit hexadecimal SHA-256"),
])
def test_flink_cli_rejects_invalid_parameters(monkeypatch, flink_arguments, capsys, flag, value, diagnostic):
    monkeypatch.setattr(sys, "argv", flink_arguments + [flag, value])
    with pytest.raises(SystemExit) as error:
        flink_sql.main()
    assert error.value.code == 2
    assert diagnostic in capsys.readouterr().err


@pytest.mark.parametrize("flag", ["--run-id", "--watchlist", "--watchlist-sha256", "--checkpoint-dir"])
def test_flink_cli_requires_campaign_parameters(monkeypatch, flink_arguments, capsys, flag):
    index = flink_arguments.index(flag)
    monkeypatch.setattr(sys, "argv", flink_arguments[:index] + flink_arguments[index + 2:])
    with pytest.raises(SystemExit) as error:
        flink_sql.main()
    assert error.value.code == 2
    assert f"required: {flag}" in capsys.readouterr().err


@pytest.mark.parametrize(("content", "digest_source", "code", "diagnostic"), [
    (b"[", b"[", 1, "Invalid watchlist JSON"),
    (b"[]", b"not-the-watchlist", 2, "does not match the frozen watchlist"),
    (b"[]\n", b"[]", 2, "does not match the frozen watchlist"),
])
def test_flink_cli_checks_watchlist(monkeypatch, flink_arguments, capsys, tmp_path,
                                    content, digest_source, code, diagnostic):
    path = tmp_path / "watchlist.json"
    path.write_bytes(digest_source)
    digest = sha256(path.read_bytes()).hexdigest()
    path.write_bytes(content)
    monkeypatch.setattr(sys, "argv", flink_arguments + ["--watchlist", str(path), "--watchlist-sha256", digest])
    with pytest.raises(SystemExit) as error:
        flink_sql.main()
    assert error.value.code == code
    assert diagnostic in capsys.readouterr().err


def test_flink_reports_failed_submission(monkeypatch, flink_arguments, capsys):
    def fail_submission(command, *, check):
        assert check
        assert command[1:-1] == [
            "embedded", "-Dexecution.target=remote", "-Drest.address=test-jobmanager", "-Drest.port=8082", "-f",
        ]
        assert Path(command[-1]).read_text(encoding="utf-8").count("INSERT INTO benchmark_alerts") == 1
        raise subprocess.CalledProcessError(42, command)

    monkeypatch.setattr(flink_sql.subprocess, "run", fail_submission)
    monkeypatch.setattr(sys, "argv", flink_arguments[:-1] + ["--jobmanager", "test-jobmanager", "--rest-port", "8082"])
    with pytest.raises(SystemExit) as error:
        flink_sql.main()
    assert error.value.code == 1
    assert "Flink SQL submission failed" in capsys.readouterr().err


@pytest.mark.integration
@pytest.mark.skipif(os.getenv("RUN_INTEGRATION") != "1", reason="requires explicitly configured Kafka, Spark and Flink")
def test_live_risky_merchant_parity(parity_dataset):
    from confluent_kafka import Consumer, Producer, TopicPartition

    bootstrap = os.environ["PAYTANJA_PARITY_BOOTSTRAP"]
    run_id = os.environ["PAYTANJA_PARITY_RUN_ID"]
    assert re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run_id) and run_id != "different-run"
    timeout = float(os.getenv("PAYTANJA_PARITY_TIMEOUT_S", "120"))
    drain = float(os.getenv("PAYTANJA_PARITY_DRAIN_S", "15"))
    assert 0 < drain < timeout
    topics = {"alerts-spark-benchmark": "spark", "alerts-flink-benchmark": "flink"}
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
    consumer = Consumer({
        "bootstrap.servers": bootstrap, "group.id": f"paytanja-parity-check-{run_id}",
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "auto.offset.reset": "error", "allow.auto.create.topics": False,
    })

    def publish(transactions):
        errors = []

        def record_delivery(error, _message):
            if error is not None:
                errors.append(str(error))

        for transaction in transactions:
            producer.produce("transactions", key=b"card-parity", value=json.dumps(transaction), on_delivery=record_delivery)
        assert producer.flush(timeout) == 0, "pending parity fixture deliveries"
        assert errors == [], errors

    def poll_until(deadline):
        while (remaining := deadline - monotonic()) > 0:
            message = consumer.poll(min(1.0, remaining))
            if message is None:
                continue
            assert message.error() is None, str(message.error())
            payload = json.loads(message.value())
            if payload["run_id"] == run_id:
                yield topics[message.topic()], message.key(), payload

    try:
        positions = []
        for topic in topics:
            metadata = consumer.list_topics(topic=topic, timeout=10).topics[topic]
            assert metadata.error is None and metadata.partitions, f"missing parity output topic {topic}"
            for partition in metadata.partitions:
                _, end = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
                positions.append(TopicPartition(topic, partition, end))
        consumer.assign(positions)

        cases = parity_dataset["common"]
        probe = "parity-readiness-probe"
        publish([{**cases[0]["transaction"], "transaction_id": probe, "run_id": run_id}])
        ready = set()
        for engine, key, payload in poll_until(monotonic() + timeout):
            assert key == probe.encode("utf-8") and payload["transaction_id"] == probe, (
                "run_id already contains unrelated traffic", engine, payload,
            )
            ready.add(engine)
            if ready == set(topics.values()):
                break
        assert ready == set(topics.values()), f"engines that processed the readiness probe: {sorted(ready)}"

        transactions = [dict(case["transaction"]) for case in cases]
        for transaction in transactions:
            if transaction.get("run_id") == parity_dataset["run_id"]:
                transaction["run_id"] = run_id
        expected = {
            case["expected"]["transaction_id"]: {**case["expected"], "run_id": run_id}
            for case in cases if case["expected"] is not None
        }
        publish(transactions)

        actual = {engine: [] for engine in topics.values()}
        deadline = monotonic() + timeout
        drain_deadline = None
        while monotonic() < deadline:
            slice_end = min(deadline, drain_deadline or deadline, monotonic() + 1)
            for engine, key, payload in poll_until(slice_end):
                if payload["transaction_id"] != probe:
                    actual[engine].append((key, payload))
            if drain_deadline is not None and monotonic() >= drain_deadline:
                break
            if drain_deadline is None and all(
                expected.keys() <= {payload["transaction_id"] for _, payload in received}
                for received in actual.values()
            ):
                drain_deadline = monotonic() + drain

        observed = {}
        problems = {}
        for engine, received in actual.items():
            counts = Counter(payload["transaction_id"] for _, payload in received)
            observed[engine] = {
                payload["transaction_id"]: (key, {name: value for name, value in payload.items() if name != "engine"})
                for key, payload in received
            }
            problems[engine] = {
                "missing": sorted(expected.keys() - counts.keys()),
                "unexpected": sorted(counts.keys() - expected.keys()),
                "duplicates": {transaction_id: count for transaction_id, count in counts.items() if count > 1},
                "invalid_alerts": [
                    (key, payload) for key, payload in received if payload["transaction_id"] in expected and (
                        key != payload["transaction_id"].encode("utf-8")
                        or payload != {**expected[payload["transaction_id"]], "engine": engine}
                    )
                ],
            }
        assert not any(any(problem.values()) for problem in problems.values()), problems
        assert observed["spark"] == observed["flink"]
        assert drain_deadline is not None and monotonic() >= drain_deadline, "duplicate observation window incomplete"
    finally:
        consumer.close()
