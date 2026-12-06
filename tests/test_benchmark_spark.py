"""Unit and local Spark coverage for the benchmark and its business boundary."""

from argparse import Namespace
from collections import Counter
import json
import sys
from unittest.mock import Mock

from pyspark.errors import PySparkException
import pytest

from benchmark.watchlist import load_watchlist
from streaming import benchmark
from streaming.rules.merchant import risky_merchant_alerts
from streaming.sources import kafka_source
from streaming.spark_parse import BENCHMARK_METADATA, detection_frame, parse_transactions


def raw_transactions(spark, transactions):
    return spark.createDataFrame(
        [(json.dumps(transaction).encode("utf-8"),) for transaction in transactions],
        "value BINARY",
    )


@pytest.fixture
def merchant_frame(spark, benchmark_watchlist):
    merchants, _ = load_watchlist(benchmark_watchlist)
    return spark.createDataFrame(merchants, "merchant_id STRING, reason STRING")


def test_local_spark_risky_merchant_matches_ground_truth(spark, parity_dataset, merchant_frame):
    cases = parity_dataset["common"]
    raw = raw_transactions(spark, (case["transaction"] for case in cases))
    parsed = parse_transactions(raw, benchmark_run_id=parity_dataset["run_id"])
    events = detection_frame(parsed)
    assert set(BENCHMARK_METADATA) <= set(events.columns)
    assert "evaluation_label" not in events.columns

    alerts = risky_merchant_alerts(
        events, merchant_frame, Namespace(watermark_delay="1 minute"), passthrough=BENCHMARK_METADATA,
    )
    payload = benchmark.benchmark_payload(alerts)
    assert payload.columns == ["key", "value"]
    actual = [(row.key, json.loads(row.value)) for row in payload.collect()]
    expected = {
        case["expected"]["transaction_id"]: {**case["expected"], "engine": "spark"}
        for case in cases if case["expected"] is not None
    }
    assert Counter(key for key, _ in actual) == Counter(expected.keys())
    assert dict(actual) == expected


@pytest.mark.parametrize("case_id", ["invalid-event-date", "invalid-amount-text", "date-only"])
def test_local_spark_ansi_compatibility_cases(spark, parity_dataset, case_id):
    case, = [case for case in parity_dataset["compatibility"] if case["id"] == case_id]
    previous = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        parsed = parse_transactions(
            raw_transactions(spark, [case["transaction"]]), benchmark_run_id=parity_dataset["run_id"],
        )
        projection = parsed.select("transaction_id", "event_timestamp", "amount", "is_valid")
        if case["spark_ansi"] == "error":
            with pytest.raises(PySparkException) as error:
                projection.collect()
            assert error.value.getCondition() in {"CAST_INVALID_INPUT", "CANNOT_PARSE_TIMESTAMP"}
        else:
            row, = projection.collect()
            assert row.transaction_id == case_id
            assert row.is_valid and row.event_timestamp.hour == 0
    finally:
        spark.conf.set("spark.sql.ansi.enabled", previous)


def test_local_spark_legacy_business_projection(spark, parity_dataset, merchant_frame):
    legacy = next(case["transaction"] for case in parity_dataset["common"] if case["id"] == "unscoped-legacy")
    parsed = parse_transactions(raw_transactions(spark, [legacy]))
    assert set(BENCHMARK_METADATA).isdisjoint(parsed.columns)
    assert [(row.transaction_id, row.is_valid, row.evaluation_label) for row in parsed.collect()] == [
        ("unscoped-legacy", True, False),
    ]

    alerts = risky_merchant_alerts(detection_frame(parsed), merchant_frame, Namespace(watermark_delay="1 minute"))
    assert alerts.columns == [
        "alert_id", "transaction_id", "card_id", "rule", "fraud_score", "detected_at", "event_timestamp", "details",
    ]
    alert, = alerts.collect()
    assert alert.alert_id and alert.detected_at and alert.event_timestamp
    assert (alert.transaction_id, alert.card_id, alert.rule, alert.fraud_score) == (
        "unscoped-legacy", "card-parity", "risky_merchant", 0.7,
    )
    assert json.loads(alert.details) == {"merchant_id": "m-risk-01", "reason": "known_mule"}


def test_local_spark_empty_watchlist(spark, parity_dataset):
    events = detection_frame(parse_transactions(
        raw_transactions(spark, [parity_dataset["common"][0]["transaction"]]),
        benchmark_run_id=parity_dataset["run_id"],
    ))
    empty = spark.createDataFrame([], "merchant_id STRING, reason STRING")
    alerts = risky_merchant_alerts(events, empty, Namespace(watermark_delay="1 minute"), passthrough=BENCHMARK_METADATA)
    assert benchmark.benchmark_payload(alerts).collect() == []


@pytest.mark.parametrize(
    ("benchmark_mode", "group_option", "fail_on_data_loss"),
    [(False, "kafka.group.id", "false"), (True, "groupIdPrefix", "true")],
)
def test_kafka_source_scopes_consumer_settings(benchmark_mode, group_option, fail_on_data_loss):
    builder = Mock()
    builder.format.return_value = builder
    builder.option.return_value = builder
    session = Namespace(readStream=builder)
    settings = Namespace(kafka_bootstrap_servers="kafka.test:9092", kafka_starting_offsets="earliest")
    group = "paytanja-spark-benchmark-run-1" if benchmark_mode else "paytanja-business"
    options = {"fail_on_data_loss": True, "use_group_prefix": True} if benchmark_mode else {}

    assert kafka_source(session, settings, "transactions", group, **options) is builder.load.return_value
    builder.format.assert_called_once_with("kafka")
    assert dict(call.args for call in builder.option.call_args_list) == {
        "kafka.bootstrap.servers": "kafka.test:9092",
        "subscribe": "transactions",
        "startingOffsets": "earliest",
        "failOnDataLoss": fail_on_data_loss,
        group_option: group,
        "maxOffsetsPerTrigger": "1000",
    }


@pytest.mark.parametrize("change_after_hash", [False, True])
def test_spark_rejects_watchlist_digest_mismatch(monkeypatch, tmp_path, capsys, change_after_hash):
    path = tmp_path / "watchlist.json"
    path.write_bytes(b"[]")
    _, digest = load_watchlist(path)
    if change_after_hash:
        path.write_bytes(b"[]\n")
    else:
        digest = "0" * 64
    session = Mock()
    monkeypatch.setattr(benchmark, "build_session", session)
    monkeypatch.setattr(sys, "argv", [
        "streaming.benchmark", "--run-id", "parity-001", "--checkpoint-dir", str(tmp_path),
        "--watchlist", str(path), "--watchlist-sha256", digest,
    ])

    with pytest.raises(SystemExit) as error:
        benchmark.main()
    assert error.value.code == 2
    assert "does not match the watchlist file" in capsys.readouterr().err
    session.assert_not_called()
