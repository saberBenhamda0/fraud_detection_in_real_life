"""Report contracts for coverage, boundary statistics, pairing and repeated runs."""

from contextlib import closing
import csv
from datetime import UTC, datetime, timedelta
import json

import pytest

from benchmark import campaign, report
from benchmark.monitor import observe
from benchmark.monitor_store import PartitionBounds, assign_offsets, initialize, open_database, persist


SENT = datetime(2025, 1, 1, 0, 0, 0, 123456, tzinfo=UTC)
STAMP = "2025-01-01T00:00:00.123456Z"


@pytest.mark.parametrize(("values", "p50", "p95"), [
    ([], None, None), ([0], 0, 0), ([10, 20], 10, 20),
    (list(range(20)), 9, 18), ([5_001_000, 5_000_001, 4_999_000, 5_000_000], 5_000_000, 5_001_000),
])
def test_nearest_rank_and_missing_statistics(values, p50, p95):
    stats = report.latency_statistics(values)
    assert (stats["p50_us"], stats["p95_us"]) == (p50, p95)
    assert stats["count"] == len(values)
    if not values:
        assert all(stats[field] is None for field in ("min_us", "mean_us", "max_us", "over_5s_percent"))


def test_threshold_uses_integer_microseconds_and_exact_maximum():
    stats = report.latency_statistics([4_999_000, 5_000_000, 5_000_001, 5_001_000])
    assert stats == {
        "count": 4, "min_us": 4_999_000, "p50_us": 5_000_000, "p95_us": 5_001_000,
        "mean_us": 5_000_000.25, "max_us": 5_001_000, "sum_us": 20_000_001,
        "over_5s": 2, "at_most_5s": 2, "over_5s_percent": 50.0,
    }


def message(offset, engine, txid, *, latency=None, phase="measure", sent_at=STAMP,
            scope="current", rule="risky_merchant", invalid=0, duplicate=0, replays=0):
    return {
        "topic": f"alerts-{engine}-benchmark", "partition_id": 0, "offset_id": offset,
        "engine": engine, "transaction_id": txid, "phase": phase, "scope": scope, "rule": rule,
        "sent_at": sent_at, "invalid": invalid, "duplicate": duplicate, "replay_count": replays, "latency_us": latency,
    }


def test_report_separates_detection_latency_transport_and_paired_samples():
    truth = {txid: {"phase": phase, "expected": expected} for txid, phase, expected in (
        ("shared", "measure", True), ("bad-ts", "measure", True), ("missing", "measure", True),
        ("unconfirmed", "measure", True), ("normal", "measure", False), ("prelude", "warmup", True),
    )}
    confirmed = {txid: {"phase": truth[txid]["phase"], "sent_at": STAMP, "stage": truth[txid]["phase"]}
                 for txid in truth if txid != "unconfirmed"}
    messages = [
        message(0, "spark", "shared", latency=5_000_000),
        message(1, "spark", "shared", duplicate=1, replays=2),
        message(2, "spark", "bad-ts", invalid=1, sent_at=None),
        message(3, "spark", "normal", latency=5_000_001),
        message(4, "spark", "unknown", latency=8),
        message(5, "spark", "prelude", latency=30_000_000, phase="warmup", duplicate=1),
        message(6, "spark", "unconfirmed", latency=9),
        message(7, "spark", None, scope="unattributed", rule=None, phase=None),
        message(8, "spark", None, scope="other", rule=None, phase=None),
        message(0, "flink", "shared", latency=4_999_000),
        message(1, "flink", "bad-ts", latency=9, sent_at="2025-01-01T00:00:00.123455Z"),
        message(2, "flink", "missing", phase=None, invalid=1),
    ]
    anomalies = [{"topic": "alerts-spark-benchmark", "partition_id": 0, "offset_id": 2, "reason": "timestamp_missing"},
                 {"topic": "alerts-spark-benchmark", "partition_id": 0, "offset_id": 7, "reason": "invalid_json"}]
    manifest = {"status": "missing_alerts", "engines": ["spark", "flink"], "mode": "simultaneous"}
    data = report.assemble(manifest, truth, confirmed, messages, anomalies)
    spark, flink = data["engines"]["spark"], data["engines"]["flink"]
    assert spark["expected"] == 3 and spark["received_expected"] == 2
    assert spark["missing"] == ["missing"]
    assert spark["unexpected"] == ["normal", "unknown"]
    assert spark["alerts_for_unconfirmed_transactions"] == ["unconfirmed"]
    assert spark["invalid_metadata_alerts"] == ["bad-ts"]
    assert spark["expected_without_valid_latency"] == ["bad-ts", "missing"]
    assert spark["samples_us"] == {"shared": 5_000_000, "normal": 5_000_001}
    assert spark["duplicates"] == 1 and spark["kafka_replays"] == 2
    assert spark["precision_percent"] == 50 and spark["recall_percent"] == pytest.approx(200 / 3)
    assert spark["latency"]["over_5s"] == 1
    assert spark["threshold_status"] == "insufficient_coverage_or_quality"
    assert flink["received_expected"] == 3 and flink["samples_us"] == {"shared": 4_999_000}
    assert flink["invalid_metadata_alerts"] == ["bad-ts", "missing"]
    assert data["transport"]["other"]["messages"] == 1
    assert {row["reason"] for row in data["anomalies"]} == {"timestamp_missing", "invalid_json"}
    paired = data["paired"]
    assert paired["count"] == 1 and paired["spark_minus_flink"]["p50_us"] == 1_000
    assert paired["flink_faster_percent"] == 100 and paired["spark_faster_percent"] == 0


@pytest.mark.parametrize(("status", "latency", "expected"), [
    ("complete", 5_000_000, "all_valid_samples_at_most_5s"),
    ("complete", 5_000_001, "exceedances"),
    ("complete", None, "no_data"),
    ("interrupted", 0, "invalid_campaign"),
    ("invalid", 0, "invalid_campaign"),
])
def test_threshold_interpretation_requires_coverage_and_campaign_status(status, latency, expected):
    truth = {"tx": {"expected": True, "phase": "measure"}}
    observed = [message(0, "spark", "tx", latency=latency)]
    result = report.assess_engine("spark", {"status": status}, truth,
                                  {"tx": {"phase": "measure", "sent_at": STAMP}}, observed)
    assert result["threshold_status"] == expected


@pytest.fixture
def stored_campaign(tmp_path):
    watchlist = tmp_path / "watchlist.json"
    watchlist.write_bytes(b'[{"merchant_id":"risk","reason":"test"}]')
    inputs = campaign.prepare(tmp_path, "report-001", "spark", 1,
                              workload=campaign.parameters(1, 2, 0, 1, "1"), watchlist=watchlist)
    manifest, _, truth, _ = campaign.load_campaign(inputs)
    journal = inputs / campaign.DELIVERIES
    campaign.write_rows(journal, [
        {"run_id": manifest["run_id"], "transaction_id": row["transaction_id"], "stage": "measure", "phase": "measure",
         "topic": "transactions", "partition": 0, "offset": offset, "sent_at": STAMP}
        for offset, row in enumerate(truth)
    ])
    manifest.update(status="missing_alerts", confirmed_sha256=campaign.digest(journal),
                    publication={"measure": {"confirmed": 2, "confirmed_tps": 2.0}},
                    end_reason="drain_deadline_reached_with_missing_alerts")
    database = tmp_path / "latency.sqlite"
    with closing(open_database(database)) as db:
        kafka = manifest["kafka"]
        initialize(db, run_id=manifest["run_id"], group_id=kafka["monitor_group"],
                   bootstrap_servers=kafka["broker"], spark_topic=kafka["spark_topic"], flink_topic=kafka["flink_topic"],
                   starting_offsets=kafka["monitor_offsets"])
        topic = kafka["spark_topic"]
        assign_offsets(db, [PartitionBounds(topic, 0, 0, 2, None)], "earliest")
        for offset, expected in enumerate(truth):
            txid = expected["transaction_id"]
            payload = {"transaction_id": txid, "run_id": manifest["run_id"], "engine": "spark",
                       "rule": "risky_merchant", "fraud_score": 0.7, "phase": "measure", "sent_at": STAMP}
            persist(db, topic, 0, offset, observe(json.dumps(payload).encode(), txid.encode(), run_id=manifest["run_id"],
                                                  engine="spark", received_at=SENT + timedelta(microseconds=5_000_001)))
            if offset == 0:
                manifest["drain"] = {"monitor_offsets": campaign.partition_watermarks(db), "kafka_replays": []}
    campaign.write_json(inputs / campaign.MANIFEST, manifest)
    return inputs, database


def test_readonly_monitor_snapshot_and_report_outputs(stored_campaign, tmp_path):
    inputs, database = stored_campaign
    data = report.run_report(inputs, database)
    engine = data["engines"]["spark"]
    assert engine["missing"] == ["tx-00000002"]  # Later offset is outside the recorded drainage boundary.
    assert engine["samples_us"] == {"tx-00000001": 5_000_001}
    assert data["paired"] is None
    directory = tmp_path / "report"
    report.write_run(directory, data)
    assert campaign.read_json(directory / "report.json") == data
    with (directory / "summary.csv").open(encoding="utf-8", newline="") as stream:
        row, = csv.DictReader(stream)
    assert (row["missing"], row["over_5s"], row["max_us"]) == ("1", "1", "5000001")
    with (directory / "latencies.csv").open(encoding="utf-8", newline="") as stream:
        assert list(csv.DictReader(stream)) == [{"engine": "spark", "transaction_id": "tx-00000001", "latency_us": "5000001"}]
    assert "Couverture" in (directory / "report.md").read_text(encoding="utf-8")
    with pytest.raises(FileExistsError):
        report.write_run(directory, data)


def test_rejects_mismatched_monitor_and_confirmation_checksum(stored_campaign, tmp_path):
    inputs, database = stored_campaign
    other = tmp_path / "wrong.sqlite"
    with closing(open_database(other)) as db:
        initialize(db, run_id="other-run", group_id="other-group", bootstrap_servers="kafka:9092",
                   spark_topic="alerts-spark-benchmark", flink_topic="alerts-flink-benchmark", starting_offsets="latest")
    with pytest.raises(ValueError, match="SQLite monitor run"):
        report.run_report(inputs, other)
    journal = inputs / campaign.DELIVERIES
    journal.write_bytes(journal.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="journal SHA-256"):
        report.run_report(inputs, database)


def test_unsealed_attempt_requires_explicit_report_recovery(stored_campaign):
    inputs, database = stored_campaign
    manifest = campaign.read_json(inputs / campaign.MANIFEST)
    manifest.update(status="running", confirmed_sha256=None, drain=None, end_reason=None)
    campaign.write_json(inputs / campaign.MANIFEST, manifest)
    (inputs / campaign.ATTEMPT).write_text("report-001\n", encoding="utf-8")
    with pytest.raises(ValueError, match="unsealed"):
        report.run_report(inputs, database)
    data = report.run_report(inputs, database, allow_interrupted_journal=True)
    assert data["manifest"]["status"] == "interrupted"
    assert data["engines"]["spark"]["threshold_status"] == "invalid_campaign"
    assert campaign.read_json(inputs / campaign.MANIFEST)["status"] == "running"


def sample_report(run_id, repetition, values, *, mode="spark", digest="same-dataset", status="complete"):
    engines = list(campaign.ENGINES[mode])
    manifest = {
        "run_id": run_id, "repetition": repetition, "mode": mode, "engines": engines,
        "inputs": {"dataset_sha256": digest}, "workload": {"requested_tps": 20}, "versions": {"spark": "4.1.2"},
        "revision": "a" * 40, "spark": {}, "flink": {}, "kafka": {"monitor_group": run_id, "replication": 1},
        "allocated_resources": {}, "observability": False, "drain_seconds": 30,
        "observations": {"hardware": None}, "status": status, "end_reason": "fixture-state",
        "publication": {"measure": {"confirmed_tps": 20.0}},
    }
    return {"report_version": 1, "manifest": manifest, "engines": {
        engine: {"samples_us": {str(i): value for i, value in enumerate(values)},
                 "latency": report.latency_statistics(values), "coverage_percent": 100, "latency_coverage_percent": 100,
                 "threshold_status": "all_valid_samples_at_most_5s"} for engine in engines
    }}


def test_aggregates_name_pooled_p95_separately_and_keep_every_repetition(tmp_path):
    inputs = [sample_report("spark-1", 1, [1_000] * 20), sample_report("spark-2", 2, [10_000]),
              sample_report("spark-3", 3, [30_000], status="missing_alerts"), sample_report("spark-4", 4, [1_000] * 20),
              sample_report("flink-1", 1, [1_000], mode="flink"),
              sample_report("mixed-1", 1, [2_000], mode="simultaneous"),
              sample_report("different-data", 1, [5_000], digest="second-dataset")]
    result = report.compare_reports(inputs)
    assert len(result["configurations"]) == 3
    group, = [row for row in result["configurations"] if len(row["repetitions"]) == 5]
    spark = group["aggregates"]["spark"]
    assert spark["mean_of_run_p95_us"] == 4_000
    assert spark["pooled_raw_latency"]["p95_us"] == 1_000
    assert spark["minimum_repetitions_met"]
    assert spark["excluded_runs"] == [{"run_id": "spark-3", "status": "missing_alerts", "reason": "fixture-state"}]
    assert group["sequential_spark_minus_flink_mean_run_p95_us"] == 3_000
    output = tmp_path / "comparison"
    report.write_comparison(output, result)
    assert campaign.read_json(output / "comparison.json") == result
    assert "missing_alerts" in (output / "repetitions.csv").read_text(encoding="utf-8")
    assert "P95 regroupé" in (output / "comparison.md").read_text(encoding="utf-8")


@pytest.mark.parametrize(("other_id", "expectation"), [("duplicate", "duplicate campaign"), ("different", "duplicate repetition")])
def test_aggregation_rejects_reused_identity(other_id, expectation):
    first = sample_report("duplicate", 1, [1])
    second = sample_report(other_id, 1, [2])
    with pytest.raises(ValueError, match=expectation):
        report.compare_reports([first, second])
