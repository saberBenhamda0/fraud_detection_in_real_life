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
    assert paired["expected"] == 3 and paired["unpaired"] == 2
    assert paired["paired_coverage_percent"] == pytest.approx(100 / 3)
    assert not paired["comparison_eligible"]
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
    result = report.assess_engine("spark", {"status": status, "engines": ["spark"]}, truth,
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


@pytest.mark.parametrize(("case", "expected_reasons", "threshold", "exceedances"), [
    ("within", [], "all_valid_samples_at_most_5s", 0),
    ("over", [], "exceedances", 1),
    ("partial", ["missing_valid_latency"], "insufficient_coverage_or_quality", 0),
    ("partial_over", ["missing_valid_latency"], "insufficient_coverage_or_quality", 1),
    ("no_expected", ["no_expected_alerts", "no_valid_measurements"], "no_data", 0),
    ("no_latencies", ["missing_valid_latency", "no_valid_measurements"], "no_data", 0),
    ("unexpected", ["unexpected_alerts"], "insufficient_coverage_or_quality", 0),
    ("unconfirmed", ["unconfirmed_input_alerts"], "insufficient_coverage_or_quality", 0),
    ("wrong_sent_at", ["missing_valid_latency", "sent_at_mismatch"], "insufficient_coverage_or_quality", 0),
    ("unselected", ["engine_not_selected"], "insufficient_coverage_or_quality", 0),
])
def test_experimental_eligibility_is_separate_from_detection_and_threshold(case, expected_reasons, threshold, exceedances):
    truth = {"a": {"expected": True, "phase": "measure"}}
    confirmed = {"a": {"phase": "measure", "sent_at": STAMP}}
    rows = [message(0, "spark", "a", latency=5_000_001 if case in {"over", "partial_over"} else 5_000_000)]
    if case in {"partial", "partial_over", "wrong_sent_at"}:
        truth["b"] = {"expected": True, "phase": "measure"}
        confirmed["b"] = {"phase": "measure", "sent_at": STAMP}
        wrong_stamp = case == "wrong_sent_at"
        rows.append(message(1, "spark", "b", latency=1 if wrong_stamp else None,
                            sent_at="2025-01-01T00:00:00.123455Z" if wrong_stamp else None,
                            invalid=0 if wrong_stamp else 1))
    elif case == "no_expected":
        truth, confirmed, rows = {}, {}, []
    elif case == "no_latencies":
        rows = [message(0, "spark", "a", sent_at=None, invalid=1)]
    elif case == "unexpected":
        rows.append(message(1, "spark", "unknown", latency=1))
    elif case == "unconfirmed":
        truth["not-acknowledged"] = {"expected": True, "phase": "measure"}
        rows.append(message(1, "spark", "not-acknowledged", latency=1))

    manifest = {"status": "complete", "engines": ["flink" if case == "unselected" else "spark"]}
    result = report.assess_engine("spark", manifest, truth, confirmed, rows)
    assert result["technical_status"] == "complete"
    assert result["exclusion_reasons"] == expected_reasons
    assert result["experimental_eligible"] is (not expected_reasons)
    assert result["threshold_conclusive"] is (not expected_reasons)
    assert result["threshold_status"] == threshold
    assert result["latency"]["over_5s"] == exceedances
    if case in {"partial", "partial_over", "wrong_sent_at"}:
        assert result["coverage_percent"] == 100
        assert result["latency_coverage_percent"] == 50
        assert result["expected_with_valid_latency"] == 1


def test_first_persisted_wrong_sent_at_remains_ineligible_after_correct_copy(stored_campaign, tmp_path):
    inputs, _ = stored_campaign
    manifest = campaign.read_json(inputs / campaign.MANIFEST)
    manifest.update(status="complete", end_reason="expected_alerts_observed_after_drain")
    database = tmp_path / "first-measurement.sqlite"
    kafka = manifest["kafka"]
    with closing(open_database(database)) as db:
        initialize(db, run_id=manifest["run_id"], group_id=kafka["monitor_group"], bootstrap_servers=kafka["broker"],
                   spark_topic=kafka["spark_topic"], flink_topic=kafka["flink_topic"], starting_offsets=kafka["monitor_offsets"])
        topic = kafka["spark_topic"]
        assign_offsets(db, [PartitionBounds(topic, 0, 0, 3, None)], "earliest")
        for offset, txid, stamp in (
            (0, "tx-00000001", "2025-01-01T00:00:00.123455Z"), (1, "tx-00000001", STAMP), (2, "tx-00000002", STAMP),
        ):
            payload = {"transaction_id": txid, "run_id": manifest["run_id"], "engine": "spark",
                       "rule": "risky_merchant", "fraud_score": 0.7, "phase": "measure", "sent_at": stamp}
            observation = observe(json.dumps(payload).encode(), txid.encode(), run_id=manifest["run_id"],
                                  engine="spark", received_at=SENT + timedelta(microseconds=10))
            assert observation.latency_us is not None
            persist(db, topic, 0, offset, observation)
        manifest["drain"] = {"monitor_offsets": campaign.partition_watermarks(db), "kafka_replays": []}

    campaign.write_json(inputs / campaign.MANIFEST, manifest)
    data = report.run_report(inputs, database)
    spark = data["engines"]["spark"]
    assert spark["coverage_percent"] == 100 and spark["latency_coverage_percent"] == 50
    assert spark["samples_us"] == {"tx-00000002": 10}
    assert spark["sent_at_mismatch_alerts"] == ["tx-00000001"]
    assert spark["exclusion_reasons"] == ["missing_valid_latency", "sent_at_mismatch"]
    assert spark["duplicates"] == 1 and not spark["comparison_eligible"]
    assert [anomaly["reason"] for anomaly in data["anomalies"]] == ["metadata_conflict"]


def sample_report(run_id, repetition, values, *, mode="spark", digest="same-dataset", status="complete", partial_engines=()):
    engines = list(campaign.ENGINES[mode])
    manifest = {
        "run_id": run_id, "repetition": repetition, "mode": mode, "engines": engines,
        "inputs": {"dataset_sha256": digest}, "workload": {"requested_tps": 20}, "versions": {"spark": "4.1.2"},
        "revision": "a" * 40, "spark": {}, "flink": {}, "kafka": {"monitor_group": run_id, "replication": 1},
        "allocated_resources": {}, "observability": False, "drain_seconds": 30,
        "observations": {"hardware": None}, "status": status, "end_reason": "fixture-state",
        "publication": {"measure": {"confirmed_tps": 20.0}},
    }
    reports = {}
    for engine in engines:
        samples = {str(i): value for i, value in enumerate(values)}
        without_latency = [str(len(values) - 1)] if engine in partial_engines else []
        for missing in without_latency:
            del samples[missing]
        reports[engine] = {
            "expected": len(values), "received_expected": len(values), "expected_without_valid_latency": without_latency,
            "unexpected": [], "alerts_for_unconfirmed_transactions": [], "samples_us": samples,
            "latency": report.latency_statistics(list(samples.values())), "coverage_percent": 100,
            "latency_coverage_percent": report.percentage(len(samples), len(values)),
            "threshold_status": "all_valid_samples_at_most_5s",
        }
    return {"report_version": 1, "manifest": manifest, "engines": reports}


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
    assert spark["excluded_runs"] == [{
        "run_id": "spark-3", "status": "missing_alerts", "reason": "fixture-state",
        "exclusion_reasons": ["technical_status_not_complete"],
    }]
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



def test_partial_complete_run_is_excluded_but_eligible_slow_runs_stay():
    runs = [
        sample_report("ok", 1, [1, 5_000_000]),
        sample_report("slow", 2, [5_000_001, 10_000_000]),
        sample_report("partial", 3, [50_000_000, 1], partial_engines=("spark",)),
    ]
    group, = report.compare_reports(runs)["configurations"]
    stats = group["aggregates"]["spark"]
    assert (stats["total_runs"], stats["complete_runs"], stats["eligible_runs"], stats["excluded_run_count"]) == (3, 3, 2, 1)
    assert stats["included_run_ids"] == ["ok", "slow"]
    assert not stats["minimum_repetitions_met"] and not group["nominal_protocol_met"]
    assert stats["mean_of_run_p50_us"] == 2_500_001
    assert stats["mean_of_run_p95_us"] == 7_500_000
    assert stats["pooled_raw_latency"]["max_us"] == 10_000_000
    assert stats["pooled_raw_latency"]["over_5s"] == 2
    assert stats["pooled_raw_latency"]["over_5s_percent"] == 50
    assert stats["excluded_runs"][0]["exclusion_reasons"] == ["missing_valid_latency"]
    partial = next(row for row in group["repetitions"] if row["run_id"] == "partial")
    assert partial["latency"]["max_us"] == 50_000_000
    assert partial["latency"]["over_5s"] == 1
    assert not partial["threshold_conclusive"]


def test_simultaneous_repetitions_use_the_same_selected_runs_for_both_engines(tmp_path):
    runs = [
        sample_report("sim-1", 1, [1, 2], mode="simultaneous"),
        sample_report("sim-2", 2, [3, 5_000_001], mode="simultaneous"),
        sample_report("sim-3", 3, [99, 100], mode="simultaneous", partial_engines=("flink",)),
    ]
    comparison = report.compare_reports(runs)
    group, = comparison["configurations"]
    spark, flink = (group["aggregates"][name] for name in ("spark", "flink"))
    assert spark["included_run_ids"] == flink["included_run_ids"] == ["sim-1", "sim-2"]
    assert spark["individually_eligible_runs"] == 3 and flink["individually_eligible_runs"] == 2
    assert spark["eligible_runs"] == flink["eligible_runs"] == 2
    assert spark["pooled_raw_latency"] == flink["pooled_raw_latency"]
    assert spark["pooled_raw_latency"]["over_5s"] == 1 and not group["nominal_protocol_met"]
    partial = {row["engine"]: row for row in group["repetitions"] if row["run_id"] == "sim-3"}
    assert partial["spark"]["experimental_eligible"] and not partial["spark"]["comparison_eligible"]
    assert not partial["flink"]["experimental_eligible"] and not partial["flink"]["comparison_eligible"]
    assert "other_engine_ineligible:flink" in partial["spark"]["comparison_exclusion_reasons"]
    assert partial["flink"]["latency"]["p95_us"] == 99

    output = tmp_path / "comparison"
    report.write_comparison(output, comparison)
    assert campaign.read_json(output / "comparison.json") == comparison
    with (output / "repetitions.csv").open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    line = next(row for row in rows if row["run_id"] == "sim-3" and row["engine"] == "flink")
    assert line["technical_status"] == "complete"
    assert (line["expected"], line["received_expected"], line["count"]) == ("2", "2", "1")
    assert line["experimental_eligible"] == line["comparison_eligible"] == "False"
    assert json.loads(line["exclusion_reasons"]) == ["missing_valid_latency"]
    assert line["threshold_status"] == "insufficient_coverage_or_quality"
    assert (line["p50_us"], line["p95_us"], line["mean_us"], line["max_us"], line["over_5s"]) == ("99", "99", "99.0", "99", "0")
    with (output / "aggregates.csv").open(newline="", encoding="utf-8") as stream:
        totals = list(csv.DictReader(stream))
    assert all(row["eligible_runs"] == "2" and row["excluded_run_count"] == "1" for row in totals)
    markdown = (output / "comparison.md").read_text(encoding="utf-8")
    assert "Protocole nominal non satisfait" in markdown
    assert "other_engine_ineligible:flink" in markdown and "missing_valid_latency" in markdown
    assert "Détection %" in markdown and "Latence %" in markdown and "Statut du seuil" in markdown
    full, = report.compare_reports([
        *runs[:2], sample_report("sim-3", 3, [99, 100], mode="simultaneous"),
    ])["configurations"]
    assert full["nominal_protocol_met"]
    assert all(data["included_run_ids"] == ["sim-1", "sim-2", "sim-3"] for data in full["aggregates"].values())


def test_paired_partial_and_individual_exports_keep_coverage_and_conclusion(tmp_path):
    manifest = sample_report("with-pairs", 1, [1, 2], mode="simultaneous")["manifest"]
    manifest["inputs"]["watchlist_sha256"] = "frozen-list"
    truth = {txid: {"expected": True, "phase": "measure"} for txid in ("a", "b")}
    confirmed = {txid: {"stage": "measure", "phase": "measure", "sent_at": STAMP} for txid in truth}
    messages = [
        message(0, "spark", "a", latency=1), message(1, "spark", "b", latency=5_000_001),
        message(0, "flink", "a", latency=2), message(1, "flink", "b", sent_at=None, invalid=1),
    ]
    result = report.assemble(manifest, truth, confirmed, messages, [])
    paired = result["paired"]
    assert (paired["expected"], paired["count"], paired["unpaired"], paired["paired_coverage_percent"]) == (2, 1, 1, 50)
    assert not paired["comparison_eligible"] and paired["pairs"][0]["spark_minus_flink_us"] == -1

    output = tmp_path / "individual"
    report.write_run(output, result)
    data = campaign.read_json(output / "report.json")
    assert data["engines"]["spark"]["threshold_status"] == "exceedances"
    assert data["engines"]["spark"]["experimental_eligible"] and not data["engines"]["spark"]["comparison_eligible"]
    with (output / "summary.csv").open(newline="", encoding="utf-8") as stream:
        rows = {row["engine"]: row for row in csv.DictReader(stream)}
    assert rows["spark"]["over_5s"] == "1"
    assert rows["flink"]["latency_coverage_percent"] == "50.0"
    assert rows["flink"]["comparison_eligible"] == "False"
    assert rows["flink"]["paired_count"] == "1" and rows["flink"]["paired_comparison_eligible"] == "False"
    markdown = (output / "report.md").read_text(encoding="utf-8")
    assert "Descriptive, non concluante" in markdown
    assert "100.000000" in markdown and "50.000000" in markdown
    assert "missing_valid_latency" in markdown


def test_sequential_comparison_labels_insufficient_eligible_repetitions(tmp_path):
    runs = [sample_report(f"spark-{i}", i, [1]) for i in range(1, 4)]
    runs.extend((
        sample_report("flink-1", 1, [5_000_001], mode="flink"),
        sample_report("flink-2", 2, [9, 10], mode="flink", partial_engines=("flink",)),
    ))
    comparison = report.compare_reports(runs)
    group, = comparison["configurations"]
    assert group["configuration"]["protocol"] == "sequential" and not group["nominal_protocol_met"]
    assert group["aggregates"]["spark"]["eligible_runs"] == 3
    assert group["aggregates"]["flink"]["eligible_runs"] == 1
    assert group["aggregates"]["flink"]["pooled_raw_latency"]["max_us"] == 5_000_001
    output = tmp_path / "sequential"
    report.write_comparison(output, comparison)
    page = (output / "comparison.md").read_text(encoding="utf-8")
    assert "Protocole nominal non satisfait" in page
    assert "Écart séquentiel provisoire" in page
