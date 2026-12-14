"""Deterministic campaign preparation and Kafka replay tests with simulated time."""

from datetime import UTC, datetime, timedelta
from decimal import InvalidOperation
import io
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from benchmark import campaign, replay


pytestmark = pytest.mark.usefixtures("card_secret")


@pytest.fixture
def frozen_source(tmp_path):
    path = tmp_path / "watchlist.json"
    path.write_bytes(b'[{"merchant_id":"m-risk-01","reason":"test"}]\n')
    return path


@pytest.fixture
def workload():
    return campaign.parameters(42, 2, 1, 2, "0.5")


def test_reproducible_ids_rows_and_independent_ground_truth(workload):
    risky = {"m-risk-01"}
    rows = list(campaign.generate_dataset(workload, risky))
    assert rows == list(campaign.generate_dataset(dict(workload), risky))
    assert rows != list(campaign.generate_dataset({**workload, "seed": 43}, risky))
    assert [row["transaction_id"] for row in rows] == [f"tx-{index:08d}" for index in range(1, 7)]
    assert len({row["transaction_id"] for row in rows}) == 6
    assert [row["phase"] for row in rows] == ["warmup", "warmup", "measure", "measure", "measure", "measure"]
    assert all("run_id" not in row and "sent_at" not in row for row in rows)
    truth = list(campaign.ground_truth(rows, risky))
    assert [row["expected"] for row in truth] == [row["merchant_id"] in risky for row in rows]
    changed_labels = [{**row, "fraude_injectee": not row["fraude_injectee"]} for row in rows]
    assert list(campaign.ground_truth(changed_labels, risky)) == truth
    assert campaign.plan_counts(rows, truth) == {
        "warmup": {"transactions": 2, "expected_alerts_per_engine": 1},
        "measure": {"transactions": 4, "expected_alerts_per_engine": 2},
    }
    for row in truth:
        assert (row["rule"], row["score"]) == (("risky_merchant", 0.7) if row["expected"] else (None, None))
    with pytest.raises(ValueError, match="duplicate"):
        list(campaign.ground_truth([rows[0], rows[0]], risky))


@pytest.mark.parametrize("args", [
    (-1, 20, 60, 300, "0.1"), (0, 0, 60, 300, "0.1"), (0, 101, 60, 300, "0.1"),
    (0, 20, -1, 300, "0.1"), (0, 20, 0, 0, "0.1"), (0, 100, 600, 300, "0.1"),
    (0, 20, 0, 300, "0"), (0, 20, 0, 300, "NaN"), (0, 20, 0, 300, "invalid"),
])
def test_campaign_rejects_invalid_workload_parameters(args):
    with pytest.raises((ValueError, InvalidOperation)):
        campaign.parameters(*args)


def test_prepare_freezes_inputs_reuses_bytes_and_refuses_overwrite(tmp_path, frozen_source, workload):
    first = campaign.prepare(tmp_path, "spark-001", "spark", 1, workload=workload, watchlist=frozen_source)
    saved = {name: (first / name).read_bytes() for name in (campaign.DATASET, campaign.WATCHLIST, campaign.TRUTH)}
    manifest, _, _, _ = campaign.load_campaign(first)
    assert manifest["status"] == "prepared" and manifest["observations"]["observed_resources"] is None
    assert manifest["inputs"]["watchlist_sha256"] == campaign.digest(frozen_source)
    assert manifest["inputs"]["dataset_sha256"] == campaign.digest(first / campaign.DATASET)
    assert manifest["inputs"]["truth_sha256"] == campaign.digest(first / campaign.TRUTH)
    assert manifest["compose_project"] == "paytanja-benchmark-spark-001"
    assert "GF_SECURITY_ADMIN_PASSWORD" not in json.dumps(manifest) and "BENCHMARK_GRAFANA_ADMIN_PASSWORD" not in json.dumps(manifest)
    env = (first.parent / "compose.env").read_text(encoding="utf-8")
    assert "BENCHMARK_REPLAY_UID=" in env and "risky_merchants.json" in env

    second = campaign.prepare(tmp_path, "flink-001", "flink", 1, reuse=first)
    assert all((second / name).read_bytes() == content for name, content in saved.items())
    next_manifest, _, _, _ = campaign.load_campaign(second)
    assert next_manifest["inputs"] == manifest["inputs"]
    assert next_manifest["compose_project"] != manifest["compose_project"]
    assert next_manifest["engines"] == ["flink"]
    with pytest.raises(FileExistsError, match="already exists"):
        campaign.prepare(tmp_path, "spark-001", "spark", 2, reuse=first)
    assert all((first / name).read_bytes() == content for name, content in saved.items())


@pytest.mark.parametrize("filename", [campaign.DATASET, campaign.WATCHLIST, campaign.TRUTH])
def test_verify_refuses_modified_frozen_artifacts(tmp_path, frozen_source, workload, filename):
    output = campaign.prepare(tmp_path, "case-001", "spark", 1, workload=workload, watchlist=frozen_source)
    modified = output / filename
    modified.chmod(0o644)
    modified.write_bytes(modified.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        campaign.load_campaign(output)


class Clock:
    def __init__(self):
        self.seconds = 0
        self.stamps = 0

    def now(self):
        return self.seconds

    def utc_now(self):
        self.stamps += 1
        return datetime(2025, 1, 1, tzinfo=UTC) + timedelta(microseconds=self.stamps)

    def wait(self, delay):
        self.seconds += delay
        return False

    @staticmethod
    def is_set():
        return False


class FakeProducer:
    def __init__(self, clock, *, buffer_failures=0, delivery_error=None):
        self.clock = clock
        self.buffer_failures = buffer_failures
        self.delivery_error = delivery_error
        self.attempts = []
        self.queued = []
        self.delivered = 0
        self.flush_calls = []

    def produce(self, topic, *, key, value, on_delivery, partition=None):
        self.attempts.append((self.clock.now(), topic, key, value, partition))
        if self.buffer_failures:
            self.buffer_failures -= 1
            raise BufferError
        self.queued.append((topic, partition, on_delivery))

    def poll(self, timeout):
        if timeout:
            self.clock.wait(0.8)
        if self.queued:
            topic, partition, callback = self.queued.pop(0)
            offset = self.delivered
            self.delivered += 1
            callback(self.delivery_error, SimpleNamespace(
                topic=lambda: topic, partition=lambda: partition if partition is not None else 2, offset=lambda: offset,
            ))

    def flush(self, timeout):
        self.flush_calls.append(timeout)
        while self.queued:
            self.poll(0)
        return 0


def test_publish_captures_utc_before_enqueue_and_retries_same_bytes_at_monotone_rate(workload):
    clock = Clock()
    producer = FakeProducer(clock, buffer_failures=1)
    rows = [row for row in campaign.generate_dataset(workload, {"m-risk-01"}) if row["phase"] == "measure"][:3]
    journal = io.BytesIO()
    stats = replay.Publication()
    replay.publish(producer, "transactions", "case-001", "measure", ((row, None) for row in rows), 2,
                   journal, stats, clock, clock=clock.now, utc_now=clock.utc_now, wait=clock.wait)
    attempts = producer.attempts
    assert [row[0] for row in attempts] == pytest.approx([0.5, 1.3, 1.8, 2.3])
    assert attempts[0][3] is attempts[1][3]
    assert clock.stamps == 3
    for attempt, original in zip(attempts[1:], rows, strict=True):
        _, _, key, value, partition = attempt
        card = replay.pseudonymize_card(original["card_id"])
        assert key == card.encode() != original["card_id"].encode() and partition is None
        payload = json.loads(value)
        assert {name: payload[name] for name in original} == {**original, "card_id": card}
        assert payload["run_id"] == "case-001" and payload["phase"] == "measure"
    assert json.loads(attempts[0][3])["sent_at"] == "2025-01-01T00:00:00.000001Z"
    confirmed = [json.loads(line) for line in journal.getvalue().splitlines()]
    assert [row["transaction_id"] for row in confirmed] == [row["transaction_id"] for row in rows]
    assert [row["offset"] for row in confirmed] == [0, 1, 2]
    assert stats.summary()["confirmed_tps"] == pytest.approx(3 / 2.3)
    assert stats.summary()["submitted_tps"] == pytest.approx(3 / 2.3)
    assert producer.flush_calls == [replay.FLUSH_SECONDS]


@pytest.mark.parametrize(("buffer_failures", "delivery_error", "rejected", "failed", "attempts"), [
    (10, None, 1, 0, replay.QUEUE_ATTEMPTS),
    (0, "delivery failed", 0, 1, 1),
])
def test_publish_reports_failure_and_flushes(workload, buffer_failures, delivery_error, rejected, failed, attempts):
    clock = Clock()
    producer = FakeProducer(clock, buffer_failures=buffer_failures, delivery_error=delivery_error)
    row = next(campaign.generate_dataset(workload, {"m-risk-01"}))
    stats = replay.Publication()
    with pytest.raises(RuntimeError, match="Kafka"):
        replay.publish(producer, "transactions", "case-001", "warmup", [(row, None)], 2, io.BytesIO(),
                       stats, clock, clock=clock.now, utc_now=clock.utc_now, wait=clock.wait)
    assert (stats.rejected, stats.failed, stats.confirmed) == (rejected, failed, 0)
    assert len(producer.attempts) == attempts and producer.flush_calls == [replay.FLUSH_SECONDS]


@pytest.mark.parametrize(("bad_cluster", "bad_leader"), [(False, False), (True, False), (False, True)])
def test_broker_preflight_checks_cluster_identity_and_all_partition_leaders(bad_cluster, bad_leader):
    topics = ("transactions", "alerts-spark-benchmark", "alerts-flink-benchmark")
    clusters = {
        "cluster_id": "expected",
        **dict(zip(("transactions_topic", "spark_topic", "flink_topic"), topics, strict=True)),
    }
    partitions = {index: SimpleNamespace(leader=1, error=None) for index in range(6)}
    monitor_topic = dict(partitions)
    if bad_leader:
        monitor_topic[5] = SimpleNamespace(leader=9, error=None)
    producer = Mock()
    producer.list_topics.return_value = SimpleNamespace(
        cluster_id="different" if bad_cluster else "expected", brokers={1: object()},
        topics={name: SimpleNamespace(partitions=monitor_topic if name == topics[2] else partitions, error=None)
                for name in topics},
    )
    if bad_cluster:
        with pytest.raises(ValueError, match="cluster ID"):
            replay.check_broker(producer, clusters)
    elif bad_leader:
        with pytest.raises(RuntimeError, match="available partitions"):
            replay.check_broker(producer, clusters)
    else:
        replay.check_broker(producer, clusters)
    producer.list_topics.assert_called_once_with(timeout=10)


@pytest.mark.parametrize(("missing", "expected_status"), [(False, "complete"), (True, "missing_alerts")])
def test_one_shot_replay_separates_probes_warmup_measure_and_drain(
        tmp_path, monkeypatch, frozen_source, workload, missing, expected_status):
    output = campaign.prepare(tmp_path, "case-001", "simultaneous", 1, workload=workload, watchlist=frozen_source)
    clock = Clock()
    producer = FakeProducer(clock)
    create = Mock(return_value=producer)
    real_publish = replay.publish

    def simulated(*args):
        return real_publish(*args, clock=clock.now, utc_now=clock.utc_now, wait=clock.wait)

    def capture_drain(_db, _manifest, expected):
        assert len(expected) == 2
        return {"missing_expected": {"spark": sorted(expected) if missing else [], "flink": []}, "monitor_offsets": [], "unexpected_engines": []}

    monkeypatch.setattr(replay, "Producer", create)
    monkeypatch.setattr(replay, "check_broker", Mock())
    monkeypatch.setattr(replay, "monitor_ready", Mock(return_value=True))
    ready = Mock()
    monkeypatch.setattr(replay, "wait_for_probes", ready)
    monkeypatch.setattr(replay, "publish", simulated)
    monkeypatch.setattr(replay, "drain_snapshot", capture_drain)
    with pytest.raises(ValueError, match="confirm-ready"):
        replay.replay(output, tmp_path / "fake.sqlite", "broker:9092", clock, confirmed_ready=False)
    create.assert_not_called()

    result = replay.replay(output, tmp_path / "fake.sqlite", "broker:9092", clock, confirmed_ready=True)
    assert result["status"] == expected_status
    assert result["confirmed_sha256"] == campaign.digest(output / campaign.DELIVERIES)
    journal = campaign.read_rows(output / campaign.DELIVERIES)
    assert [row["stage"] for row in journal] == ["probe"] * 6 + ["warmup"] * 2 + ["measure"] * 4
    assert [row["partition"] for row in journal[:6]] == list(range(6))
    assert all(row["phase"] == "warmup" for row in journal[:8])
    assert all(attempt[-1] is None for attempt in producer.attempts[6:])
    assert {key: create.call_args.args[0][key] for key in ("acks", "enable.idempotence")} == {
        "acks": "all", "enable.idempotence": True,
    }
    ready.assert_called_once()
    with pytest.raises(RuntimeError, match="attempt already exists"):
        replay.replay(output, tmp_path / "fake.sqlite", "broker:9092", clock, confirmed_ready=True)
    create.assert_called_once()
