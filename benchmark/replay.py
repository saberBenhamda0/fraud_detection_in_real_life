"""Replay one frozen campaign, recording confirmed Kafka deliveries and drain status."""

from argparse import ArgumentParser
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
import logging
import os
import signal
import sqlite3
from threading import Event
from time import monotonic

from confluent_kafka import KafkaException, Producer

from producer.privacy import pseudonymize_card
from benchmark.campaign import (
    ATTEMPT, DELIVERIES, MANIFEST, PARTITIONS, canonical, digest, load_campaign, monitor_database,
    partition_watermarks, read_rows, utc_text, write_json,
)
from benchmark.monitor_store import RULE

logger = logging.getLogger(__name__)
QUEUE_ATTEMPTS = 5
QUEUE_POLL_SECONDS = 0.1
FLUSH_SECONDS = 15


@dataclass
class Publication:
    submitted: int = 0
    confirmed: int = 0
    failed: int = 0
    rejected: int = 0
    pending: int = 0
    duration_seconds: float | None = None
    submission_seconds: float | None = None
    confirmation_seconds: float | None = None
    errors: list[str] = field(default_factory=list)

    def summary(self):
        return {
            "submitted": self.submitted, "confirmed": self.confirmed,
            "failed": self.failed + self.rejected, "delivery_failed": self.failed,
            "rejected_before_enqueue": self.rejected, "pending": self.pending,
            "duration_seconds": self.duration_seconds, "submission_seconds": self.submission_seconds,
            "confirmation_seconds": self.confirmation_seconds,
            "submitted_tps": self.submitted / self.submission_seconds if self.submission_seconds else None,
            "confirmed_tps": self.confirmed / self.confirmation_seconds if self.confirmation_seconds else None,
            "errors": self.errors,
        }


def enqueue(producer, topic, row, run_id, callback, *, partition, clock, utc_now, stop):
    """Stamp and serialize once before the first attempt, including when the queue is full."""
    card = pseudonymize_card(row["card_id"])
    key = card.encode()
    fields = {"key": key}
    if partition is not None:
        fields["partition"] = partition
    sent_at = utc_text(utc_now())
    value = canonical({**row, "card_id": card, "run_id": run_id, "sent_at": sent_at})
    for attempt in range(QUEUE_ATTEMPTS):
        if stop.is_set():
            raise InterruptedError("stop requested before enqueue")
        started = clock()
        try:
            producer.produce(topic, value=value, on_delivery=callback(sent_at), **fields)
            return started
        except BufferError:
            if attempt + 1 < QUEUE_ATTEMPTS:
                producer.poll(QUEUE_POLL_SECONDS)
    raise RuntimeError("Kafka send queue stayed full after bounded retries")


def publish(producer, topic, run_id, stage, records, rate, journal, status, stop, *,
            clock=monotonic, utc_now=lambda: datetime.now(UTC), wait=None):
    """Publish (transaction, optional partition) rows without making up lost cadence."""
    wait = stop.wait if wait is None else wait
    interval = 1 / rate
    started = clock()
    scheduled = started + interval

    def delivered(row, sent_at, error, message):
        if error is not None:
            status.failed += 1
            if len(status.errors) < 10:
                status.errors.append(f"{row['transaction_id']}: {error}")
            return
        journal.write(canonical({
            "run_id": run_id, "stage": stage, "phase": row["phase"], "transaction_id": row["transaction_id"],
            "sent_at": sent_at, "topic": message.topic(), "partition": message.partition(), "offset": message.offset(),
        }) + b"\n")
        journal.flush()
        status.confirmed += 1
        status.confirmation_seconds = clock() - started

    try:
        for row, partition in records:
            if wait(max(0, scheduled - clock())) or stop.is_set():
                raise InterruptedError("stop requested during publication")

            def callback(sent_at, row=row):
                return lambda error, message: delivered(row, sent_at, error, message)

            try:
                last_start = enqueue(producer, topic, row, run_id, callback, partition=partition,
                                     clock=clock, utc_now=utc_now, stop=stop)
            except (RuntimeError, KafkaException):
                status.rejected += 1
                raise
            status.submitted += 1
            status.submission_seconds = clock() - started
            scheduled = last_start + interval
            producer.poll(0)
            if status.failed:
                raise RuntimeError("Kafka reported a failed delivery")
    finally:
        try:
            producer.flush(FLUSH_SECONDS)
        finally:
            status.pending = status.submitted - status.confirmed - status.failed
            status.duration_seconds = clock() - started
    if status.pending or status.failed:
        raise RuntimeError(f"Kafka delivery incomplete: {status.pending} pending, {status.failed} failed")


def check_broker(producer, kafka):
    metadata = producer.list_topics(timeout=10)
    if metadata.cluster_id != kafka['cluster_id']:
        raise ValueError('Kafka cluster ID does not match the campaign manifest')
    for name in ("transactions_topic", "spark_topic", "flink_topic"):
        topic = kafka[name]
        detail = metadata.topics.get(topic)
        if (detail is None or detail.error is not None or set(detail.partitions) != set(range(PARTITIONS))
                or any(part.error is not None or part.leader not in metadata.brokers for part in detail.partitions.values())):
            raise RuntimeError(f"Kafka topic {topic} must have {PARTITIONS} available partitions")


def probe_records(run_id, template, merchant):
    for partition in range(PARTITIONS):
        yield {
            **template, "transaction_id": f"readiness-{run_id}-{partition}",
            "card_id": f"readiness-card-{partition}", "merchant_id": merchant, "phase": "warmup",
        }, partition


def monitor_ready(database, manifest):
    with monitor_database(database, manifest) as db:
        assigned = {(row["topic"], row["partition"]) for row in partition_watermarks(db)}
    return assigned == {
        (manifest["kafka"][f"{engine}_topic"], partition)
        for engine in ("spark", "flink") for partition in range(PARTITIONS)
    }


def wait_for_probes(database, manifest, journal_path, stop):
    # The journal is already flushed by each callback. Read back the acknowledged sent_at.
    expected = {row["transaction_id"]: row["sent_at"] for row in read_rows(journal_path) if row["stage"] == "probe"}
    if len(expected) != PARTITIONS:
        raise RuntimeError("Kafka did not confirm all readiness probes")
    wanted = {(engine, txid) for engine in manifest["engines"] for txid in expected}
    deadline = monotonic() + manifest["readiness_seconds"]
    received = set()
    while monotonic() < deadline:
        if stop.is_set():
            raise InterruptedError("stop requested while waiting for readiness probes")
        with monitor_database(database, manifest) as db:
            rows = db.execute(
                """SELECT engine, transaction_id, sent_at FROM kafka_messages
                   WHERE scope = 'current' AND phase = 'warmup' AND latency_us IS NOT NULL
                     AND transaction_id IN (?, ?, ?, ?, ?, ?)""",
                tuple(expected),
            )
            received = {(row["engine"], row["transaction_id"]) for row in rows
                        if row["sent_at"] == expected[row["transaction_id"]]}
        if wanted <= received:
            return
        stop.wait(min(0.5, max(0, deadline - monotonic())))
    raise RuntimeError(f"readiness timed out, missing valid persisted probes: {sorted(wanted - received)}")


def drain_snapshot(database, manifest, expected):
    with monitor_database(database, manifest) as db:
        cutoff = partition_watermarks(db)
        received = {
            (row["engine"], row["transaction_id"])
            for row in db.execute(
                "SELECT engine, transaction_id FROM logical_alerts WHERE rule = ?", (RULE,)
            )
        }
        replays = [
            {"topic": row["topic"], "partition": row["partition_id"], "offset": row["offset_id"],
             "count": row["replay_count"]}
            for row in db.execute(
                """SELECT topic, partition_id, offset_id, replay_count FROM kafka_messages
                   WHERE replay_count > 0 ORDER BY topic, partition_id, offset_id"""
            )
        ]
    missing = {engine: sorted(expected - {txid for found, txid in received if found == engine})
               for engine in manifest["engines"]}
    unexpected_engines = sorted({engine for engine, txid in received
                                 if txid in expected and engine not in manifest["engines"]})
    return {"monitor_offsets": cutoff, "kafka_replays": replays, "missing_expected": missing,
            "unexpected_engines": unexpected_engines,
            "snapshotted_at": utc_text()}


def replay(campaign, database, bootstrap, stop, *, confirmed_ready):
    if not confirmed_ready:
        raise ValueError("use --confirm-ready after checking the L08 service and consumer readiness procedure")
    manifest, transactions, truth, risky_ids = load_campaign(campaign)
    if manifest["status"] != "prepared" or (campaign / ATTEMPT).exists() or (campaign / DELIVERIES).exists():
        raise RuntimeError("an attempt already exists; preserve its ledger and use a new run for a repeat")
    for key, expected in (("BENCHMARK_RUN_ID", manifest["run_id"]),
                          ("KAFKA_TRANSACTIONS_TOPIC", manifest["kafka"]["transactions_topic"])):
        if key in os.environ and os.environ[key] != expected:
            raise ValueError(f"{key} does not match the campaign manifest")
    producer = Producer({
        "bootstrap.servers": bootstrap, "client.id": f"paytanja-replay-{manifest['run_id']}",
        "acks": "all", "enable.idempotence": True, "allow.auto.create.topics": False,
        "message.timeout.ms": 10000, "socket.timeout.ms": 5000, "linger.ms": 50,
    })
    check_broker(producer, manifest["kafka"])
    if not monitor_ready(database, manifest):
        raise RuntimeError("monitor has not recorded its assignment of all twelve output partitions")
    if stop.is_set():
        raise InterruptedError("stop requested before replay")

    # The exclusive marker survives crashes. Kafka producer idempotence is scoped to this producer session.
    with (campaign / ATTEMPT).open("x", encoding="utf-8") as marker:
        marker.write(manifest["run_id"] + "\n")
        marker.flush()
        os.fsync(marker.fileno())
    manifest.update(status="running", started_at=utc_text())
    write_json(campaign / MANIFEST, manifest)
    statuses = {}
    journal_path = campaign / DELIVERIES
    rate = manifest["workload"]["requested_tps"]
    run_id = manifest["run_id"]
    topic = manifest["kafka"]["transactions_topic"]

    def remember(stage, records, journal):
        status = statuses[stage] = Publication()
        publish(producer, topic, run_id, stage, records, rate, journal, status, stop)
        os.fsync(journal.fileno())
        manifest['publication'][stage] = status.summary()
        write_json(campaign / MANIFEST, manifest)
        logger.info("%s: submitted=%d confirmed=%d confirmed_tps=%s", stage, status.submitted, status.confirmed,
                    status.summary()["confirmed_tps"])

    try:
        with journal_path.open("xb") as journal:
            try:
                remember("probe", probe_records(run_id, transactions[0], min(risky_ids)), journal)
                wait_for_probes(database, manifest, journal_path, stop)
                for phase in ("warmup", "measure"):
                    remember(phase, ((row, None) for row in transactions if row["phase"] == phase), journal)
            finally:
                journal.flush()
                os.fsync(journal.fileno())
        expected = {row["transaction_id"] for row in truth if row["expected"] and row["phase"] == "measure"}
        logger.info("Publication complete. Draining for at most %d seconds.", manifest["drain_seconds"])
        if stop.wait(manifest["drain_seconds"]):
            raise InterruptedError("stop requested during drainage")
        manifest["drain"] = drain_snapshot(database, manifest, expected)
        if manifest["drain"]["unexpected_engines"]:
            manifest.update(status="invalid", end_reason="unselected_engine_processed_measurement")
        elif any(manifest["drain"]["missing_expected"].values()):
            manifest.update(status="missing_alerts", end_reason="drain_deadline_reached_with_missing_alerts")
        else:
            manifest.update(status="complete", end_reason="expected_alerts_observed_after_drain")
    except (KeyboardInterrupt, InterruptedError) as error:
        manifest.update(status="interrupted", end_reason=str(error) or "keyboard_interrupt")
    except (OSError, RuntimeError, KafkaException, sqlite3.Error, ValueError) as error:
        manifest.update(status="invalid", end_reason="technical_error")
        manifest["errors"].append(str(error))
    finally:
        manifest.update(ended_at=utc_text(), publication={stage: status.summary() for stage, status in statuses.items()})
        if journal_path.exists():
            manifest["confirmed_sha256"] = digest(journal_path)
        write_json(campaign / MANIFEST, manifest)
    return manifest


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--confirm-ready", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()

    def request_stop(_signal, _frame):
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    try:
        manifest = replay(args.campaign, args.database, args.bootstrap_servers, stop, confirmed_ready=args.confirm_ready)
    except (OSError, RuntimeError, KafkaException, sqlite3.Error, KeyError, TypeError, ValueError) as error:
        parser.exit(1, f"Replay error: {error}\n")
    logger.info("Campaign status: %s (%s)", manifest["status"], manifest["end_reason"])
    return {"complete": 0, "missing_alerts": 2, "interrupted": 130, "invalid": 1}[manifest["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
