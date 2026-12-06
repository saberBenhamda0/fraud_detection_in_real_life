"""Measure Kafka alert latency for one PayTanja benchmark run.

Use one monitor per run and keep its SQLite file with the same group and topics.
For a new group and database, set initial offsets before publishing benchmark
traffic. Restarts verify Kafka's positions against the SQLite ledger. The alert
latency includes Kafka transport, engine processing and delivery to poll().
"""

from argparse import ArgumentParser, ArgumentTypeError, Namespace
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
import logging
import os
from pathlib import Path
import re
import signal
import sqlite3
from threading import Event

from confluent_kafka import Consumer, KafkaException, OFFSET_INVALID, TopicPartition

from benchmark.metrics import serve_metrics
from benchmark.monitor_store import (
    RULE, Observation, PartitionBounds, assign_offsets, export_csv, initialize, open_database, persist,
)

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = frozenset(("transaction_id", "run_id", "phase", "sent_at", "engine", "rule", "fraud_score"))
RUN_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
TOPIC_NAME = re.compile(r"[a-zA-Z0-9._-]{1,249}")
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:[.][0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)


def utc_now() -> datetime:
    return datetime.now(UTC)


def _format_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="microseconds").removesuffix("+00:00") + "Z"


def _microseconds(delta: timedelta) -> int:
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _reject_constant(_value: str):
    raise ValueError("invalid JSON number")


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate JSON key")
    return fields


def _parse_sent_at(value: object) -> datetime | None:
    if not isinstance(value, str) or TIMESTAMP.fullmatch(value) is None:
        return None
    try:
        return datetime.fromisoformat(value).astimezone(UTC)
    except (ValueError, OverflowError):
        return None


def observe(
    value: bytes | None, key: bytes | None, *, run_id: str, engine: str, received_at: datetime
) -> Observation:
    received_text = _format_utc(received_at)
    if value is None:
        return Observation("unattributed", engine, received_text, ("invalid_json",))
    try:
        payload = json.loads(
            value.decode("utf-8"), parse_constant=_reject_constant, object_pairs_hook=_unique_fields
        )
    except (ValueError, RecursionError):
        return Observation("unattributed", engine, received_text, ("invalid_json",))
    if not isinstance(payload, dict):
        return Observation("unattributed", engine, received_text, ("invalid_structure",))
    if "run_id" not in payload:
        return Observation("unattributed", engine, received_text, ("missing_required_field",))
    payload_run = payload["run_id"]
    if not isinstance(payload_run, str) or RUN_ID.fullmatch(payload_run) is None:
        return Observation("unattributed", engine, received_text, ("invalid_identifier",))
    if payload_run != run_id:
        return Observation("other", engine, received_text, ("other_run",))

    anomalies = []
    if REQUIRED_FIELDS - payload.keys():
        anomalies.append("missing_required_field")

    identity_errors = []
    if payload.keys() - REQUIRED_FIELDS:
        identity_errors.append("invalid_structure")
    transaction_id = payload.get("transaction_id")
    if not isinstance(transaction_id, str) or not transaction_id:
        identity_errors.append("invalid_identifier")
    else:
        try:
            encoded_id = transaction_id.encode("utf-8")
        except UnicodeEncodeError:
            identity_errors.append("invalid_identifier")
        else:
            if encoded_id != key:
                identity_errors.append("key_mismatch")
    if payload.get("engine") != engine:
        identity_errors.append("engine_mismatch")
    if payload.get("rule") != RULE:
        identity_errors.append("unknown_rule")
    score = payload.get("fraud_score")
    if type(score) not in (int, float) or score != 0.7:
        identity_errors.append("invalid_fraud_score")
    anomalies.extend(identity_errors)

    phase = payload.get("phase")
    if phase not in ("warmup", "measure"):
        anomalies.append("phase_missing" if phase is None else "phase_invalid")
        phase = None

    raw_sent_at = payload.get("sent_at")
    sent_at = _parse_sent_at(raw_sent_at)
    latency_us = None
    if sent_at is None:
        anomalies.append("timestamp_missing" if raw_sent_at is None else "timestamp_invalid")
    else:
        elapsed = _microseconds(received_at - sent_at)
        if elapsed < 0:
            anomalies.append("negative_latency")
        elif not anomalies:
            latency_us = elapsed

    return Observation(
        scope="current", engine=engine, received_at=received_text, anomalies=tuple(anomalies),
        transaction_id=None if identity_errors else transaction_id, phase=phase,
        sent_at=_format_utc(sent_at) if sent_at is not None else None, latency_us=latency_us,
    )


def consume(
    db: sqlite3.Connection, consumer: Consumer, args: Namespace, stop: Event,
    topics: dict[str, str], *, clock: Callable[[], datetime] = utc_now,
) -> None:
    def on_assign(client, partitions):
        # A single monitor must own both topics for this run and database.
        expected = set()
        for topic in topics:
            metadata = client.list_topics(topic=topic, timeout=args.kafka_timeout).topics.get(topic)
            if metadata is None or metadata.error is not None or not metadata.partitions:
                raise RuntimeError(f"Cannot read Kafka partition metadata for {topic}")
            expected.update((topic, partition) for partition in metadata.partitions)
        if expected != {(p.topic, p.partition) for p in partitions}:
            raise RuntimeError("The monitor must be the only consumer in its benchmark group")

        committed = {}
        for position in client.committed(partitions, timeout=args.kafka_timeout):
            if position.error is not None:
                raise KafkaException(position.error)
            if position.offset < 0 and position.offset != OFFSET_INVALID:
                raise RuntimeError("Unexpected Kafka committed offset")
            offset = None if position.offset == OFFSET_INVALID else position.offset
            committed[(position.topic, position.partition)] = offset
        if committed.keys() != expected:
            raise RuntimeError("Kafka did not return all committed positions")

        bounds = []
        for p in partitions:
            earliest, latest = client.get_watermark_offsets(p, timeout=args.kafka_timeout)
            bounds.append(PartitionBounds(p.topic, p.partition, earliest, latest, committed[(p.topic, p.partition)]))
        offsets = assign_offsets(db, bounds, args.starting_offsets)
        client.assign([
            TopicPartition(p.topic, p.partition, offset)
            for p, offset in zip(partitions, offsets, strict=True)
        ])
        logger.info("Assigned %d Kafka partitions to run %s", len(partitions), args.run_id)

    consumer.subscribe(list(topics), on_assign=on_assign)
    while not stop.is_set():
        message = consumer.poll(args.poll_timeout)
        if message is None:
            continue
        received_at = clock()
        error = message.error()
        if error is not None:
            raise KafkaException(error)

        topic, partition, offset = message.topic(), message.partition(), message.offset()
        observation = observe(
            message.value(), message.key(), run_id=args.run_id, engine=topics[topic], received_at=received_at,
        )
        persist(db, topic, partition, offset, observation)
        committed = consumer.commit(message=message, asynchronous=False)
        if not committed or len(committed) != 1:
            raise RuntimeError(f"Kafka did not confirm offset for {topic}[{partition}]@{offset}")
        position = committed[0]
        if position.error is not None:
            raise KafkaException(position.error)
        if (position.topic, position.partition, position.offset) != (topic, partition, offset + 1):
            raise RuntimeError(f"Unexpected Kafka commit acknowledgement for {topic}[{partition}]@{offset}")


def _timeout(value: str) -> float:
    seconds = float(value)
    if not 0.05 <= seconds <= 60:
        raise ArgumentTypeError("expected a timeout between 0.05 and 60 seconds")
    return seconds


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    monitor = commands.add_parser("consume", help="Consume and persist the two benchmark topics")
    monitor.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS"))
    monitor.add_argument("--spark-topic", default="alerts-spark-benchmark")
    monitor.add_argument("--flink-topic", default="alerts-flink-benchmark")
    monitor.add_argument("--group-prefix", default="paytanja-latency-monitor")
    monitor.add_argument("--run-id", required=True)
    monitor.add_argument("--starting-offsets", choices=("latest", "earliest"), default="latest")
    monitor.add_argument("--database", type=Path, required=True)
    monitor.add_argument("--metrics-host", default="0.0.0.0")
    monitor.add_argument("--metrics-port", type=int, default=8000)
    monitor.add_argument("--poll-timeout", type=_timeout, default=0.5)
    monitor.add_argument("--kafka-timeout", type=_timeout, default=10.0, help="Kafka request timeout in seconds")

    export = commands.add_parser("export", help="Regenerate CSV files from a SQLite snapshot")
    export.add_argument("--database", type=Path, required=True)
    export.add_argument("--csv", type=Path, required=True)
    export.add_argument("--anomalies-csv", type=Path)
    export.add_argument("--counts-csv", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    try:
        if args.command == "export":
            export_csv(args.database, args.csv, args.anomalies_csv, args.counts_csv)
            return 0

        if not 1 <= args.metrics_port <= 65535:
            monitor.error("--metrics-port must be between 1 and 65535")
        if RUN_ID.fullmatch(args.run_id) is None:
            monitor.error("--run-id must match the benchmark run_id format")
        if not args.bootstrap_servers or not args.bootstrap_servers.strip():
            monitor.error("--bootstrap-servers or KAFKA_BOOTSTRAP_SERVERS is required")
        if not re.fullmatch(r"paytanja-latency-monitor(?:-[a-zA-Z0-9._-]+)?", args.group_prefix):
            monitor.error("--group-prefix must use the paytanja-latency-monitor namespace")
        topics = {args.spark_topic: "spark", args.flink_topic: "flink"}
        reserved = {
            ".", "..", "transactions", "alertes",
            os.getenv("KAFKA_ALERTS_TOPIC", "alertes"),
            os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions"),
        }
        if len(topics) != 2 or any(not TOPIC_NAME.fullmatch(topic) or topic in reserved for topic in topics):
            monitor.error("two distinct benchmark alert topics are required")
        group_id = f"{args.group_prefix}-{args.run_id}"

        stop = Event()

        def request_stop(_signal, _frame):
            stop.set()

        signal.signal(signal.SIGINT, request_stop)
        signal.signal(signal.SIGTERM, request_stop)
        with closing(open_database(args.database)) as db:
            initialize(
                db, run_id=args.run_id, group_id=group_id, bootstrap_servers=args.bootstrap_servers,
                spark_topic=args.spark_topic, flink_topic=args.flink_topic, starting_offsets=args.starting_offsets,
            )
            consumer = Consumer({
                "bootstrap.servers": args.bootstrap_servers,
                "group.id": group_id,
                "partition.assignment.strategy": "range",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "allow.auto.create.topics": False,
                "auto.offset.reset": "error",
                "socket.timeout.ms": int(args.kafka_timeout * 1000),
            })
            try:
                logger.info("Starting latency monitor run=%s group=%s", args.run_id, group_id)
                with serve_metrics(args.database, args.run_id, args.metrics_host, args.metrics_port):
                    consume(db, consumer, args, stop, topics)
            finally:
                consumer.close()
        logger.info("Latency monitor stopped")
        return 0
    except (OSError, RuntimeError, sqlite3.Error, KafkaException, ValueError) as error:
        logger.error("Latency monitor stopped with an error: %s", error)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
