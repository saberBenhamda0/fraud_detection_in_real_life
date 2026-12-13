"""SQLite ledger and reproducible exports for one latency benchmark run."""

from contextlib import closing
import csv
from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3
from tempfile import NamedTemporaryFile

DEADLINE_US = 5_000_000
RULE = "risky_merchant"

SCHEMA = """
CREATE TABLE IF NOT EXISTS monitor_run (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    bootstrap_servers TEXT NOT NULL,
    spark_topic TEXT NOT NULL,
    flink_topic TEXT NOT NULL,
    starting_offsets TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS kafka_positions (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    start_offset INTEGER NOT NULL CHECK (start_offset >= 0),
    next_offset INTEGER NOT NULL CHECK (next_offset >= start_offset),
    PRIMARY KEY (topic, partition_id)
);
CREATE TABLE IF NOT EXISTS logical_alerts (
    engine TEXT NOT NULL,
    rule TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    phase TEXT CHECK (phase IN ('warmup', 'measure')),
    measured_sent_at TEXT,
    PRIMARY KEY (engine, rule, transaction_id)
);
CREATE TABLE IF NOT EXISTS kafka_messages (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id INTEGER NOT NULL CHECK (offset_id >= 0),
    scope TEXT NOT NULL CHECK (scope IN ('current', 'other', 'unattributed')),
    engine TEXT NOT NULL,
    rule TEXT,
    transaction_id TEXT,
    phase TEXT CHECK (phase IN ('warmup', 'measure')),
    sent_at TEXT,
    received_at TEXT NOT NULL,
    latency_us INTEGER CHECK (
        latency_us IS NULL OR (latency_us >= 0 AND scope = 'current'
            AND phase IS NOT NULL AND sent_at IS NOT NULL AND rule IS NOT NULL AND transaction_id IS NOT NULL)
    ),
    invalid INTEGER NOT NULL CHECK (invalid IN (0, 1)),
    duplicate INTEGER NOT NULL CHECK (duplicate IN (0, 1)),
    replay_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (topic, partition_id, offset_id),
    FOREIGN KEY (topic, partition_id) REFERENCES kafka_positions (topic, partition_id),
    FOREIGN KEY (engine, rule, transaction_id) REFERENCES logical_alerts (engine, rule, transaction_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS first_valid_measurement
    ON kafka_messages (engine, rule, transaction_id) WHERE latency_us IS NOT NULL;
CREATE INDEX IF NOT EXISTS messages_by_scope_engine_phase ON kafka_messages (scope, engine, phase);
CREATE TABLE IF NOT EXISTS anomalies (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id INTEGER NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY (topic, partition_id, offset_id, reason),
    FOREIGN KEY (topic, partition_id, offset_id) REFERENCES kafka_messages (topic, partition_id, offset_id)
);
"""


@dataclass(frozen=True)
class Observation:
    scope: str
    engine: str
    received_at: str
    anomalies: tuple[str, ...]
    transaction_id: str | None = None
    phase: str | None = None
    sent_at: str | None = None
    latency_us: int | None = None


@dataclass(frozen=True)
class PartitionBounds:
    topic: str
    partition: int
    earliest: int
    latest: int
    committed: int | None


def open_database(
    path: Path, *, read_only: bool = False, timeout: float = 5.0
) -> sqlite3.Connection:
    if read_only:
        connection = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=timeout)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(path, timeout=timeout)
    connection.row_factory = sqlite3.Row
    return connection


def initialize(
    db: sqlite3.Connection, *, run_id: str, group_id: str, bootstrap_servers: str,
    spark_topic: str, flink_topic: str, starting_offsets: str,
) -> None:
    if db.execute("PRAGMA journal_mode = WAL").fetchone()[0] != "wal":
        raise RuntimeError("The monitor database requires a filesystem that supports SQLite WAL")
    db.execute("PRAGMA synchronous = FULL")
    db.execute("PRAGMA foreign_keys = ON")
    db.executescript(SCHEMA)
    config = (run_id, group_id, bootstrap_servers, spark_topic, flink_topic, starting_offsets)
    with db:
        db.execute(
            """INSERT INTO monitor_run
               (singleton, run_id, group_id, bootstrap_servers, spark_topic, flink_topic, starting_offsets)
               VALUES (1, ?, ?, ?, ?, ?, ?) ON CONFLICT(singleton) DO NOTHING""",
            config,
        )
        existing = db.execute(
            """SELECT run_id, group_id, bootstrap_servers, spark_topic, flink_topic, starting_offsets
               FROM monitor_run WHERE singleton = 1"""
        ).fetchone()
        if tuple(existing) != config:
            raise RuntimeError("SQLite database already belongs to a different run or Kafka configuration")


def assign_offsets(
    db: sqlite3.Connection, partitions: list[PartitionBounds], starting_offsets: str
) -> list[int]:
    """Pick explicit start positions and reject gaps between Kafka and SQLite."""
    offsets = []
    with db:
        db.execute("BEGIN IMMEDIATE")
        recorded = {
            (row["topic"], row["partition_id"]): (row["start_offset"], row["next_offset"])
            for row in db.execute("SELECT topic, partition_id, start_offset, next_offset FROM kafka_positions")
        }
        if recorded and recorded.keys() != {(p.topic, p.partition) for p in partitions}:
            raise RuntimeError("Kafka partition assignment changed for an existing run")

        for p in partitions:
            if not 0 <= p.earliest <= p.latest:
                raise RuntimeError(f"Invalid Kafka watermarks for {p.topic}[{p.partition}]")
            position = recorded.get((p.topic, p.partition))
            if position is None:
                if p.committed is not None:
                    raise RuntimeError(f"Kafka position exists without a SQLite ledger for {p.topic}[{p.partition}]")
                start = p.latest if starting_offsets == "latest" else p.earliest
                db.execute(
                    "INSERT INTO kafka_positions VALUES (?, ?, ?, ?)", (p.topic, p.partition, start, start)
                )
                offsets.append(start)
                continue

            start, next_offset = position
            if not p.earliest <= next_offset <= p.latest:
                raise RuntimeError(f"Unpersisted Kafka position is outside retention for {p.topic}[{p.partition}]")
            if p.committed is not None and p.committed > next_offset:
                raise RuntimeError(f"Kafka committed position is ahead of SQLite for {p.topic}[{p.partition}]")
            # Replay unacknowledged rows when they are still available. If Kafka
            # already expired those persisted rows, SQLite can resume at its boundary.
            if p.committed is not None and max(start, p.earliest) <= p.committed:
                offsets.append(p.committed)
            else:
                offsets.append(next_offset)
    return offsets


def persist(
    db: sqlite3.Connection, topic: str, partition: int, offset: int, observation: Observation
) -> None:
    """Record a Kafka message and advance its partition atomically."""
    position = (topic, partition, offset)
    with db:
        db.execute("BEGIN IMMEDIATE")
        state = db.execute(
            "SELECT next_offset FROM kafka_positions WHERE topic = ? AND partition_id = ?",
            (topic, partition),
        ).fetchone()
        if state is None or offset > state["next_offset"]:
            raise RuntimeError(f"Unexpected Kafka offset {topic}[{partition}]@{offset}; refusing to skip messages")
        if offset < state["next_offset"]:
            updated = db.execute(
                """UPDATE kafka_messages SET replay_count = replay_count + 1
                   WHERE topic = ? AND partition_id = ? AND offset_id = ?""",
                position,
            )
            if updated.rowcount != 1:
                raise RuntimeError(f"Kafka replay is missing from SQLite: {topic}[{partition}]@{offset}")
            return

        anomalies = list(observation.anomalies)
        latency_us = observation.latency_us
        duplicate = False
        rule = RULE if observation.transaction_id is not None else None
        if rule is not None:
            identity = (observation.engine, rule, observation.transaction_id)
            previous = db.execute(
                """SELECT phase, measured_sent_at FROM logical_alerts
                   WHERE engine = ? AND rule = ? AND transaction_id = ?""",
                identity,
            ).fetchone()
            duplicate = previous is not None
            measured_sent_at = observation.sent_at if latency_us is not None else None
            if previous is None:
                db.execute("INSERT INTO logical_alerts VALUES (?, ?, ?, ?, ?)", (
                    *identity, observation.phase, measured_sent_at,
                ))
            else:
                phase_conflict = (
                    previous["phase"] is not None and observation.phase is not None
                    and previous["phase"] != observation.phase
                )
                sent_at_conflict = (
                    previous["measured_sent_at"] is not None and observation.sent_at is not None
                    and previous["measured_sent_at"] != observation.sent_at
                )
                if phase_conflict or sent_at_conflict:
                    anomalies.append("metadata_conflict")
                else:
                    db.execute(
                        """UPDATE logical_alerts
                           SET phase = COALESCE(phase, ?), measured_sent_at = COALESCE(measured_sent_at, ?)
                           WHERE engine = ? AND rule = ? AND transaction_id = ?""",
                        (observation.phase, measured_sent_at, *identity),
                    )
                if phase_conflict or sent_at_conflict or previous["measured_sent_at"] is not None:
                    latency_us = None

        db.execute(
            """INSERT INTO kafka_messages
               (topic, partition_id, offset_id, scope, engine, rule, transaction_id,
                phase, sent_at, received_at, latency_us, invalid, duplicate)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (*position, observation.scope, observation.engine, rule, observation.transaction_id,
             observation.phase, observation.sent_at, observation.received_at, latency_us,
             int(bool(anomalies) and observation.scope == "current"), int(duplicate)),
        )
        db.executemany("INSERT INTO anomalies VALUES (?, ?, ?, ?)", ((*position, reason) for reason in anomalies))
        db.execute(
            "UPDATE kafka_positions SET next_offset = ? WHERE topic = ? AND partition_id = ?",
            (offset + 1, topic, partition),
        )


def read_statistics(db: sqlite3.Connection) -> list[sqlite3.Row]:
    """Return durable counts by scope, engine and phase for the L06 collector."""
    return db.execute(
        """WITH message_counts AS (
               SELECT scope, engine, phase, COUNT(*) AS messages_received,
                      COUNT(latency_us) AS valid_measurements, SUM(invalid) AS invalid_measurements,
                      SUM(duplicate) AS duplicates, SUM(replay_count) AS kafka_replays,
                      COUNT(CASE WHEN latency_us > ? THEN 1 END) AS over_five_seconds,
                      MAX(latency_us) AS maximum_us
               FROM kafka_messages GROUP BY scope, engine, phase
           ), logical_counts AS (
               SELECT engine, phase, COUNT(*) AS logical_alerts
               FROM logical_alerts GROUP BY engine, phase
           )
           SELECT run_id, message_counts.*, ? AS rule, COALESCE(logical_alerts, 0) AS logical_alerts
           FROM message_counts CROSS JOIN monitor_run
           LEFT JOIN logical_counts
             ON scope = 'current' AND message_counts.engine = logical_counts.engine
                AND message_counts.phase IS logical_counts.phase
           ORDER BY scope, message_counts.engine, message_counts.phase""",
        (DEADLINE_US, RULE),
    ).fetchall()


def iter_measurements(db: sqlite3.Connection, *, phase: str | None = None) -> sqlite3.Cursor:
    """Stream exact first measurements, optionally restricted to one phase."""
    return db.execute(
        """SELECT run_id, engine, rule, transaction_id, phase, sent_at, received_at, latency_us
           FROM kafka_messages CROSS JOIN monitor_run
           WHERE latency_us IS NOT NULL AND (? IS NULL OR phase = ?)
           ORDER BY engine, rule, transaction_id""",
        (phase, phase),
    )


def read_operational_metrics(db: sqlite3.Connection) -> list[sqlite3.Row]:
    """Count all phases, leaving messages without a trusted rule unattributed."""
    return db.execute(
        """WITH counts AS (
               SELECT CASE WHEN scope = 'other' THEN 'other'
                           WHEN scope = 'current' AND rule = ? THEN 'current'
                           ELSE 'unattributed' END AS metric_scope,
                      CASE WHEN scope = 'current' AND rule = ? THEN engine END AS metric_engine,
                      COUNT(*) AS messages_received, SUM(invalid) AS invalid_messages,
                      SUM(duplicate) AS duplicates, SUM(replay_count) AS kafka_replays
               FROM kafka_messages GROUP BY metric_scope, metric_engine
           ), alerts AS (
               SELECT engine, COUNT(*) AS logical_alerts FROM logical_alerts WHERE rule = ? GROUP BY engine
           )
           SELECT counts.*, COALESCE(logical_alerts, 0) AS logical_alerts
           FROM counts LEFT JOIN alerts ON counts.metric_engine = alerts.engine""",
        (RULE, RULE, RULE),
    ).fetchall()


def read_latency_histogram(db: sqlite3.Connection, bucket_limits_us: tuple[int, ...]) -> list[sqlite3.Row]:
    """Aggregate only persisted first measurements from the measure phase."""
    buckets = ", ".join(
        f"COUNT(CASE WHEN latency_us <= ? THEN 1 END) AS bucket_{index}"
        for index in range(len(bucket_limits_us))
    )
    return db.execute(
        f"""SELECT engine, COUNT(*) AS sample_count,
                   SUM(latency_us / 1000000) AS whole_seconds,
                   SUM(latency_us % 1000000) AS fractional_us,
                   MAX(latency_us) AS maximum_us,
                   COUNT(CASE WHEN latency_us > ? THEN 1 END) AS over_five_seconds,
                   {buckets}
            FROM kafka_messages
            WHERE scope = 'current' AND rule = ? AND phase = 'measure' AND latency_us IS NOT NULL
            GROUP BY engine""",
        (DEADLINE_US, *bucket_limits_us, RULE),
    ).fetchall()


def _measurement_csv(db: sqlite3.Connection):
    columns = ("run_id", "engine", "rule", "transaction_id", "phase", "sent_at", "received_at", "latency_seconds")
    yield columns
    for row in iter_measurements(db):
        seconds, micros = divmod(row["latency_us"], 1_000_000)
        yield (*tuple(row)[:-1], f"{seconds}.{micros:06d}")


def _anomaly_csv(db: sqlite3.Connection):
    cursor = db.execute(
        """SELECT run_id, scope, engine, phase, received_at, messages.topic, messages.partition_id,
                  messages.offset_id, anomalies.reason
           FROM anomalies JOIN kafka_messages AS messages USING (topic, partition_id, offset_id)
           CROSS JOIN monitor_run ORDER BY messages.topic, messages.partition_id, messages.offset_id, reason"""
    )
    yield tuple(column[0] for column in cursor.description)
    yield from cursor


def _statistics_csv(db: sqlite3.Connection):
    columns = (
        "run_id", "scope", "engine", "rule", "phase", "messages_received", "valid_measurements",
        "invalid_measurements", "duplicates", "kafka_replays", "over_five_seconds", "maximum_us", "logical_alerts",
    )
    yield columns
    for row in read_statistics(db):
        yield tuple(row[column] for column in columns)


def _write_csv(destination: Path, rows) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="", dir=destination.parent, delete=False
        ) as output:
            temporary = Path(output.name)
            csv.writer(output, lineterminator="\n").writerows(rows)
        os.replace(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def export_csv(database: Path, measurements: Path, anomalies: Path | None, counts: Path | None) -> None:
    database = database.resolve()
    reserved = {Path(str(database) + suffix).resolve() for suffix in ("", "-wal", "-shm", "-journal")}
    paths = [path.resolve() for path in (measurements, anomalies, counts) if path is not None]
    if reserved.intersection(paths) or len(set(paths)) != len(paths):
        raise ValueError("CSV destinations must be distinct from each other and from the SQLite database")
    with closing(open_database(database, read_only=True)) as db, db:
        db.execute("BEGIN")
        _write_csv(measurements, _measurement_csv(db))
        if anomalies is not None:
            _write_csv(anomalies, _anomaly_csv(db))
        if counts is not None:
            _write_csv(counts, _statistics_csv(db))
