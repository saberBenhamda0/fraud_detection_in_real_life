"""Driver-side Cassandra access. Inserts are idempotent on the primary key."""

from __future__ import annotations

import logging
from pathlib import Path

from config.settings import Settings
from storage.iceberg.ddl import split_sql

logger = logging.getLogger(__name__)

SCHEMA_PATH = Path(__file__).with_name("cassandra") / "schema.cql"

INSERT_CQL = """
INSERT INTO transactions_by_card (
    card_id, event_timestamp, transaction_id, merchant_id,
    amount, currency, city, latitude, longitude
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

_cluster = None
_session = None


def _consistency(name: str):
    from cassandra import ConsistencyLevel

    try:
        return getattr(ConsistencyLevel, name.upper())
    except AttributeError as exc:
        raise ValueError(f"Unknown Cassandra consistency level: {name}") from exc


def connect(settings: Settings):
    global _cluster, _session
    if _session is not None:
        return _session

    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster
    from cassandra.policies import DCAwareRoundRobinPolicy

    auth = None
    if settings.cassandra_username:
        auth = PlainTextAuthProvider(
            username=settings.cassandra_username,
            password=settings.cassandra_password,
        )
    _cluster = Cluster(
        contact_points=settings.cassandra_points,
        port=settings.cassandra_port,
        auth_provider=auth,
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=settings.cassandra_local_dc),
    )
    _session = _cluster.connect()
    return _session


def ensure_schema(settings: Settings, schema_path: Path = SCHEMA_PATH) -> None:
    session = connect(settings)
    script = schema_path.read_text(encoding="utf-8")
    for statement in split_sql(script):
        logger.info("Applying Cassandra DDL: %s", statement.splitlines()[0])
        session.execute(statement)
    session.set_keyspace(settings.cassandra_keyspace)


def insert_transactions(settings: Settings, rows: list[dict]) -> None:
    if not rows:
        return
    session = connect(settings)
    session.set_keyspace(settings.cassandra_keyspace)
    prepared = session.prepare(INSERT_CQL)
    prepared.consistency_level = _consistency(settings.cassandra_consistency)
    for row in rows:
        session.execute(
            prepared,
            (
                row["card_id"],
                row["event_timestamp"],
                row["transaction_id"],
                row.get("merchant_id"),
                float(row["amount"]) if row.get("amount") is not None else None,
                row.get("currency"),
                row.get("city"),
                float(row["latitude"]) if row.get("latitude") is not None else None,
                float(row["longitude"]) if row.get("longitude") is not None else None,
            ),
        )


def fetch_recent(settings: Settings, card_id: str, limit: int) -> list[dict]:
    bounded = max(1, min(int(limit), settings.history_limit))
    session = connect(settings)
    session.set_keyspace(settings.cassandra_keyspace)
    statement = session.prepare(
        "SELECT card_id, event_timestamp, transaction_id, merchant_id, amount, "
        "currency, city, latitude, longitude "
        f"FROM transactions_by_card WHERE card_id = ? LIMIT {bounded}"
    )
    statement.consistency_level = _consistency(settings.cassandra_consistency)
    result = []
    for row in session.execute(statement, (card_id,)):
        timestamp = row.event_timestamp
        result.append(
            {
                "card_id": row.card_id,
                "event_timestamp": timestamp.isoformat().replace("+00:00", "Z") if timestamp else None,
                "transaction_id": row.transaction_id,
                "merchant_id": row.merchant_id,
                "amount": row.amount,
                "currency": row.currency,
                "city": row.city,
                "latitude": row.latitude,
                "longitude": row.longitude,
            }
        )
    return result


def shutdown() -> None:
    global _cluster, _session
    if _cluster is not None:
        _cluster.shutdown()
    _cluster = None
    _session = None
