"""Apply the Iceberg DDL shipped in tables.sql."""

from __future__ import annotations

import logging
from pathlib import Path

from config.settings import Settings

logger = logging.getLogger(__name__)

SQL_PATH = Path(__file__).with_name("tables.sql")

TRANSACTION_COLUMNS = (
    "transaction_id",
    "card_id",
    "merchant_id",
    "amount",
    "currency",
    "city",
    "latitude",
    "longitude",
    "event_timestamp",
    "ingestion_timestamp",
    "evaluation_label",
)

ALERT_COLUMNS = (
    "alert_id",
    "transaction_id",
    "card_id",
    "rule",
    "fraud_score",
    "detected_at",
    "event_timestamp",
    "details",
)


def split_sql(text: str) -> list[str]:
    lines = []
    for line in text.splitlines():
        if line.strip().startswith("--"):
            continue
        lines.append(line)
    return [statement.strip() for statement in "\n".join(lines).split(";") if statement.strip()]


def apply_iceberg_ddl(spark, settings: Settings, sql_path: Path = SQL_PATH) -> None:
    script = sql_path.read_text(encoding="utf-8").replace("{{catalog}}", settings.iceberg_catalog)
    for statement in split_sql(script):
        logger.info("Applying Iceberg DDL: %s", statement.splitlines()[0])
        spark.sql(statement)
