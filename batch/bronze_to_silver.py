"""Daily job 1/3: clean one day of Bronze transactions into Silver.

Idempotent: re-running a day replaces that day's Silver rows only.
evaluation_label is never read.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # make /opt/app importable

import logging

from pyspark.sql import functions as F

from batch.common import day_bounds, ensure_silver, parse_date, silver_table
from config.logging import configure_logging
from config.settings import Settings
from streaming.session import build_session
from storage.iceberg.ddl import apply_iceberg_ddl

logger = logging.getLogger(__name__)

COLUMNS = (
    "transaction_id", "card_id", "merchant_id", "amount", "currency",
    "city", "latitude", "longitude", "event_timestamp",
)


def clean_transactions(bronze_df):
    """Project and clean Bronze rows for Silver."""
    return bronze_df.select(*COLUMNS).where(
        F.col("transaction_id").isNotNull()
        & F.col("card_id").isNotNull()
        & F.col("event_timestamp").isNotNull()
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
        & (F.col("latitude").isNull() | F.col("latitude").between(-90, 90))
        & (F.col("longitude").isNull() | F.col("longitude").between(-180, 180))
    ).dropDuplicates(["transaction_id"])


def run(spark, settings: Settings, day) -> None:
    apply_iceberg_ddl(spark, settings)   # creates the tables if they don't exist
    ensure_silver(spark, settings)
    start, end = day_bounds(day)
    start_lit, end_lit = F.lit(start), F.lit(end)
    in_day = (F.col("event_timestamp") >= start_lit) & (F.col("event_timestamp") < end_lit)
    logger.info("Bronze -> Silver for %s (%s -> %s)", day, start.isoformat(), end.isoformat())

    raw = spark.table(settings.bronze_transactions_table).where(in_day)
    raw_count = raw.count()

    clean = clean_transactions(raw).cache()
    clean_count = clean.count()
    logger.info("Kept %s of %s Bronze rows (%s rejected)", clean_count, raw_count, raw_count - clean_count)

    if clean_count == 0:
        logger.warning("No valid transactions for %s; Silver left unchanged", day)
        clean.unpersist()
        return

    clean.writeTo(silver_table(settings)).overwrite(in_day)
    logger.info("Silver updated for %s", day)
    clean.unpersist()


def main() -> None:
    day = parse_date()
    settings = Settings.from_env()
    configure_logging(settings)
    spark = build_session(settings, "paytanja-bronze-to-silver")
    try:
        run(spark, settings, day)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
