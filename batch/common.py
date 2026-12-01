"""Shared helpers for the daily Bronze -> Silver -> Gold jobs."""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta, timezone

from config.settings import Settings


def parse_date(argv=None) -> date:
    """--date YYYY-MM-DD is the logical day to process (Airflow passes {{ ds }})."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", help="Day to process, YYYY-MM-DD (default: today UTC)")
    args = parser.parse_args(argv)
    if args.date:
        return datetime.strptime(args.date, "%Y-%m-%d").date()
    return datetime.now(timezone.utc).date()


def day_bounds(day: date) -> tuple[datetime, datetime]:
    """[00:00 of day, 00:00 of next day) in UTC."""
    start = datetime.combine(day, time.min, tzinfo=timezone.utc)
    return start, start + timedelta(days=1)


def lookback_bounds(day: date, lookback_days: int) -> tuple[datetime, datetime]:
    """Window ending at the end of `day`, covering `lookback_days` days."""
    _, end = day_bounds(day)
    return end - timedelta(days=lookback_days), end


def catalog_name(settings: Settings) -> str:
    # "paytanja.bronze.transactions" -> "paytanja"
    return settings.bronze_transactions_table.split(".")[0]


def silver_table(settings: Settings) -> str:
    return f"{catalog_name(settings)}.silver.transactions"


def ensure_silver(spark, settings: Settings) -> None:
    """Create the Silver table (same column types as Bronze, partitioned by day)."""
    catalog = catalog_name(settings)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table(settings)}
        USING iceberg
        PARTITIONED BY (days(event_timestamp))
        AS SELECT transaction_id, card_id, merchant_id, amount, currency, city,
                  latitude, longitude, event_timestamp
        FROM {settings.bronze_transactions_table}
        WHERE 1 = 0
        """
    )
