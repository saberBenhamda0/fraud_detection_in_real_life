"""Nightly aggregates: card averages and daily risk statistics."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

from config.logging import configure_logging
from config.settings import Settings
from storage.iceberg.ddl import apply_iceberg_ddl
from streaming.session import build_session

logger = logging.getLogger(__name__)

RULES = (
    "unusual_amount",
    "transaction_burst",
    "impossible_travel",
    "risky_merchant",
)


def _window_bounds(settings: Settings) -> tuple[datetime, datetime]:
    period_end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    period_start = period_end - timedelta(days=settings.batch_lookback_days)
    return period_start, period_end


def _as_timestamp(moment: datetime):
    return F.lit(moment.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")


def run(spark, settings: Settings) -> None:
    apply_iceberg_ddl(spark, settings)
    period_start, period_end = _window_bounds(settings)
    start_col = _as_timestamp(period_start)
    end_col = _as_timestamp(period_end)
    logger.info("Batch window %s -> %s", period_start.isoformat(), period_end.isoformat())

    # evaluation_label is intentionally not selected.
    source = spark.table(settings.bronze_transactions_table).select(
        "transaction_id",
        "card_id",
        "merchant_id",
        "amount",
        "currency",
        "city",
        "latitude",
        "longitude",
        "event_timestamp",
    )
    raw_count = source.count()
    clean = source.where(
        F.col("transaction_id").isNotNull()
        & F.col("card_id").isNotNull()
        & F.col("event_timestamp").isNotNull()
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
        & (F.col("latitude").isNull() | ((F.col("latitude") >= -90) & (F.col("latitude") <= 90)))
        & (F.col("longitude").isNull() | ((F.col("longitude") >= -180) & (F.col("longitude") <= 180)))
        & (F.col("event_timestamp") >= start_col)
        & (F.col("event_timestamp") < end_col)
    ).dropDuplicates(["transaction_id"])
    clean_count = clean.count()
    logger.info("Validated %s of %s bronze rows inside the window", clean_count, raw_count)
    if clean_count == 0:
        logger.warning("No transactions in the lookback window; gold tables were left unchanged")
        return

    multiplier = float(settings.unusual_amount_multiplier)
    averages = (
        clean.groupBy("card_id")
        .agg(
            F.avg("amount").alias("average_amount"),
            F.count(F.lit(1)).cast("long").alias("transaction_count"),
        )
        .withColumn("calculated_at", F.current_timestamp())
        .withColumn("period_start", start_col)
        .withColumn("period_end", end_col)
    )
    (
        averages.select(
            "card_id",
            "average_amount",
            "transaction_count",
            "calculated_at",
            "period_start",
            "period_end",
        )
        .writeTo(settings.gold_card_averages_table)
        .overwrite(F.lit(True))
    )
    logger.info("Wrote %s card averages", averages.count())

    described = clean.join(averages.select("card_id", "average_amount"), "card_id", "left")
    daily = described.withColumn("stat_date", F.to_date("event_timestamp")).withColumn(
        "above_10x",
        F.when(
            F.col("average_amount").isNotNull() & (F.col("amount") > F.col("average_amount") * F.lit(multiplier)),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )
    transaction_stats = daily.groupBy("stat_date").agg(
        F.count(F.lit(1)).cast("long").alias("transaction_count"),
        F.countDistinct("card_id").cast("long").alias("distinct_cards"),
        F.sum("amount").cast("double").alias("total_amount"),
        F.avg("amount").cast("double").alias("average_amount"),
        F.expr("percentile_approx(amount, 0.95)").cast("double").alias("p95_amount"),
        F.sum("above_10x").cast("long").alias("transactions_above_10x"),
    )

    alerts = (
        spark.table(settings.bronze_alerts_table)
        .where(F.col("event_timestamp").isNotNull())
        .where((F.col("event_timestamp") >= start_col) & (F.col("event_timestamp") < end_col))
        .withColumn("stat_date", F.to_date("event_timestamp"))
    )
    alert_stats = alerts.groupBy("stat_date").agg(
        F.count(F.lit(1)).cast("long").alias("alert_count"),
        *[
            F.sum(F.when(F.col("rule") == rule, F.lit(1)).otherwise(F.lit(0))).cast("long").alias(f"alerts_{rule}")
            for rule in RULES
        ],
    )
    stats = (
        transaction_stats.join(alert_stats, "stat_date", "left")
        .fillna(0, subset=["alert_count", *[f"alerts_{rule}" for rule in RULES]])
        .withColumn("calculated_at", F.current_timestamp())
        .select(
            "stat_date",
            "transaction_count",
            "distinct_cards",
            "total_amount",
            "average_amount",
            "p95_amount",
            "transactions_above_10x",
            "alert_count",
            "alerts_unusual_amount",
            "alerts_transaction_burst",
            "alerts_impossible_travel",
            "alerts_risky_merchant",
            "calculated_at",
        )
    )
    stats.writeTo(settings.gold_daily_risk_table).overwrite(F.lit(True))
    logger.info("Wrote %s daily risk rows", stats.count())


def main() -> None:
    settings = Settings.from_env()
    configure_logging(settings)
    spark = build_session(settings, "paytanja-batch")
    try:
        run(spark, settings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
