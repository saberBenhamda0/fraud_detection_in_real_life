"""Daily job 2/3: Silver -> Gold (card averages + daily risk statistics).

The Gold table paytanja.gold.card_averages is the reference table joined by the
streaming job for the "unusual amount" rule.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # make /opt/app importable

import logging

from pyspark.sql import functions as F

from batch.common import lookback_bounds, parse_date, silver_table
from config.logging import configure_logging
from config.settings import Settings
from storage.iceberg.ddl import apply_iceberg_ddl
from streaming.session import build_session

logger = logging.getLogger(__name__)

RULES = ("unusual_amount", "transaction_burst", "impossible_travel", "risky_merchant")


def run(spark, settings: Settings, day) -> None:
    apply_iceberg_ddl(spark, settings)  # creates Gold tables if missing
    start, end = lookback_bounds(day, settings.batch_lookback_days)
    start_lit, end_lit = F.lit(start), F.lit(end)
    logger.info("Silver -> Gold window %s -> %s", start.isoformat(), end.isoformat())

    clean = (
        spark.table(silver_table(settings))
        .where((F.col("event_timestamp") >= start_lit) & (F.col("event_timestamp") < end_lit))
        .cache()
    )
    clean_count = clean.count()
    if clean_count == 0:
        logger.warning("Silver has no rows in the window; Gold tables left unchanged")
        clean.unpersist()
        return

    averages = (
        clean.groupBy("card_id")
        .agg(
            F.avg("amount").alias("average_amount"),
            F.count(F.lit(1)).cast("long").alias("transaction_count"),
        )
        .withColumn("calculated_at", F.current_timestamp())
        .withColumn("period_start", start_lit)
        .withColumn("period_end", end_lit)
        .select("card_id", "average_amount", "transaction_count",
                "calculated_at", "period_start", "period_end")
        .cache()
    )
    averages.writeTo(settings.gold_card_averages_table).overwrite(F.lit(True))
    logger.info("Wrote %s card averages", averages.count())

    multiplier = float(settings.unusual_amount_multiplier)
    daily = (
        clean.join(averages.select("card_id", F.col("average_amount").alias("card_avg")), "card_id", "left")
        .withColumn("stat_date", F.to_date("event_timestamp"))
        .withColumn(
            "above_10x",
            F.when(F.col("card_avg").isNotNull() & (F.col("amount") > F.col("card_avg") * F.lit(multiplier)), 1).otherwise(0),
        )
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
        .where((F.col("event_timestamp") >= start_lit) & (F.col("event_timestamp") < end_lit))
        .withColumn("stat_date", F.to_date("event_timestamp"))
    )
    alert_stats = alerts.groupBy("stat_date").agg(
        F.count(F.lit(1)).cast("long").alias("alert_count"),
        *[
            F.sum(F.when(F.col("rule") == r, 1).otherwise(0)).cast("long").alias(f"alerts_{r}")
            for r in RULES
        ],
    )
    stats = (
        transaction_stats.join(alert_stats, "stat_date", "left")
        .fillna(0, subset=["alert_count", *[f"alerts_{r}" for r in RULES]])
        .withColumn("calculated_at", F.current_timestamp())
        .select(
            "stat_date", "transaction_count", "distinct_cards", "total_amount",
            "average_amount", "p95_amount", "transactions_above_10x", "alert_count",
            *[f"alerts_{r}" for r in RULES], "calculated_at",
        )
    )
    stats.writeTo(settings.gold_daily_risk_table).overwrite(F.lit(True))
    logger.info("Wrote daily risk statistics")
    clean.unpersist()
    averages.unpersist()


def main() -> None:
    day = parse_date()
    settings = Settings.from_env()
    configure_logging(settings)
    spark = build_session(settings, "paytanja-silver-to-gold")
    try:
        run(spark, settings, day)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
