"""Risky merchant: merchant_id is on the mounted watchlist."""

from pyspark.sql import functions as F

from streaming.rules.common import with_event_time, without_evaluation_columns
from streaming.rules.predicates import RISKY_MERCHANT_SCORE


def risky_merchant_alerts(
    transactions, watchlist, settings, *, passthrough: tuple[str, ...] = ()
):
    events = with_event_time(without_evaluation_columns(transactions), settings.watermark_delay)
    flagged = events.join(watchlist.select("merchant_id", "reason"), "merchant_id", "inner")
    return flagged.select(
        F.expr("uuid()").alias("alert_id"),
        F.col("transaction_id"),
        F.col("card_id"),
        F.lit("risky_merchant").alias("rule"),
        F.lit(RISKY_MERCHANT_SCORE).cast("double").alias("fraud_score"),
        F.current_timestamp().alias("detected_at"),
        F.col("event_timestamp"),
        F.to_json(F.struct(F.col("merchant_id").alias("merchant_id"), F.col("reason").alias("reason"))).alias("details"),
        *passthrough,
    )
