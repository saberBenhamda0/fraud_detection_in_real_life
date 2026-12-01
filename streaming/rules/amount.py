"""Unusual amount: amount greater than N times the card's gold average.

The gold DataFrame is a static read of the Iceberg table. It is not cached.
Spark re-reads a stream-static source on each micro-batch, which is how a
nightly overwrite becomes visible. See docs/gold-refresh.md.
"""

from pyspark.sql import functions as F

from streaming.rules.common import with_event_time, without_evaluation_columns


def unusual_amount_alerts(transactions, gold, settings):
    events = with_event_time(without_evaluation_columns(transactions), settings.watermark_delay)
    multiplier = float(settings.unusual_amount_multiplier)
    joined = events.join(gold, "card_id", "left")
    flagged = joined.where(
        F.col("average_amount").isNotNull()
        & (F.col("average_amount") > 0)
        & (F.col("amount") > F.col("average_amount") * F.lit(multiplier))
    )
    score = F.least(F.lit(1.0), (F.col("amount") / (F.col("average_amount") * F.lit(multiplier))) * F.lit(0.8))
    return flagged.select(
        F.expr("uuid()").alias("alert_id"),
        F.col("transaction_id"),
        F.col("card_id"),
        F.lit("unusual_amount").alias("rule"),
        score.alias("fraud_score"),
        F.current_timestamp().alias("detected_at"),
        F.col("event_timestamp"),
        F.to_json(
            F.struct(
                F.col("amount").alias("amount"),
                F.col("average_amount").alias("average_amount"),
                F.lit(multiplier).alias("multiplier"),
            )
        ).alias("details"),
    )
