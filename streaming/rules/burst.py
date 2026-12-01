"""Transaction burst: more than N events for one card inside a tumbling window.

A tumbling one-minute window is the event-time reading of "within one minute".
A burst that straddles the minute boundary is split across two windows.
"""

from pyspark.sql import functions as F

from streaming.rules.common import with_event_time, without_evaluation_columns


def burst_alerts(transactions, settings):
    events = with_event_time(without_evaluation_columns(transactions), settings.watermark_delay)
    windowed = (
        events.groupBy(F.col("card_id"), F.window(F.col("event_timestamp"), settings.burst_window))
        .agg(F.count(F.lit(1)).alias("txn_count"), F.collect_list(F.col("transaction_id")).alias("transaction_ids"))
        .where(F.col("txn_count") > F.lit(int(settings.burst_threshold)))
    )
    exploded = windowed.select(
        F.col("card_id"),
        F.col("txn_count"),
        F.col("window"),
        F.explode(F.col("transaction_ids")).alias("transaction_id"),
    )
    return exploded.select(
        F.expr("uuid()").alias("alert_id"),
        F.col("transaction_id"),
        F.col("card_id"),
        F.lit("transaction_burst").alias("rule"),
        F.least(F.lit(1.0), F.col("txn_count") / F.lit(10.0)).alias("fraud_score"),
        F.current_timestamp().alias("detected_at"),
        F.col("window.end").alias("event_timestamp"),
        F.to_json(
            F.struct(
                F.col("txn_count").alias("transaction_count"),
                F.lit(settings.burst_window).alias("window"),
            )
        ).alias("details"),
    )
