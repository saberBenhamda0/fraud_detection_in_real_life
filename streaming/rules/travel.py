"""Impossible travel: same card, more than 300 km apart, under 30 minutes."""

from pyspark.sql import functions as F

from streaming.geo import haversine_km_column
from streaming.rules.common import with_event_time, without_evaluation_columns


def impossible_travel_alerts(transactions, settings):
    events = with_event_time(without_evaluation_columns(transactions), settings.watermark_delay)
    located = events.where(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
    minutes = int(settings.travel_max_minutes)
    earlier = located.alias("earlier")
    later = located.alias("later")
    paired = earlier.join(
        later,
        F.expr(
            f"""
            later.card_id = earlier.card_id AND
            later.transaction_id <> earlier.transaction_id AND
            later.event_timestamp > earlier.event_timestamp AND
            later.event_timestamp <= earlier.event_timestamp + interval {minutes} minutes
            """
        ),
        "inner",
    )
    distance = haversine_km_column(
        F.col("earlier.latitude"),
        F.col("earlier.longitude"),
        F.col("later.latitude"),
        F.col("later.longitude"),
    )
    flagged = paired.withColumn("distance_km", distance).where(
        F.col("distance_km") > F.lit(float(settings.travel_distance_km))
    )
    delta_minutes = (
        F.unix_timestamp(F.col("later.event_timestamp")) - F.unix_timestamp(F.col("earlier.event_timestamp"))
    ) / F.lit(60.0)
    score = F.least(F.lit(1.0), F.col("distance_km") / F.lit(float(settings.travel_distance_km) * 2))
    return flagged.select(
        F.expr("uuid()").alias("alert_id"),
        F.col("later.transaction_id").alias("transaction_id"),
        F.col("later.card_id").alias("card_id"),
        F.lit("impossible_travel").alias("rule"),
        score.alias("fraud_score"),
        F.current_timestamp().alias("detected_at"),
        F.col("later.event_timestamp").alias("event_timestamp"),
        F.to_json(
            F.struct(
                F.col("earlier.city").alias("from_city"),
                F.col("later.city").alias("to_city"),
                F.round(F.col("distance_km"), 1).alias("distance_km"),
                F.round(delta_minutes, 1).alias("delta_minutes"),
            )
        ).alias("details"),
    )
