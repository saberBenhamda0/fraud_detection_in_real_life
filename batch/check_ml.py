"""Verify the saved model against the day's Iceberg scores without writing data."""

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from batch.common import day_bounds, lookback_bounds, parse_date, silver_table
from batch.ml_fraud import FEATURES, features
from config.settings import Settings
from streaming.session import build_session


def check(spark, settings, day):
    start, end = lookback_bounds(day, settings.batch_lookback_days)
    today, _ = day_bounds(day)
    ts = F.col("event_timestamp")
    silver = spark.table(silver_table(settings)).where((ts >= start) & (ts < end))
    watchlist = spark.read.option("multiLine", True).json(settings.watchlist_path)
    inputs = features(silver, watchlist).where(ts >= today)
    model = PipelineModel.load(f"/opt/warehouse/models/ml_fraud/{day}")
    assert model.stages[0].getInputCols() == FEATURES
    expected = model.transform(inputs).select(
        "transaction_id", "card_id", "event_timestamp", "holdout",
        vector_to_array("probability")[1].alias("expected"),
    )
    scores = spark.table(f"{settings.iceberg_catalog}.gold.ml_fraud_scores").where(
        F.col("model_date") == day
    )
    rows = scores.join(expected, ["transaction_id", "card_id", "event_timestamp", "holdout"], "full")
    score = F.col("ml_fraud_score")
    valid = (score.between(0, 1) & (F.abs(score - F.col("expected")) < 1e-9)
             & (F.col("ml_prediction") == (score >= 0.5).cast("int")))
    result = rows.agg(
        F.count("*").alias("total"), F.countDistinct("transaction_id").alias("unique_ids"),
        F.count_if(valid).alias("verified"), F.sum("ml_prediction").alias("predicted_fraud"),
        F.min(score).alias("minimum"), F.max(score).alias("maximum"),
    ).first()
    print(result)
    assert result.total == result.unique_ids == result.verified > 0


if __name__ == "__main__":
    settings = Settings.from_env()
    spark = build_session(settings, "paytanja-check-ml")
    try:
        check(spark, settings, parse_date())
    finally:
        spark.stop()
