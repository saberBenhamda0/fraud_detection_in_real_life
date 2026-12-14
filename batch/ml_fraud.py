"""Learn an offline fraud score from Silver and evaluate on held-out cards."""

import logging

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window, functions as F

from batch.common import day_bounds, lookback_bounds, parse_date, silver_table
from config.logging import configure_logging
from config.settings import Settings
from streaming.session import build_session

logger = logging.getLogger(__name__)
FEATURES = ["log_amount", "utc_hour", "risky_merchant", "recent_count"]


def features(silver, watchlist):
    recent = Window.partitionBy("card_id").orderBy(
        F.col("event_timestamp").cast("long")
    ).rangeBetween(-60, -1)
    risky = watchlist.select("merchant_id").distinct().withColumn("risky_merchant", F.lit(1))
    return (
        silver.join(F.broadcast(risky), "merchant_id", "left")
        .fillna(0, subset=["risky_merchant"])
        .withColumn("log_amount", F.log1p("amount"))
        .withColumn("utc_hour", F.hour("event_timestamp"))
        .withColumn("recent_count", F.count("*").over(recent))
        .withColumn("holdout", F.pmod(F.xxhash64("card_id"), F.lit(5)) == 0)
    )


def evaluate(predictions):
    counts = {(r.label, r.prediction): r["count"]
              for r in predictions.groupBy("label", "prediction").count().collect()}
    tp = counts.get((1, 1), 0)
    fp = counts.get((0, 1), 0)
    fn = counts.get((1, 0), 0)
    auc = None
    if len({label for label, _ in counts}) == 2:
        auc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(predictions)
    return dict(test_rows=sum(counts.values()), precision=tp / max(1, tp + fp),
                recall=tp / max(1, tp + fn), f1=2 * tp / max(1, 2 * tp + fp + fn),
                roc_auc=auc, tp=tp, fp=fp, fn=fn, tn=counts.get((0, 0), 0))


def run(spark, settings, day):
    start, end = lookback_bounds(day, settings.batch_lookback_days)
    today, _ = day_bounds(day)
    ts = F.col("event_timestamp")
    window = (ts >= start) & (ts < end)
    in_day = (ts >= today) & (ts < end)
    silver = spark.table(silver_table(settings)).where(window)
    if silver.where(in_day).isEmpty():
        logger.warning("No Silver transactions for %s, skipping ML", day)
        return

    # Bronze supplies the target only. Unlabelled transactions can still be scored.
    labels = (spark.table(settings.bronze_transactions_table).where(window)
              .select("transaction_id", F.col("evaluation_label").cast("double").alias("label"))
              .dropDuplicates(["transaction_id"]))
    watchlist = spark.read.option("multiLine", True).json(settings.watchlist_path)
    data = features(silver, watchlist).join(labels, "transaction_id", "left").cache()
    train = data.where(~F.col("holdout") & F.col("label").isNotNull())
    classes = train.groupBy("label").count().collect()
    if len(classes) < 2:
        logger.warning("Training needs both fraud and normal labels for %s, skipping ML", day)
        data.unpersist()
        return

    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURES, outputCol="features"),
        LogisticRegression(maxIter=30, regParam=0.001, threshold=0.5),
    ])
    model = pipeline.fit(train)
    predictions = model.transform(data)
    test = predictions.where(F.col("holdout") & F.col("label").isNotNull())
    metrics = evaluate(test)
    logger.info("ML %s training=%s evaluation=%s", day, classes, metrics)

    path = f"/opt/warehouse/models/ml_fraud/{day}"
    model.write().overwrite().save(path)
    scores = predictions.where(in_day).select(
        "transaction_id", "card_id", "event_timestamp",
        vector_to_array("probability")[1].alias("ml_fraud_score"),
        F.col("prediction").cast("int").alias("ml_prediction"),
        F.lit(day).alias("model_date"), "holdout",
    )
    table = f"{settings.iceberg_catalog}.gold.ml_fraud_scores"
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} (
        transaction_id STRING, card_id STRING, event_timestamp TIMESTAMP,
        ml_fraud_score DOUBLE, ml_prediction INT, model_date DATE, holdout BOOLEAN
    ) USING iceberg PARTITIONED BY (days(event_timestamp))""")
    scores.writeTo(table).overwrite(in_day)
    data.unpersist()
    logger.info("Saved %s and %s for %s", path, table, day)


if __name__ == "__main__":
    settings = Settings.from_env()
    configure_logging(settings)
    spark = build_session(settings, "paytanja-ml-fraud")
    try:
        run(spark, settings, parse_date())
    finally:
        spark.stop()
