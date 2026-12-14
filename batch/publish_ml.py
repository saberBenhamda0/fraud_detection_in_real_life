"""Refresh Grafana's daily prediction detail and full-window held-out evaluation."""
import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from batch.common import day_bounds, lookback_bounds, parse_date, silver_table
from batch.ml_fraud import evaluate, features
from config.settings import Settings
from streaming.session import build_session


def publish(spark, settings, day):
    table = f"{settings.iceberg_catalog}.gold.ml_fraud_scores"
    if not spark.catalog.tableExists(table):
        print("No ML scores yet")
        return
    scores = spark.table(table).where(F.col("model_date") == day)
    if scores.isEmpty():
        print(f"No scores for {day}")
        return

    start, end = lookback_bounds(day, settings.batch_lookback_days)
    today, _ = day_bounds(day)
    ts = F.col("event_timestamp")
    window = (ts >= start) & (ts < end)
    silver = spark.table(silver_table(settings)).where(window)
    labels = (spark.table(settings.bronze_transactions_table).where(window)
              .select("transaction_id", "evaluation_label").dropDuplicates(["transaction_id"]))
    watchlist = spark.read.option("multiLine", True).json(settings.watchlist_path)
    data = features(silver, watchlist).join(labels, "transaction_id", "left").cache()
    labelled = data.where(F.col("evaluation_label").isNotNull())
    training = labelled.where(~F.col("holdout")).count()
    model = PipelineModel.load(f"/opt/warehouse/models/ml_fraud/{day}")
    test = labelled.where("holdout").withColumn("label", F.col("evaluation_label").cast("double"))
    metrics = evaluate(model.transform(test))
    rows = (scores.join(data.where(ts >= today), ["transaction_id", "card_id", "event_timestamp", "holdout"])
            .select("model_date", "transaction_id", "event_timestamp", "amount", "currency",
                    "merchant_id", F.col("risky_merchant").cast("boolean"), "recent_count",
                    "holdout", "ml_fraud_score", F.col("ml_prediction").cast("boolean"), "evaluation_label"))
    expected = scores.count()
    with psycopg2.connect(host="ml-db", dbname="predictions", user="postgres",
                          password=os.environ["ML_DB_PASSWORD"]) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM scores WHERE model_date=%s", (day,))
        execute_values(cur, "INSERT INTO scores VALUES %s", rows.toLocalIterator(), page_size=1000)
        cur.execute("SELECT count(*) FROM scores WHERE model_date=%s", (day,))
        if cur.fetchone()[0] != expected:
            raise ValueError("Gold and dashboard row counts differ")
        cur.execute("DELETE FROM evaluation WHERE model_date=%s", (day,))
        cur.execute("INSERT INTO evaluation VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    (day, training, metrics["tp"], metrics["fp"], metrics["tn"],
                     metrics["fn"], metrics["roc_auc"]))
    data.unpersist()
    print(f"Published {expected} scores for {day} with {metrics}")


if __name__ == "__main__":
    settings = Settings.from_env()
    spark = build_session(settings, "paytanja-publish-ml")
    try:
        publish(spark, settings, parse_date())
    finally:
        spark.stop()
