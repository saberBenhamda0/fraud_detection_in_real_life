"""Smoke tests for the local PySpark setup and production rule imports."""

from datetime import UTC, datetime

from pyspark.sql import functions as F


def test_spark_session_uses_local_test_settings(spark):
    assert spark.version == "4.1.2"
    assert spark.sparkContext.master == "local[2]"
    assert spark.sparkContext.appName == "PayTanja-UnitTests"
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "2"
    assert spark.sparkContext.getConf().get("spark.ui.enabled") == "false"


def test_dataframe_filter_and_aggregation(spark):
    transactions = spark.createDataFrame(
        [("card-1", 5), ("card-1", 20), ("card-1", 30), ("card-2", 15), ("card-3", 0)],
        "card_id STRING, amount INT",
    )

    totals = (
        transactions.where(F.col("amount") > 10)
        .groupBy("card_id")
        .agg(F.count("*").alias("transaction_count"), F.sum("amount").alias("total"))
        .orderBy("card_id")
        .collect()
    )

    assert [tuple(row) for row in totals] == [("card-1", 2, 50), ("card-2", 1, 15)]


def test_dataframe_join_retains_unmatched_cards(spark):
    transactions = spark.createDataFrame(
        [("txn-1", "card-1"), ("txn-2", "card-2")],
        "transaction_id STRING, card_id STRING",
    )
    averages = spark.createDataFrame([("card-1", 12.5)], "card_id STRING, average_amount DOUBLE")

    result = (
        transactions.join(averages, on="card_id", how="left")
        .select("transaction_id", "card_id", "average_amount")
        .orderBy("transaction_id")
        .collect()
    )

    assert [tuple(row) for row in result] == [
        ("txn-1", "card-1", 12.5),
        ("txn-2", "card-2", None),
    ]


def test_timestamp_conversion_uses_utc(spark):
    timestamps = spark.createDataFrame(
        [("offset", "2026-12-01T11:00:00+01:00"), ("utc", "2026-12-01T10:00:00Z")],
        "source STRING, raw STRING",
    ).withColumn("event_timestamp", F.to_timestamp("raw"))

    normalized = timestamps.select(
        "source",
        F.date_format("event_timestamp", "yyyy-MM-dd HH:mm:ss").alias("utc"),
        F.col("event_timestamp").cast("long").alias("epoch"),
    ).orderBy("source").collect()

    epoch = int(datetime(2026, 12, 1, 10, tzinfo=UTC).timestamp())
    assert [tuple(row) for row in normalized] == [
        ("offset", "2026-12-01 10:00:00", epoch),
        ("utc", "2026-12-01 10:00:00", epoch),
    ]


def test_production_fraud_rules_can_be_imported():
    from streaming.rules.amount import unusual_amount_alerts
    from streaming.rules.burst import burst_alerts
    from streaming.rules.merchant import risky_merchant_alerts
    from streaming.rules.travel import impossible_travel_alerts

    assert all(callable(rule) for rule in (
        unusual_amount_alerts, burst_alerts, impossible_travel_alerts, risky_merchant_alerts
    ))
