"""Sinks for alerts, Iceberg history, and Cassandra."""

from __future__ import annotations

import logging
import threading

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from config.settings import Settings
from storage.cassandra_client import insert_transactions
from storage.iceberg.ddl import ALERT_COLUMNS, TRANSACTION_COLUMNS

logger = logging.getLogger(__name__)
_WRITE_LOCK = threading.Lock()

ALERT_JSON_SCHEMA = StructType(
    [
        StructField("alert_id", StringType()),
        StructField("transaction_id", StringType()),
        StructField("card_id", StringType()),
        StructField("rule", StringType()),
        StructField("fraud_score", DoubleType()),
        StructField("detected_at", StringType()),
        StructField("event_timestamp", StringType()),
        StructField("details", StringType()),
    ]
)


def read_watchlist(spark, path: str):
    return spark.read.option("multiLine", "true").json(path)


def _checkpoint(settings: Settings, name: str) -> str:
    return f"{settings.checkpoint_dir.rstrip('/')}/{name}"


def _merge_new_rows(spark, batch_df, table: str, columns: tuple[str, ...], view_name: str) -> None:
    projected = batch_df.select(*columns).dropDuplicates([columns[0]])
    session = projected.sparkSession          # the session that owns the temp view
    with _WRITE_LOCK:
        projected.createOrReplaceTempView(view_name)
        try:
            session.sql(
                f"""
                MERGE INTO {table} AS target
                USING {view_name} AS source
                ON target.{columns[0]} = source.{columns[0]}
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        finally:
            session.catalog.dropTempView(view_name)

def write_transactions(spark, settings: Settings, batch_df, epoch_id: int) -> None:
    invalid = batch_df.filter(~F.col("is_valid")).count()
    if invalid:
        logger.warning("Epoch %s dropped %s invalid transactions", epoch_id, invalid)
    valid = batch_df.filter(F.col("is_valid")).drop("is_valid").persist()
    try:
        if valid.isEmpty():
            return
        _merge_new_rows(spark, valid, settings.bronze_transactions_table, TRANSACTION_COLUMNS, "txn_batch")
        rows = [
            row.asDict(recursive=True)
            for row in valid.select(
                "card_id",
                "event_timestamp",
                "transaction_id",
                "merchant_id",
                "amount",
                "currency",
                "city",
                "latitude",
                "longitude",
            ).collect()
        ]
        insert_transactions(settings, rows)
        logger.info("Epoch %s stored %s transactions", epoch_id, len(rows))
    finally:
        valid.unpersist()


def start_transaction_sink(spark, parsed, settings: Settings):
    return (
        parsed.writeStream.queryName("transactions-sink")
        .option("checkpointLocation", _checkpoint(settings, "transactions"))
        .trigger(processingTime=settings.trigger_interval)
        .foreachBatch(lambda batch_df, epoch_id: write_transactions(spark, settings, batch_df, epoch_id))
        .start()
    )


def _alert_payload(alerts):
    rendered = alerts.select(
        F.col("card_id"),
        F.col("alert_id"),
        F.col("transaction_id"),
        F.col("rule"),
        F.col("fraud_score").cast("double").alias("fraud_score"),
        F.date_format("detected_at", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("detected_at"),
        F.date_format("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("event_timestamp"),
        F.col("details"),
    )
    return rendered.select(
        F.col("card_id").cast("string").alias("key"),
        F.to_json(
            F.struct(
                "alert_id",
                "transaction_id",
                "card_id",
                "rule",
                "fraud_score",
                "detected_at",
                "event_timestamp",
                "details",
            )
        ).alias("value"),
    )


def start_alert_query(alerts, settings: Settings, name: str):
    payload = _alert_payload(alerts)
    return (
        payload.writeStream.queryName(name)
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("topic", settings.kafka_alerts_topic)
        .option("kafka.acks", "all")
        .option("checkpointLocation", _checkpoint(settings, name))
        .outputMode("append")
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )


def parse_alerts(raw):
    decoded = raw.select(F.from_json(F.col("value").cast("string"), ALERT_JSON_SCHEMA).alias("alert")).select("alert.*")
    return decoded.select(
        F.col("alert_id"),
        F.col("transaction_id"),
        F.col("card_id"),
        F.col("rule"),
        F.col("fraud_score").cast("double").alias("fraud_score"),
        F.to_timestamp("detected_at").alias("detected_at"),
        F.to_timestamp("event_timestamp").alias("event_timestamp"),
        F.col("details"),
    ).where(F.col("alert_id").isNotNull() & F.col("transaction_id").isNotNull())


def write_alerts(spark, settings: Settings, batch_df, epoch_id: int) -> None:
    staged = batch_df.persist()
    try:
        count = staged.count()
        if count == 0:
            return
        _merge_new_rows(spark, staged, settings.bronze_alerts_table, ALERT_COLUMNS, "alert_batch")
        logger.info("Epoch %s archived %s alerts", epoch_id, count)
    finally:
        staged.unpersist()


def start_alert_archive(spark, parsed_alerts, settings: Settings):
    return (
        parsed_alerts.writeStream.queryName("alerts-archive")
        .option("checkpointLocation", _checkpoint(settings, "alerts-archive"))
        .trigger(processingTime=settings.trigger_interval)
        .foreachBatch(lambda batch_df, epoch_id: write_alerts(spark, settings, batch_df, epoch_id))
        .start()
    )
