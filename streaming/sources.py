"""Kafka sources."""

from config.settings import Settings


def kafka_source(spark, settings: Settings, topic: str, group_id: str):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", settings.kafka_starting_offsets)
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", group_id)
        .option("maxOffsetsPerTrigger", "1000")
        .load()
    )
