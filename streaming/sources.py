"""Kafka sources."""

from config.settings import Settings


def kafka_source(
    spark,
    settings: Settings,
    topic: str,
    group_id: str,
    *,
    fail_on_data_loss: bool = False,
    use_group_prefix: bool = False,
    starting_offsets: str | None = None,
):
    group_option = "groupIdPrefix" if use_group_prefix else "kafka.group.id"
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets or settings.kafka_starting_offsets)
        .option("failOnDataLoss", str(fail_on_data_loss).lower())
        .option(group_option, group_id)
        .option("maxOffsetsPerTrigger", "1000")
        .load()
    )