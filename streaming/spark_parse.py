"""Parse Kafka JSON into the canonical transaction columns."""

from pyspark.sql import functions as F

from streaming.parsing import FIELD_ALIASES

BENCHMARK_METADATA = ("run_id", "phase", "sent_at")


def _field(names: tuple[str, ...]):
    extracts = [F.get_json_object("json", f"$.{name}") for name in names]
    return F.coalesce(*extracts)


def _benchmark_string(name: str):
    value = F.try_variant_get("benchmark_json", f"$.{name}", "variant")
    return F.when(F.schema_of_variant(value) == "STRING", value.cast("string"))


def parse_transactions(raw, *, benchmark_run_id: str | None = None):
    frame = raw.select(F.col("value").cast("string").alias("json"))
    metadata = []
    if benchmark_run_id is not None:
        frame = frame.withColumn("benchmark_json", F.try_parse_json("json"))
        in_run = _benchmark_string("run_id") == F.lit(benchmark_run_id)
        # Records from other runs must not reach the transaction casts.
        frame = frame.where(in_run).withColumn("json", F.when(in_run, F.col("json")))
        metadata = [_benchmark_string(name).alias(name) for name in BENCHMARK_METADATA]

    timestamp_raw = _field(FIELD_ALIASES["event_timestamp"])
    event_timestamp = F.to_timestamp(F.regexp_replace(timestamp_raw, "Z$", "+00:00"))
    amount = _field(FIELD_ALIASES["amount"]).cast("double")
    latitude = _field(FIELD_ALIASES["latitude"]).cast("double")
    longitude = _field(FIELD_ALIASES["longitude"]).cast("double")
    label_raw = F.lower(_field(FIELD_ALIASES["fraude_injectee"]))
    evaluation_label = (
        F.when(label_raw.isin("true", "1"), F.lit(True))
        .when(label_raw.isin("false", "0"), F.lit(False))
        .otherwise(F.lit(None).cast("boolean"))
    )
    parsed = frame.select(
        _field(FIELD_ALIASES["transaction_id"]).alias("transaction_id"),
        _field(FIELD_ALIASES["card_id"]).alias("card_id"),
        _field(FIELD_ALIASES["merchant_id"]).alias("merchant_id"),
        amount.alias("amount"),
        _field(FIELD_ALIASES["currency"]).alias("currency"),
        _field(FIELD_ALIASES["city"]).alias("city"),
        latitude.alias("latitude"),
        longitude.alias("longitude"),
        event_timestamp.alias("event_timestamp"),
        F.current_timestamp().alias("ingestion_timestamp"),
        evaluation_label.alias("evaluation_label"),
        *metadata,
    )
    is_valid = (
        F.col("transaction_id").isNotNull()
        & (F.length("transaction_id") > 0)
        & F.col("card_id").isNotNull()
        & (F.length("card_id") > 0)
        & F.col("event_timestamp").isNotNull()
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
        & (F.col("latitude").isNull() | ((F.col("latitude") >= -90) & (F.col("latitude") <= 90)))
        & (F.col("longitude").isNull() | ((F.col("longitude") >= -180) & (F.col("longitude") <= 180)))
    )
    return parsed.withColumn("is_valid", is_valid)


def detection_frame(parsed):
    """Projection passed to rules. The evaluation label is not included."""
    return parsed.where(F.col("is_valid")).drop("is_valid", "ingestion_timestamp", "evaluation_label")
