"""Independent Spark Structured Streaming benchmark for Risky Merchant.

Submit with --master local[2] and the Spark 4.1.2 Kafka connector. The watchlist
argument must point to the campaign's frozen copy of schemas/risky_merchants.json.
The starting offsets apply only to a new checkpoint. On restart, reuse the
checkpoint and the same run configuration to continue from saved offsets.
"""

from argparse import ArgumentParser
from dataclasses import replace
import logging
import re

from pyspark.sql import functions as F

from benchmark.watchlist import load_watchlist
from config.logging import configure_logging
from config.settings import Settings
from streaming.rules.merchant import risky_merchant_alerts
from streaming.session import build_session
from streaming.sources import kafka_source
from streaming.spark_parse import BENCHMARK_METADATA, detection_frame, parse_transactions

logger = logging.getLogger(__name__)


def benchmark_payload(alerts):
    """Project only the benchmark envelope and use transaction_id as Kafka key."""
    phase = F.when(F.col("phase").isin("warmup", "measure"), F.col("phase")).alias("phase")
    return alerts.select(
        F.col("transaction_id").alias("key"),
        F.to_json(
            F.struct(
                "transaction_id", "run_id", phase, "sent_at",
                F.lit("spark").alias("engine"), "rule", "fraud_score",
            ),
            options={"ignoreNullFields": "false"},
        ).alias("value"),
    )


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", help="Override KAFKA_BOOTSTRAP_SERVERS")
    parser.add_argument("--transactions-topic", help="Override KAFKA_TRANSACTIONS_TOPIC (default: transactions)")
    parser.add_argument("--alerts-topic", default="alerts-spark-benchmark")
    parser.add_argument("--group-prefix", default="paytanja-spark-benchmark", help="Prefix for the Spark Kafka group")
    parser.add_argument("--checkpoint-dir", required=True, help="Root directory for Spark benchmark checkpoints")
    parser.add_argument("--run-id", required=True, help="Expected run_id in transaction messages")
    parser.add_argument("--watchlist", required=True, help="Path to the frozen campaign watchlist JSON")
    parser.add_argument("--watchlist-sha256", help="Expected SHA-256 of the frozen watchlist")
    parser.add_argument("--trigger", default="3 seconds")
    parser.add_argument("--starting-offsets", default="latest", help="latest, earliest, or a Kafka offset JSON map")
    args = parser.parse_args()

    if re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", args.run_id) is None:
        parser.error(
            "--run-id must start with a lowercase letter or digit and contain at most "
            "64 lowercase letters, digits, hyphens or underscores"
        )
    settings = Settings.from_env()
    transactions_topic = args.transactions_topic or settings.kafka_transactions_topic
    if args.alerts_topic in {transactions_topic, settings.kafka_alerts_topic, "alertes", "alerts-flink-benchmark"}:
        parser.error("--alerts-topic must identify a dedicated Spark benchmark topic")
    settings = replace(
        settings,
        kafka_bootstrap_servers=args.bootstrap_servers or settings.kafka_bootstrap_servers,
        kafka_starting_offsets=args.starting_offsets,
    )
    try:
        rows, watchlist_sha256 = load_watchlist(args.watchlist)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    if args.watchlist_sha256 is not None and args.watchlist_sha256.lower() != watchlist_sha256:
        parser.error("--watchlist-sha256 does not match the watchlist file")

    configure_logging(settings)
    checkpoint = f"{args.checkpoint_dir.rstrip('/')}/spark-benchmark/run-{args.run_id}"
    group_prefix = f"{args.group_prefix}-{args.run_id}"
    logger.info(
        "Spark benchmark run=%s input=%s output=%s group_prefix=%s checkpoint=%s "
        "starting_offsets=%s trigger=%s watchlist_sha256=%s",
        args.run_id, transactions_topic, args.alerts_topic, group_prefix, checkpoint,
        args.starting_offsets, args.trigger, watchlist_sha256,
    )

    spark = build_session(settings, "paytanja-spark-benchmark")
    try:
        watchlist = spark.createDataFrame(rows, "merchant_id STRING, reason STRING")
        raw = kafka_source(
            spark, settings, transactions_topic, group_prefix,
            fail_on_data_loss=True, use_group_prefix=True,
        )
        transactions = detection_frame(parse_transactions(raw, benchmark_run_id=args.run_id))
        alerts = risky_merchant_alerts(transactions, watchlist, settings, passthrough=BENCHMARK_METADATA)
        query = (
            benchmark_payload(alerts).writeStream.queryName(f"spark-benchmark-{args.run_id}")
            .format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
            .option("topic", args.alerts_topic)
            .option("kafka.acks", "all")
            .option("checkpointLocation", checkpoint)
            .outputMode("append")
            .trigger(processingTime=args.trigger)
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
