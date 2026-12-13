"""PayTanja streaming: Kafka transactions to alerts, Iceberg, and Cassandra."""

from __future__ import annotations

import logging
import time

from config.logging import configure_logging
from config.settings import Settings
from storage.cassandra_client import ensure_schema
from storage.iceberg.ddl import apply_iceberg_ddl
from streaming.rules.amount import unusual_amount_alerts
from streaming.rules.burst import burst_alerts
from streaming.rules.merchant import risky_merchant_alerts
from streaming.rules.travel import impossible_travel_alerts
from streaming.session import build_session
from streaming.sinks import parse_alerts, read_watchlist, start_alert_archive, start_alert_query, start_transaction_sink
from streaming.sources import kafka_source
from streaming.spark_benchmark import BenchmarkConfig, start_benchmark_query
from streaming.spark_parse import detection_frame, parse_transactions

logger = logging.getLogger(__name__)


def _wait(queries) -> None:
    try:
        while True:
            for query in queries:
                failure = query.exception()
                if failure is not None:
                    raise failure
                if not query.isActive:
                    raise RuntimeError(f"Streaming query stopped: {query.name}")
            time.sleep(5)
    finally:
        for query in queries:
            try:
                query.stop()
            except Exception:
                logger.exception("Failed to stop query %s", query.name)


def main() -> None:
    settings = Settings.from_env()
    configure_logging(settings)
    spark = build_session(settings, "paytanja-streaming")
    logger.info("Ensuring Iceberg tables in %s", settings.iceberg_warehouse)
    apply_iceberg_ddl(spark, settings)
    logger.info("Ensuring Cassandra schema")
    ensure_schema(settings)

    benchmark = BenchmarkConfig.from_env()

    def transactions(group_id: str):
        # Each query has its own Kafka source and checkpoint.
        return kafka_source(spark, settings, settings.kafka_transactions_topic, group_id)

    def detection(group_id: str):
        return detection_frame(parse_transactions(transactions(group_id)))

    if benchmark is not None and benchmark.only:
        # Fair latency measurement: the benchmark query gets the executor to itself.
        logger.info("BENCHMARK_SPARK_ONLY set: running only the benchmark query")
        queries = [start_benchmark_query(spark, settings, benchmark)]
    else:
        # Batch read, not cache()/persist(). See docs/gold-refresh.md.
        gold = spark.read.table(settings.gold_card_averages_table)
        watchlist = read_watchlist(spark, settings.watchlist_path)

        queries = [
            start_transaction_sink(spark, parse_transactions(transactions("paytanja-transactions")), settings),
            start_alert_query(unusual_amount_alerts(detection("paytanja-rule-amount"), gold, settings), settings, "rule-amount"),
            start_alert_query(burst_alerts(detection("paytanja-rule-burst"), settings), settings, "rule-burst"),
            start_alert_query(
                impossible_travel_alerts(detection("paytanja-rule-travel"), settings),
                settings,
                "rule-travel",
            ),
            start_alert_query(
                risky_merchant_alerts(detection("paytanja-rule-merchant"), watchlist, settings),
                settings,
                "rule-merchant",
            ),
        ]
        alert_raw = kafka_source(spark, settings, settings.kafka_alerts_topic, "paytanja-alerts-archive")
        queries.append(start_alert_archive(spark, parse_alerts(alert_raw), settings))
        if benchmark is not None:
            queries.append(start_benchmark_query(spark, settings, benchmark))
        else:
            logger.info("Benchmark query disabled (BENCHMARK_RUN_ID not set)")

    for query in queries:
        logger.info("Started %s id=%s", query.name, query.id)
    _wait(queries)


if __name__ == "__main__":
    main()