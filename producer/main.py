"""Kafka producer for the transactions topic. The message key is card_id."""

from __future__ import annotations

import json
import logging
import random
import signal
import time
from collections.abc import Callable

from config.logging import configure_logging
from config.settings import Settings
from producer.generator import REQUIRED_FIELDS, build_catalog, next_batch

logger = logging.getLogger(__name__)
_running = True


def _stop(_signum, _frame) -> None:
    global _running
    _running = False
    logger.info("Stopping producer")


def _producer(settings: Settings):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=[
            server.strip() for server in settings.kafka_bootstrap_servers.split(",") if server.strip()
        ],
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=50,
    )


def main(
    *,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    settings = Settings.from_env()
    configure_logging(settings)
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    cards, merchants, risky_ids = build_catalog(settings)
    rng = random.Random()
    producer = _producer(settings)
    logger.info(
        "Publishing to %s at a target of %s transactions/s",
        settings.kafka_transactions_topic,
        settings.producer_rate,
    )

    rate = settings.producer_rate
    interval = 1.0 / rate if rate > 0 else 0.0
    next_send_at = clock()
    sequence = 0
    queued_count = 0
    while _running:
        sequence += 1
        batch = next_batch(
            rng,
            sequence,
            cards,
            merchants,
            risky_ids,
            settings.producer_inject_every,
        )
        for transaction in batch:
            missing = [field for field in REQUIRED_FIELDS if field not in transaction]
            if missing:
                raise RuntimeError(f"Generator emitted a contract gap: {missing}")
            if interval:
                delay = next_send_at - clock()
                if delay > 0:
                    sleep(delay)
                # Count send time toward the interval and avoid catch-up bursts after a stall.
                next_send_at = clock() + interval
            producer.send(
                settings.kafka_transactions_topic,
                key=transaction["card_id"],
                value=transaction,
            )
            queued_count += 1
            if transaction["fraude_injectee"]:
                logger.info(
                    "Planted evaluation event card=%s amount=%s city=%s",
                    transaction["card_id"],
                    transaction["amount"],
                    transaction["city"],
                )
        if sequence % 20 == 0:
            producer.flush()
            logger.info("Queued %s transactions", queued_count)

    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()
