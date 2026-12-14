"""Kafka producer for the transactions topic. The message key is card_id."""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from producer.privacy import pseudonymize_card
from config.logging import configure_logging
from config.settings import Settings
from producer.generator import REQUIRED_FIELDS, build_catalog, next_batch

QUEUE_MAX_ATTEMPTS = 5
QUEUE_POLL_TIMEOUT_SECONDS = 0.1
FLUSH_TIMEOUT_SECONDS = 5.0
VALID_PHASES = ("warmup", "measure")

logger = logging.getLogger(__name__)
_running = True


def _benchmark_fields() -> dict:
    """run_id and phase are stamped on every transaction for the Flink/Spark latency benchmark.

    Both are read from the environment (infra/.env). Without BENCHMARK_RUN_ID nothing is added,
    so the producer still works for the plain pipeline.
    """
    run_id = os.environ.get("BENCHMARK_RUN_ID", "").strip()
    if not run_id:
        return {}
    phase = os.environ.get("BENCHMARK_PHASE", "measure").strip()
    if phase not in VALID_PHASES:
        raise RuntimeError(f"BENCHMARK_PHASE must be one of {VALID_PHASES}, got {phase!r}")
    return {"run_id": run_id, "phase": phase}


@dataclass
class _Deliveries:
    submitted: int = 0
    confirmed: int = 0
    failed: int = 0

    def on_delivery(self, transaction_id: str, error: KafkaError | None, _message: Message) -> None:
        if error is None:
            self.confirmed += 1
        else:
            self.failed += 1
            logger.error(
                "Kafka delivery failed transaction_id=%s error=%s code=%s",
                transaction_id,
                error.name(),
                error.code(),
            )

    def raise_if_failed(self) -> None:
        if self.failed:
            raise RuntimeError(f"Kafka reported {self.failed} failed transaction deliveries")


def _stop(_signum, _frame) -> None:
    global _running
    _running = False
    logger.info("Stopping producer")


def _producer(settings: Settings) -> Producer:
    servers = ",".join(
        server.strip() for server in settings.kafka_bootstrap_servers.split(",") if server.strip()
    )
    return Producer({
        "bootstrap.servers": servers,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
    })


def _enqueue(
    producer: Producer,
    topic: str,
    transaction: dict,
    deliveries: _Deliveries,
    clock: Callable[[], float],
    benchmark_fields: dict,
) -> float:
    """Queue a transaction and return the start time of the successful attempt."""
    missing = [field for field in REQUIRED_FIELDS if field not in transaction]
    if missing:
        raise RuntimeError(f"Generator emitted a contract gap: {missing}")

    transaction_id = transaction["transaction_id"]
    card = pseudonymize_card(transaction["card_id"])
    key = card.encode()
    on_delivery = partial(deliveries.on_delivery, transaction_id)

    # Serialize once so time spent waiting for queue space stays in the latency measurement.
    sent_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    value = json.dumps({**transaction, "sent_at": sent_at, **benchmark_fields, "card_id": card}).encode("utf-8")

    for attempt in range(1, QUEUE_MAX_ATTEMPTS + 1):
        started_at = clock()
        try:
            producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
            break
        except BufferError:
            if attempt < QUEUE_MAX_ATTEMPTS:
                producer.poll(QUEUE_POLL_TIMEOUT_SECONDS)
                deliveries.raise_if_failed()
        except KafkaException as error:
            raise RuntimeError(f"Kafka rejected transaction_id={transaction_id} before enqueue") from error
    else:
        raise RuntimeError(
            f"Kafka queue remained full after {QUEUE_MAX_ATTEMPTS} attempts "
            f"for transaction_id={transaction_id}"
        )

    deliveries.submitted += 1
    return started_at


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
    deliveries = _Deliveries()
    producer = _producer(settings)
    benchmark_fields = _benchmark_fields()
    if benchmark_fields:
        logger.info("Benchmark fields on every transaction: %s", benchmark_fields)
    try:
        rate = settings.producer_rate
        logger.info("Publishing to %s at a target of %s transactions/s", settings.kafka_transactions_topic, rate)
        interval = 1.0 / rate if rate > 0 else 0.0
        next_send_at = clock()
        sequence = 0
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
                if interval:
                    delay = next_send_at - clock()
                    if delay > 0:
                        sleep(delay)
                # Pace successful enqueue attempts, including after a queue-full wait.
                next_send_at = _enqueue(
                    producer,
                    settings.kafka_transactions_topic,
                    transaction,
                    deliveries,
                    clock,
                    benchmark_fields,
                ) + interval
                producer.poll(0)
                deliveries.raise_if_failed()
                if transaction["fraude_injectee"]:
                    logger.info(
                        "Planted evaluation event amount=%s city=%s",
                        transaction["amount"],
                        transaction["city"],
                    )
    finally:
        pending = producer.flush(FLUSH_TIMEOUT_SECONDS)
        log_summary = logger.error if pending or deliveries.failed else logger.info
        log_summary(
            "Kafka delivery summary submitted=%d confirmed=%d failed=%d pending=%d",
            deliveries.submitted,
            deliveries.confirmed,
            deliveries.failed,
            pending,
        )

    if pending:
        raise RuntimeError(f"Kafka shutdown left {pending} unfinished transaction deliveries")
    deliveries.raise_if_failed()


if __name__ == "__main__":
    main()