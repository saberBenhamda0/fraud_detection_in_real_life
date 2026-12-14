"""Kafka producer tests using the native constructor and a broker double."""

from collections import deque
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
from unittest.mock import Mock, call, patch

from confluent_kafka import KafkaError, KafkaException, Producer
import pytest

from config.settings import Settings
from producer import main as app
from producer.generator import REQUIRED_FIELDS


class SimulatedClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds

    def sleep(self, seconds):
        assert seconds > 0
        self.sleeps.append(seconds)
        self.advance(seconds)


class BrokerDouble:
    def __init__(self, clock):
        self.clock = clock
        self.stop_after = None
        self.acceptance_times = []
        self.callbacks = deque()
        self.produce = Mock(side_effect=self.accept)
        self.poll = Mock()
        self.flush = Mock(side_effect=self.drain)

    def accept(self, _topic, *, key, value, on_delivery):
        self.acceptance_times.append(self.clock.monotonic())
        self.callbacks.append(on_delivery)
        if len(self.acceptance_times) == self.stop_after:
            app._stop(None, None)

    def complete_delivery(self, error=None):
        self.callbacks.popleft()(error, None)

    def drain(self, _timeout):
        while self.callbacks:
            self.complete_delivery()
        return 0


pytestmark = pytest.mark.usefixtures("card_secret")


@pytest.fixture
def settings():
    with patch.dict(os.environ, {}, clear=True):
        defaults = Settings.from_env()
    return replace(
        defaults,
        kafka_bootstrap_servers=" 127.0.0.1:1, , 127.0.0.1:2 ",
        kafka_transactions_topic="transactions-test",
    )


@pytest.fixture
def configured_producer(monkeypatch, settings):
    constructor = Mock(spec=Producer)
    monkeypatch.setattr(app, "Producer", constructor)
    assert app._producer(settings) is constructor.return_value
    constructor.assert_called_once()
    return constructor.call_args.args[0]


@pytest.fixture
def transaction():
    return {
        "transaction_id": "txn-001",
        "card_id": "card-\u00e9001",
        "merchant_id": "m-0042",
        "amount": 42.5,
        "currency": "EUR",
        "city": "Saint-\u00c9tienne",
        "latitude": 45.44,
        "longitude": 4.39,
        "event_timestamp": "2026-12-01T10:00:00Z",
        "fraude_injectee": True,
    }


@pytest.fixture
def clock():
    return SimulatedClock()


@pytest.fixture
def utc_clock(monkeypatch, clock):
    start = datetime(2026, 12, 6, 10, 0, 0, 125000, tzinfo=timezone.utc)
    now = Mock(side_effect=lambda _timezone: start + timedelta(seconds=clock.monotonic()))
    monkeypatch.setattr(app, "datetime", Mock(now=now))
    return now


@pytest.fixture
def broker(clock):
    return BrokerDouble(clock)


@pytest.fixture
def delivery_error():
    return KafkaError(KafkaError._MSG_TIMED_OUT)


@pytest.fixture
def run_producer(monkeypatch, caplog, settings, broker, clock):
    monkeypatch.setattr(app, "_producer", Mock(return_value=broker))
    monkeypatch.setattr(app, "_running", True)
    monkeypatch.setattr(app, "configure_logging", Mock())
    monkeypatch.setattr(app.signal, "signal", Mock())
    caplog.set_level(logging.INFO, logger=app.__name__)

    def run(*, batch=None, rate=20, inject_every=0):
        configuration = replace(settings, producer_rate=rate, producer_inject_every=inject_every)
        monkeypatch.setattr(app.Settings, "from_env", Mock(return_value=configuration))
        if batch is not None:
            monkeypatch.setattr(app, "next_batch", Mock(side_effect=[batch]))
        app.main(clock=clock.monotonic, sleep=clock.sleep)

    return run


def assert_shutdown_summary(broker, caplog, *, submitted, confirmed, failed, pending):
    broker.flush.assert_called_once_with(5.0)
    records = [
        record for record in caplog.records
        if record.name == app.__name__ and record.msg.startswith("Kafka delivery summary")
    ]
    assert len(records) == 1
    assert records[0].args == (submitted, confirmed, failed, pending)
    assert records[0].levelno == (logging.ERROR if failed or pending else logging.INFO)


def assert_delivery_error_logged(caplog, transaction_id, error):
    assert any(
        record.name == app.__name__
        and record.levelno == logging.ERROR
        and record.args == (transaction_id, error.name(), error.code())
        for record in caplog.records
    )


def test_production_configuration_uses_existing_brokers(configured_producer):
    assert configured_producer == {
        "bootstrap.servers": "127.0.0.1:1,127.0.0.1:2",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
    }


def test_native_producer_accepts_acks_all_with_idempotence(configured_producer):
    producer = Producer({**configured_producer, "log_level": 0})
    assert producer.flush(0) == 0


def test_native_producer_rejects_acks_one_with_idempotence(configured_producer):
    with pytest.raises(KafkaException) as error:
        Producer({**configured_producer, "acks": "1", "log_level": 0})
    assert error.value.args[0].code() == KafkaError._INVALID_ARG


@pytest.mark.parametrize("label", [False, True])
def test_enqueue_preserves_utf8_json_and_waits_for_confirmation(
    settings, transaction, clock, utc_clock, label
):
    message = {**transaction, "fraude_injectee": label}
    producer = Mock(spec=Producer)
    deliveries = app._Deliveries()

    app._enqueue(producer, settings.kafka_transactions_topic, message, deliveries, clock.monotonic, {})

    producer.produce.assert_called_once()
    assert producer.produce.call_args.args == ("transactions-test",)
    arguments = producer.produce.call_args.kwargs
    card = app.pseudonymize_card(message["card_id"])
    assert arguments["key"] == card.encode() != message["card_id"].encode()
    decoded = json.loads(arguments["value"].decode("utf-8"))
    sent_at = "2026-12-06T10:00:00.125000Z"
    assert decoded == {**message, "card_id": card, "sent_at": sent_at}
    assert set(REQUIRED_FIELDS) | {"sent_at"} == set(decoded)
    assert datetime.fromisoformat(decoded["sent_at"]) == datetime(
        2026, 12, 6, 10, 0, 0, 125000, tzinfo=timezone.utc
    )
    utc_clock.assert_called_once_with(timezone.utc)
    assert decoded["transaction_id"] == "txn-001"
    assert decoded["fraude_injectee"] is label
    assert (deliveries.submitted, deliveries.confirmed, deliveries.failed) == (1, 0, 0)

    arguments["on_delivery"](None, None)

    assert (deliveries.submitted, deliveries.confirmed, deliveries.failed) == (1, 1, 0)


def test_transaction_schema_accepts_legacy_required_fields_without_sent_at(transaction):
    schema_path = Path(__file__).resolve().parents[1] / "schemas" / "transaction.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))

    assert set(schema["required"]) == set(REQUIRED_FIELDS) == transaction.keys()
    assert schema["properties"]["sent_at"]["type"] == "string"
    assert schema["properties"]["sent_at"]["format"] == "date-time"


def test_missing_required_field_aborts_before_enqueue(run_producer, broker, caplog, transaction):
    del transaction["fraude_injectee"]
    with pytest.raises(RuntimeError, match="contract gap.*fraude_injectee"):
        run_producer(batch=[transaction])
    broker.produce.assert_not_called()
    broker.poll.assert_not_called()
    assert_shutdown_summary(broker, caplog, submitted=0, confirmed=0, failed=0, pending=0)


def test_successful_callback_and_normal_shutdown(run_producer, broker, caplog, transaction):
    broker.stop_after = 1
    broker.poll.side_effect = lambda _timeout: broker.complete_delivery()
    run_producer(batch=[transaction])

    broker.poll.assert_called_once_with(0)
    assert app.signal.signal.call_args_list == [
        call(app.signal.SIGTERM, app._stop), call(app.signal.SIGINT, app._stop)
    ]
    assert_shutdown_summary(broker, caplog, submitted=1, confirmed=1, failed=0, pending=0)


@pytest.mark.parametrize("phase", ["poll", "flush"])
def test_failed_callback_stops_without_resending(
    run_producer, broker, caplog, transaction, delivery_error, phase
):
    def report_failure(_timeout):
        broker.complete_delivery(delivery_error)
        return 0

    batch = [transaction]
    if phase == "flush":
        broker.stop_after = 1
    else:
        batch.append({**transaction, "transaction_id": "txn-002"})
    getattr(broker, phase).side_effect = report_failure

    with pytest.raises(RuntimeError, match="1 failed transaction deliveries"):
        run_producer(batch=batch)

    broker.produce.assert_called_once()
    broker.poll.assert_called_once_with(0)
    assert_delivery_error_logged(caplog, "txn-001", delivery_error)
    assert_shutdown_summary(broker, caplog, submitted=1, confirmed=0, failed=1, pending=0)


def test_pending_message_after_flush_fails_shutdown(run_producer, broker, caplog, transaction):
    broker.stop_after = 2

    def drain_one(_timeout):
        broker.complete_delivery()
        return len(broker.callbacks)

    broker.flush.side_effect = drain_one
    with pytest.raises(RuntimeError, match="1 unfinished transaction deliveries"):
        run_producer(batch=[transaction, {**transaction, "transaction_id": "txn-002"}])

    assert_shutdown_summary(broker, caplog, submitted=2, confirmed=1, failed=0, pending=1)


def test_temporary_queue_saturation_retries_same_message_and_preserves_cadence(
    run_producer, broker, clock, utc_clock, caplog, transaction
):
    broker.stop_after = 2
    broker.poll.side_effect = clock.advance

    def reject_first_two_attempts(*args, **kwargs):
        if broker.produce.call_count <= 2:
            raise BufferError
        broker.accept(*args, **kwargs)

    broker.produce.side_effect = reject_first_two_attempts
    second = {**transaction, "transaction_id": "txn-002"}
    run_producer(batch=[transaction, second])

    first, second_attempt, third_attempt, next_message = broker.produce.call_args_list
    assert first == second_attempt == third_attempt
    first_value = first.kwargs["value"]
    assert first_value is second_attempt.kwargs["value"] is third_attempt.kwargs["value"]
    assert json.loads(first_value) == {
        **transaction,
        "card_id": app.pseudonymize_card(transaction["card_id"]),
        "sent_at": "2026-12-06T10:00:00.125000Z",
    }
    assert json.loads(next_message.kwargs["value"]) == {
        **second,
        "card_id": app.pseudonymize_card(second["card_id"]),
        "sent_at": "2026-12-06T10:00:00.375000Z",
    }
    assert utc_clock.call_args_list == [call(timezone.utc), call(timezone.utc)]
    assert broker.poll.call_args_list == [call(0.1), call(0.1), call(0), call(0)]
    assert broker.acceptance_times == pytest.approx([0.20, 0.25])
    assert_shutdown_summary(broker, caplog, submitted=2, confirmed=2, failed=0, pending=0)


def test_permanent_queue_saturation_aborts_after_five_attempts(
    run_producer, broker, clock, caplog, transaction
):
    broker.produce.side_effect = [BufferError()] * 5
    broker.poll.side_effect = clock.advance

    with pytest.raises(RuntimeError, match="queue remained full after 5 attempts.*txn-001"):
        run_producer(batch=[transaction])

    attempts = broker.produce.call_args_list
    assert attempts == [attempts[0]] * 5
    assert broker.poll.call_args_list == [call(0.1)] * 4
    assert clock.now == pytest.approx(0.4)
    assert_shutdown_summary(broker, caplog, submitted=0, confirmed=0, failed=0, pending=0)


def test_delivery_failure_during_queue_wait_aborts_retry(
    run_producer, broker, caplog, transaction, delivery_error
):
    def reject_second_attempt(*args, **kwargs):
        if broker.produce.call_count == 2:
            raise BufferError
        broker.accept(*args, **kwargs)

    def fail_during_wait(timeout):
        if timeout > 0:
            broker.complete_delivery(delivery_error)

    broker.produce.side_effect = reject_second_attempt
    broker.poll.side_effect = fail_during_wait
    with pytest.raises(RuntimeError, match="1 failed transaction deliveries"):
        run_producer(batch=[transaction, {**transaction, "transaction_id": "txn-002"}])

    assert broker.produce.call_count == 2
    assert broker.poll.call_args_list == [call(0), call(0.1)]
    assert_delivery_error_logged(caplog, "txn-001", delivery_error)
    assert_shutdown_summary(broker, caplog, submitted=1, confirmed=0, failed=1, pending=0)


def test_unexpected_exception_preserves_error_and_drains_queue(
    run_producer, broker, caplog, transaction
):
    original_error = ValueError("unexpected producer failure")

    def fail_on_second_message(*args, **kwargs):
        if broker.produce.call_count == 2:
            raise original_error
        broker.accept(*args, **kwargs)

    broker.produce.side_effect = fail_on_second_message
    with pytest.raises(ValueError) as failure:
        run_producer(batch=[transaction, {**transaction, "transaction_id": "txn-002"}])

    assert failure.value is original_error
    assert_shutdown_summary(broker, caplog, submitted=1, confirmed=1, failed=0, pending=0)


def test_synchronous_kafka_rejection_reports_transaction_id(run_producer, broker, caplog, transaction):
    rejection = KafkaException(KafkaError(KafkaError._INVALID_ARG))
    broker.produce.side_effect = rejection

    with pytest.raises(RuntimeError, match="rejected transaction_id=txn-001") as failure:
        run_producer(batch=[transaction])

    assert failure.value.__cause__ is rejection
    assert_shutdown_summary(broker, caplog, submitted=0, confirmed=0, failed=0, pending=0)


def test_cadence_counts_each_transaction_in_planted_batch(run_producer, broker, clock, caplog):
    broker.stop_after = 50
    broker.poll.side_effect = lambda _timeout: clock.advance(0.012)

    run_producer(inject_every=40)

    assert broker.acceptance_times == pytest.approx([index * 0.05 for index in range(50)])
    assert sum(
        json.loads(attempt.kwargs["value"])["fraude_injectee"]
        for attempt in broker.produce.call_args_list
    ) == 6
    assert broker.poll.call_args_list == [call(0)] * 50
    assert_shutdown_summary(broker, caplog, submitted=50, confirmed=50, failed=0, pending=0)


def test_slow_send_does_not_trigger_a_catch_up_burst(run_producer, broker, clock, caplog):
    broker.stop_after = 6

    def send_with_delay(*args, **kwargs):
        broker.accept(*args, **kwargs)
        if broker.produce.call_count == 3:
            clock.advance(0.16)

    broker.produce.side_effect = send_with_delay
    run_producer()

    assert broker.acceptance_times == pytest.approx([0, 0.05, 0.10, 0.26, 0.31, 0.36])
    assert_shutdown_summary(broker, caplog, submitted=6, confirmed=6, failed=0, pending=0)


def test_disabled_rate_does_not_sleep(run_producer, broker, clock, caplog):
    broker.stop_after = 3
    run_producer(rate=0)

    assert clock.sleeps == []
    assert broker.poll.call_args_list == [call(0)] * 3
    assert_shutdown_summary(broker, caplog, submitted=3, confirmed=3, failed=0, pending=0)


def test_card_pseudonym(monkeypatch):
    import hmac

    token = app.pseudonymize_card("card-001")
    assert token == hmac.digest(b"a" * 64, b"card-001", "sha256").hex()
    assert token != app.pseudonymize_card("card-002")
    monkeypatch.setenv("CARD_HMAC_KEY", "b" * 64)
    assert token != app.pseudonymize_card("card-001")
    monkeypatch.delenv("CARD_HMAC_KEY")
    with pytest.raises(ValueError, match="CARD_HMAC_KEY"):
        app.pseudonymize_card("card-001")
