"""Batch DataFrame tests of the four production Spark fraud rules."""

from datetime import UTC, datetime, timedelta
import json
import os
from unittest.mock import patch

import pytest

from config.settings import Settings
from producer.generator import CITIES
from streaming.geo import haversine_km
from streaming.rules.amount import unusual_amount_alerts
from streaming.rules.burst import burst_alerts
from streaming.rules.merchant import risky_merchant_alerts
from streaming.rules.travel import impossible_travel_alerts

START = datetime(2026, 12, 1, 10, tzinfo=UTC)
COORDINATES = {city["city"]: (city["latitude"], city["longitude"]) for city in CITIES}
TRANSACTION_SCHEMA = (
    "transaction_id STRING, card_id STRING, merchant_id STRING, amount DOUBLE, "
    "currency STRING, city STRING, latitude DOUBLE, longitude DOUBLE, event_timestamp TIMESTAMP"
)
GOLD_SCHEMA = "card_id STRING, average_amount DOUBLE"
WATCHLIST_SCHEMA = "merchant_id STRING, reason STRING"
ALERT_KEYS = ("transaction_id", "card_id", "rule")
SIX_EVENTS = (0, 5, 10, 15, 20, 25)


class KnownBoundaryMismatch(AssertionError):
    """A previously reproduced boundary defect, distinct from unexpected failures."""


@pytest.fixture(scope="module")
def settings():
    with patch.dict(os.environ, {}, clear=True):
        return Settings.from_env()


def transaction(
    transaction_id, *, card_id="card-a", merchant_id="m-normal", amount=100.0, city="Paris", offset=0
):
    return (
        transaction_id, card_id, merchant_id, amount, "EUR", city,
        *COORDINATES[city], START + timedelta(seconds=offset),
    )


def alert_keys(alerts):
    return sorted((row.transaction_id, row.card_id, row.rule) for row in alerts.collect())


@pytest.mark.parametrize(
    ("amount", "historical_rows", "has_alert"),
    [
        pytest.param(1_100.0, [("card-a", 100.0)], True, id="above-ten-times"),
        pytest.param(900.0, [("card-a", 100.0)], False, id="below-ten-times"),
        pytest.param(1_000.0, [("card-a", 100.0)], False, id="equal-to-ten-times"),
        pytest.param(1_000.01, [("card-a", 100.0)], True, id="one-cent-above"),
        pytest.param(1_100.0, [("card-b", 100.0)], False, id="missing-card"),
        pytest.param(1_100.0, [("card-a", None)], False, id="null-average"),
        pytest.param(1_100.0, [("card-a", 0.0)], False, id="zero-average"),
    ],
)
def test_unusual_amount_threshold_and_missing_history(spark, settings, amount, historical_rows, has_alert):
    transactions = spark.createDataFrame([transaction("txn-amount", amount=amount)], TRANSACTION_SCHEMA)
    gold = spark.createDataFrame(historical_rows, GOLD_SCHEMA)
    alerts = unusual_amount_alerts(transactions, gold, settings)

    expected = [("txn-amount", "card-a", "unusual_amount")] if has_alert else []
    assert alert_keys(alerts) == expected


def test_unusual_amount_joins_the_average_for_each_card(spark, settings):
    transactions = spark.createDataFrame(
        [
            transaction("txn-a", card_id="card-a", amount=1_100.0),
            transaction("txn-b-below", card_id="card-b", amount=1_100.0),
            transaction("txn-b-above", card_id="card-b", amount=2_100.0),
            transaction("txn-no-history", card_id="card-c", amount=2_100.0),
        ],
        TRANSACTION_SCHEMA,
    )
    gold = spark.createDataFrame([("card-a", 100.0), ("card-b", 200.0)], GOLD_SCHEMA)
    alerts = unusual_amount_alerts(transactions, gold, settings)

    assert alert_keys(alerts) == [
        ("txn-a", "card-a", "unusual_amount"),
        ("txn-b-above", "card-b", "unusual_amount"),
    ]


def burst_transactions(spark, card_offsets):
    events = [
        transaction(f"{card_id}-{index}", card_id=card_id, offset=seconds)
        for card_id, offsets in card_offsets
        for index, seconds in enumerate(offsets, 1)
    ]
    return spark.createDataFrame(events, TRANSACTION_SCHEMA)


@pytest.mark.parametrize(
    ("card_offsets", "expected_count"),
    [
        pytest.param([("card-a", SIX_EVENTS)], 6, id="six-in-one-window"),
        pytest.param([("card-a", (0, 5, 10, 15, 20))], 0, id="exactly-five"),
        pytest.param([("card-a", (0, 5, 60, 65, 120, 125))], 0, id="spread-across-three-minutes"),
        pytest.param([("card-a", (0, 5, 10)), ("card-b", (15, 20, 25))], 0, id="three-per-card"),
        pytest.param(
            [("card-a", SIX_EVENTS), ("card-b", (0, 5, 10, 15, 20)), ("card-c", (0, 5))],
            6,
            id="only-one-card-exceeds-threshold",
        ),
    ],
)
def test_transaction_burst_counts_within_each_card_window(spark, settings, card_offsets, expected_count):
    alerts = burst_alerts(burst_transactions(spark, card_offsets), settings)
    expected = [(f"card-a-{index}", "card-a", "transaction_burst") for index in range(1, expected_count + 1)]

    assert alert_keys(alerts) == expected


@pytest.mark.xfail(
    strict=True,
    raises=KnownBoundaryMismatch,
    reason="The fixed one-minute windows split these six events into groups of two and four.",
)
def test_transaction_burst_within_60_seconds_across_minute_boundary(spark, settings):
    transactions = burst_transactions(spark, [("card-a", (50, 55, 60, 65, 70, 75))])
    observed = alert_keys(burst_alerts(transactions, settings))
    expected = [(f"card-a-{index}", "card-a", "transaction_burst") for index in range(1, 7)]

    if not observed:
        raise KnownBoundaryMismatch("Expected 6 transaction alerts for 6 events in 25 s; Spark returned 0.")
    assert observed == expected


def travel_transactions(spark, origin, destination, gap_seconds, later_card="card-a"):
    return spark.createDataFrame(
        [
            transaction("txn-later", card_id=later_card, city=destination, offset=gap_seconds),
            transaction("txn-earlier", city=origin),
        ],
        TRANSACTION_SCHEMA,
    )


@pytest.mark.parametrize(
    ("origin", "destination", "gap_seconds", "later_card", "has_alert"),
    [
        pytest.param("Paris", "Marseille", 480, "card-a", True, id="paris-marseille-eight-minutes"),
        pytest.param("Paris", "Marseille", 3_600, "card-a", False, id="sixty-minutes"),
        pytest.param("Paris", "Lyon", 480, "card-a", True, id="paris-lyon-eight-minutes"),
        pytest.param("Paris", "Paris", 480, "card-a", False, id="same-city"),
        pytest.param("Paris", "Marseille", 480, "card-b", False, id="different-cards"),
        pytest.param("Paris", "Marseille", 0, "card-a", False, id="same-timestamp"),
        pytest.param("Paris", "Marseille", 1_799, "card-a", True, id="one-second-below-thirty-minutes"),
        pytest.param("Paris", "Marseille", 1_801, "card-a", False, id="one-second-above-thirty-minutes"),
    ],
)
def test_impossible_travel_time_card_and_distance(
    spark, settings, origin, destination, gap_seconds, later_card, has_alert
):
    transactions = travel_transactions(spark, origin, destination, gap_seconds, later_card)
    alerts = impossible_travel_alerts(transactions, settings).select(*ALERT_KEYS, "details").collect()

    if not has_alert:
        assert alerts == []
        return

    (alert,) = alerts
    assert (alert.transaction_id, alert.card_id, alert.rule) == ("txn-later", later_card, "impossible_travel")
    details = json.loads(alert.details)
    assert (details["from_city"], details["to_city"]) == (origin, destination)
    distance = haversine_km(*COORDINATES[origin], *COORDINATES[destination])
    assert distance > 300
    assert details["distance_km"] == pytest.approx(distance, abs=0.05)


def test_impossible_travel_below_300_km(spark, settings):
    origin, destination = "Lyon", "Marseille"
    assert 0 < haversine_km(*COORDINATES[origin], *COORDINATES[destination]) < 300

    transactions = travel_transactions(spark, origin, destination, 480)
    assert alert_keys(impossible_travel_alerts(transactions, settings)) == []


@pytest.mark.xfail(
    strict=True,
    raises=KnownBoundaryMismatch,
    reason="The Spark self-join accepts exactly 30 minutes because its upper bound uses <=.",
)
def test_impossible_travel_requires_strictly_less_than_30_minutes(spark, settings):
    transactions = travel_transactions(spark, "Paris", "Marseille", 1_800)
    observed = alert_keys(impossible_travel_alerts(transactions, settings))

    if observed == [("txn-later", "card-a", "impossible_travel")]:
        raise KnownBoundaryMismatch("Expected 0 alerts at exactly 30 min; Spark alerted on txn-later.")
    assert observed == []


@pytest.mark.parametrize(
    ("merchant_id", "watchlist_rows", "has_alert"),
    [
        pytest.param("m-risk-test", [("m-risk-test", "manual review")], True, id="listed"),
        pytest.param("m-normal", [("m-risk-test", "manual review")], False, id="unlisted"),
        pytest.param("m-risk-test", [], False, id="empty-watchlist"),
    ],
)
def test_risky_merchant_watchlist_membership(spark, settings, merchant_id, watchlist_rows, has_alert):
    transactions = spark.createDataFrame([transaction("txn-merchant", merchant_id=merchant_id)], TRANSACTION_SCHEMA)
    watchlist = spark.createDataFrame(watchlist_rows, WATCHLIST_SCHEMA)
    alerts = risky_merchant_alerts(transactions, watchlist, settings)

    expected = [("txn-merchant", "card-a", "risky_merchant")] if has_alert else []
    assert alert_keys(alerts) == expected


def test_risky_merchant_flags_only_matches_and_preserves_reason_and_score(spark, settings):
    transactions = spark.createDataFrame(
        [
            transaction("txn-risk-a", merchant_id="m-risk-a"),
            transaction("txn-normal", merchant_id="m-normal"),
            transaction("txn-risk-b", card_id="card-b", merchant_id="m-risk-b"),
        ],
        TRANSACTION_SCHEMA,
    )
    watchlist = spark.createDataFrame(
        [("m-risk-a", "manual review"), ("m-risk-b", "high chargeback")], WATCHLIST_SCHEMA
    )
    alerts = risky_merchant_alerts(transactions, watchlist, settings).select(
        *ALERT_KEYS, "fraud_score", "details"
    ).collect()

    assert sorted((row.transaction_id, row.card_id, row.rule) for row in alerts) == [
        ("txn-risk-a", "card-a", "risky_merchant"),
        ("txn-risk-b", "card-b", "risky_merchant"),
    ]
    expected_details = {
        "txn-risk-a": {"merchant_id": "m-risk-a", "reason": "manual review"},
        "txn-risk-b": {"merchant_id": "m-risk-b", "reason": "high chargeback"},
    }
    for row in alerts:
        assert row.fraud_score == pytest.approx(0.7)
        assert json.loads(row.details) == expected_details[row.transaction_id]
