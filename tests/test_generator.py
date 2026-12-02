"""Unit tests for the transaction catalog and planted evaluation scenarios."""

from collections import Counter
from datetime import datetime, timedelta
import json
import os
from random import Random
from unittest.mock import patch

import pytest

from config.settings import REPO_ROOT, Settings
from producer.generator import CITIES, REQUIRED_FIELDS, build_catalog, home_city, next_batch
from streaming.geo import haversine_km

EXPECTED_CITIES = {
    "Paris": (48.8566, 2.3522),
    "Lyon": (45.7640, 4.8357),
    "Marseille": (43.2965, 5.3698),
    "Lille": (50.6292, 3.0573),
    "Toulouse": (43.6047, 1.4442),
    "Bordeaux": (44.8378, -0.5792),
}


@pytest.fixture(scope="module")
def default_settings():
    with patch.dict(os.environ, {}, clear=True):
        return Settings.from_env()


@pytest.fixture(scope="module")
def catalog(default_settings):
    return build_catalog(default_settings)


@pytest.fixture(scope="module")
def normal_transactions(catalog):
    rng = Random(42)
    return [
        next_batch(rng, sequence, *catalog, inject_every=0)[0]
        for sequence in range(1, 10_001)
    ]


@pytest.fixture(scope="module")
def planted_scenarios(catalog):
    return {
        name: next_batch(Random(42), sequence, *catalog, inject_every=40)
        for name, sequence in (
            ("transaction_burst", 40),
            ("impossible_travel", 80),
            ("risky_merchant", 120),
            ("unusual_amount", 160),
        )
    }


def test_default_producer_rate(default_settings):
    assert default_settings.producer_rate == 20


def test_sizes(catalog, normal_transactions):
    cards, merchants, risky_merchants = catalog
    assert len(cards) == len(set(cards)) == 500
    assert {transaction["card_id"] for transaction in normal_transactions} == set(cards)
    assert tuple(city["city"] for city in CITIES) == tuple(EXPECTED_CITIES)
    assert len(merchants) == len(set(merchants)) == 100
    assert merchants == [f"m-{index:04d}" for index in range(1, 101)]
    assert len(risky_merchants) == len(set(risky_merchants)) == 3
    assert set(risky_merchants) == {"m-risk-01", "m-risk-02", "m-risk-03"}
    assert set(merchants).isdisjoint(risky_merchants)


def test_one_city_per_card(normal_transactions):
    assert home_city("card-0001")["city"] == "Lyon"
    assert home_city("card-0006")["city"] == "Paris"

    city_by_card = {}
    for transaction in normal_transactions:
        card_id = transaction["card_id"]
        city = transaction["city"]
        assert city == city_by_card.setdefault(card_id, city)
        assert city == home_city(card_id)["city"]
        assert (transaction["latitude"], transaction["longitude"]) == EXPECTED_CITIES[city]


def test_normal_transactions_follow_the_schema(catalog, normal_transactions):
    _, merchants, risky_merchants = catalog
    schema_path = REPO_ROOT / "schemas" / "transaction.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    allowed_merchants = set(merchants)
    risky_ids = set(risky_merchants)
    required_fields = set(REQUIRED_FIELDS)
    assert len(REQUIRED_FIELDS) == 10
    assert required_fields == set(schema["required"])
    for transaction in normal_transactions:
        assert required_fields <= transaction.keys()
        assert transaction["fraude_injectee"] is False
        assert transaction["merchant_id"] in allowed_merchants
        assert transaction["merchant_id"] not in risky_ids


def test_normal_transaction_ids_are_unique(normal_transactions):
    # The seed controls the generator's random choices, not UUIDs or wall time.
    assert len({transaction["transaction_id"] for transaction in normal_transactions}) == 10_000


def test_round_robin_repeats_the_catalog_in_order(catalog, normal_transactions):
    cards, _, _ = catalog
    assert [transaction["card_id"] for transaction in normal_transactions] == cards * 20


def test_planted_batches_do_not_advance_the_normal_rotation(catalog):
    rng = Random(42)
    cards, _, _ = catalog
    normal_cards = []
    injected_count = 0
    for sequence in range(1, 1_101):
        for transaction in next_batch(rng, sequence, *catalog, inject_every=40):
            if transaction["fraude_injectee"]:
                injected_count += 1
            else:
                normal_cards.append(transaction["card_id"])

    assert len(normal_cards) == 1_073
    assert injected_count == 69
    assert normal_cards == (cards * 3)[:len(normal_cards)]


def test_no_natural_burst_at_20_per_second(normal_transactions):
    """Positions model a 60 s window at 20 transactions/s without measuring time."""
    window_size = 1_200
    card_ids = [transaction["card_id"] for transaction in normal_transactions]
    counts = Counter(card_ids[:window_size])
    peak = max(counts.values())
    for outgoing, incoming in zip(card_ids, card_ids[window_size:]):
        counts[outgoing] -= 1
        counts[incoming] += 1
        peak = max(peak, counts[incoming])

    assert peak == 3


def test_planted_burst_is_one_card_one_city(planted_scenarios):
    burst = planted_scenarios["transaction_burst"]
    assert len(burst) > 5
    assert len({transaction["card_id"] for transaction in burst}) == 1
    city = burst[0]["city"]
    assert {
        (transaction["city"], transaction["latitude"], transaction["longitude"])
        for transaction in burst
    } == {(city, *EXPECTED_CITIES[city])}
    timestamps = [datetime.fromisoformat(transaction["event_timestamp"]) for transaction in burst]
    assert timedelta(0) < max(timestamps) - min(timestamps) < timedelta(seconds=60)


def test_planted_travel_is_over_300_km(planted_scenarios):
    first, second = planted_scenarios["impossible_travel"]
    assert first["card_id"] == second["card_id"]
    assert (first["city"], second["city"]) == ("Paris", "Marseille")
    origin = first["latitude"], first["longitude"]
    destination = second["latitude"], second["longitude"]
    assert origin == EXPECTED_CITIES["Paris"]
    assert destination == EXPECTED_CITIES["Marseille"]
    duration = datetime.fromisoformat(second["event_timestamp"]) - datetime.fromisoformat(
        first["event_timestamp"]
    )
    assert duration == timedelta(minutes=8)
    assert haversine_km(*origin, *destination) > 300


def test_planted_unusual_amount_uses_the_cards_city(planted_scenarios):
    (transaction,) = planted_scenarios["unusual_amount"]
    assert 4_000 <= transaction["amount"] <= 9_000
    assert transaction["city"] == home_city(transaction["card_id"])["city"]


def test_planted_risky_merchant_is_from_the_watchlist(catalog, planted_scenarios):
    _, _, risky_merchants = catalog
    (transaction,) = planted_scenarios["risky_merchant"]
    assert transaction["merchant_id"] in risky_merchants


@pytest.mark.parametrize(
    "scenario", ["transaction_burst", "impossible_travel", "unusual_amount", "risky_merchant"]
)
def test_planted_scenario_keeps_required_fields_and_label(planted_scenarios, scenario):
    transactions = planted_scenarios[scenario]
    assert transactions
    for transaction in transactions:
        assert set(REQUIRED_FIELDS) <= transaction.keys()
        assert transaction["fraude_injectee"] is True
