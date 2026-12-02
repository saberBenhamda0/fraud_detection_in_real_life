"""Synthetic PayTanja transactions, including planted scenarios for evaluation."""

from __future__ import annotations

import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from config.settings import Settings

CITIES = (
    {"city": "Paris", "latitude": 48.8566, "longitude": 2.3522},
    {"city": "Lyon", "latitude": 45.7640, "longitude": 4.8357},
    {"city": "Marseille", "latitude": 43.2965, "longitude": 5.3698},
    {"city": "Lille", "latitude": 50.6292, "longitude": 3.0573},
    {"city": "Toulouse", "latitude": 43.6047, "longitude": 1.4442},
    {"city": "Bordeaux", "latitude": 44.8378, "longitude": -0.5792},
)

REQUIRED_FIELDS = (
    "transaction_id",
    "card_id",
    "merchant_id",
    "amount",
    "currency",
    "city",
    "latitude",
    "longitude",
    "event_timestamp",
    "fraude_injectee",
)


def utc_iso(moment: datetime | None = None) -> str:
    value = moment or datetime.now(timezone.utc)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_risky_merchant_ids(path: str) -> list[str]:
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    return [item["merchant_id"] for item in payload]


def card_ids(count: int) -> list[str]:
    return [f"card-{index:04d}" for index in range(1, count + 1)]


def normal_merchant_ids() -> list[str]:
    return [f"m-{index:04d}" for index in range(1, 101)]


def home_city(card_id: str) -> dict:
    card_number = int(card_id.removeprefix("card-"))
    return CITIES[card_number % len(CITIES)]


def _base(
    rng: random.Random,
    card_id: str,
    merchants: list[str],
    when: datetime | None = None,
    *,
    city: dict | None = None,
) -> dict:
    if city is None:
        city = home_city(card_id)
    amount = max(1.0, min(400.0, round(rng.lognormvariate(3.4, 0.45), 2)))
    return {
        "transaction_id": str(uuid.uuid4()),
        "card_id": card_id,
        "merchant_id": rng.choice(merchants),
        "amount": amount,
        "currency": "EUR",
        "city": city["city"],
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "event_timestamp": utc_iso(when),
        "fraude_injectee": False,
    }


def normal_transaction(rng: random.Random, card_id: str, merchants: list[str]) -> dict:
    return _base(rng, card_id, merchants)


def high_amount_transaction(rng: random.Random, cards: list[str], merchants: list[str]) -> dict:
    transaction = _base(rng, rng.choice(cards), merchants)
    transaction["amount"] = round(rng.uniform(4000, 9000), 2)
    transaction["fraude_injectee"] = True
    return transaction


def burst_transactions(rng: random.Random, cards: list[str], merchants: list[str], size: int = 6) -> list[dict]:
    card_id = rng.choice(cards)
    start = datetime.now(timezone.utc)
    planted = []
    for offset in range(size):
        transaction = _base(rng, card_id, merchants, start + timedelta(seconds=offset * 5))
        transaction["fraude_injectee"] = True
        planted.append(transaction)
    return planted


def impossible_travel_transactions(rng: random.Random, cards: list[str], merchants: list[str]) -> list[dict]:
    card_id = rng.choice(cards)
    start = datetime.now(timezone.utc)
    paris, marseille = CITIES[0], CITIES[2]
    first = _base(rng, card_id, merchants, start, city=paris)
    second = _base(rng, card_id, merchants, start + timedelta(minutes=8), city=marseille)
    for transaction in (first, second):
        transaction["fraude_injectee"] = True
    return [first, second]


def risky_merchant_transaction(rng: random.Random, cards: list[str], risky_ids: list[str]) -> dict:
    transaction = _base(rng, rng.choice(cards), risky_ids)
    transaction["fraude_injectee"] = True
    return transaction


def next_batch(
    rng: random.Random,
    sequence: int,
    cards: list[str],
    merchants: list[str],
    risky_ids: list[str],
    inject_every: int,
) -> list[dict]:
    """Return one normal transaction or a planted scenario for a one-based batch sequence."""
    if inject_every > 0 and sequence % inject_every == 0:
        kind = (sequence // inject_every) % 4
        if kind == 0:
            return [high_amount_transaction(rng, cards, merchants)]
        if kind == 1:
            return burst_transactions(rng, cards, merchants)
        if kind == 2:
            return impossible_travel_transactions(rng, cards, merchants)
        return [risky_merchant_transaction(rng, cards, risky_ids)]
    # Injected batches occupy a sequence number without advancing the normal rotation.
    injected_batches = sequence // inject_every if inject_every > 0 else 0
    normal_index = sequence - 1 - injected_batches
    return [normal_transaction(rng, cards[normal_index % len(cards)], merchants)]


def build_catalog(settings: Settings) -> tuple[list[str], list[str], list[str]]:
    return (
        card_ids(settings.producer_card_count),
        normal_merchant_ids(),
        load_risky_merchant_ids(settings.watchlist_path),
    )
