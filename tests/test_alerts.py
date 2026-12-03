"""Alert contracts and evaluation-label independence on local Spark DataFrames."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial, reduce
import json
from math import isfinite
import os
from typing import Callable
from unittest.mock import patch
from uuid import UUID

import pytest
from pyspark.sql import functions as F

from config.settings import REPO_ROOT, Settings
from producer.generator import CITIES
from streaming.rules.amount import unusual_amount_alerts
from streaming.rules.burst import burst_alerts
from streaming.rules.merchant import risky_merchant_alerts
from streaming.rules.travel import impossible_travel_alerts
from streaming.sinks import _alert_payload
from streaming.spark_parse import detection_frame, parse_transactions

START = datetime(2026, 12, 1, 10, tzinfo=UTC)
COORDINATES = {city["city"]: (city["latitude"], city["longitude"]) for city in CITIES}
TRANSACTION_COLUMNS = {
    "transaction_id": "string",
    "card_id": "string",
    "merchant_id": "string",
    "amount": "double",
    "currency": "string",
    "city": "string",
    "latitude": "double",
    "longitude": "double",
    "event_timestamp": "timestamp",
}
ALERT_COLUMNS = {
    "alert_id": "string",
    "transaction_id": "string",
    "card_id": "string",
    "rule": "string",
    "fraud_score": "double",
    "detected_at": "timestamp",
    "event_timestamp": "timestamp",
    "details": "string",
}
TRANSACTION_SCHEMA = ", ".join(f"{name} {kind}" for name, kind in TRANSACTION_COLUMNS.items())
ALERT_SCHEMA = ", ".join(f"{name} {kind}" for name, kind in ALERT_COLUMNS.items())
LABEL_NAMES = ("evaluation_label", "fraude_injectee", "fraud_injected")


@dataclass(frozen=True)
class ExpectedAlert:
    card_id: str
    score: float
    event_offset: int
    details: dict


@dataclass(frozen=True)
class Scenario:
    rule_name: str
    rule: Callable
    positives: list[dict]
    negatives: list[dict]
    expected: dict[str, ExpectedAlert]


def event(transaction_id, *, card="card-a", merchant="m-normal", amount=100.0, city="Paris", offset=0):
    latitude, longitude = COORDINATES[city]
    return {
        "transaction_id": transaction_id,
        "card_id": card,
        "merchant_id": merchant,
        "amount": amount,
        "currency": "EUR",
        "city": city,
        "latitude": latitude,
        "longitude": longitude,
        "event_timestamp": START + timedelta(seconds=offset),
    }


SCENARIOS = (
    Scenario(
        "unusual_amount", unusual_amount_alerts,
        [event("amount-above", amount=1_100.0, offset=5), event("amount-capped", amount=2_500.0, offset=10)],
        [event("amount-normal", amount=1_000.0, offset=15)],
        {
            "amount-above": ExpectedAlert(
                "card-a", 0.88, 5, {"amount": 1_100.0, "average_amount": 100.0, "multiplier": 10.0}
            ),
            "amount-capped": ExpectedAlert(
                "card-a", 1.0, 10, {"amount": 2_500.0, "average_amount": 100.0, "multiplier": 10.0}
            ),
        },
    ),
    Scenario(
        "transaction_burst", burst_alerts,
        [event(f"burst-{n}", offset=5 * n) for n in range(6)],
        [event(f"burst-normal-{n}", card="card-b", offset=5 * n) for n in range(5)],
        {
            f"burst-{n}": ExpectedAlert("card-a", 0.6, 60, {"transaction_count": 6, "window": "1 minute"})
            for n in range(6)
        },
    ),
    Scenario(
        "impossible_travel", impossible_travel_alerts,
        [
            event("travel-marseille", city="Marseille", offset=480),
            event("travel-paris-a"),
            event("travel-lyon", card="card-b", city="Lyon", offset=480),
            event("travel-paris-b", card="card-b"),
        ],
        [event("travel-normal-first", card="card-c"), event("travel-normal-later", card="card-c", offset=480)],
        {
            "travel-marseille": ExpectedAlert(
                "card-a", 1.0, 480,
                {"from_city": "Paris", "to_city": "Marseille", "distance_km": 660.5, "delta_minutes": 8.0},
            ),
            "travel-lyon": ExpectedAlert(
                "card-b", 0.65249822, 480,
                {"from_city": "Paris", "to_city": "Lyon", "distance_km": 391.5, "delta_minutes": 8.0},
            ),
        },
    ),
    Scenario(
        "risky_merchant", risky_merchant_alerts,
        [event("merchant-listed", merchant="m-risk-test", offset=5)],
        [event("merchant-unlisted", offset=10)],
        {
            "merchant-listed": ExpectedAlert(
                "card-a", 0.7, 5, {"merchant_id": "m-risk-test", "reason": "manual review"}
            ),
        },
    ),
)


@pytest.fixture(scope="module", params=SCENARIOS, ids=lambda case: case.rule_name)
def scenario(request, spark):
    case = request.param
    with patch.dict(os.environ, {}, clear=True):
        settings = Settings.from_env()
    references = {}
    if case.rule is unusual_amount_alerts:
        references["gold"] = spark.createDataFrame([("card-a", 100.0)], "card_id STRING, average_amount DOUBLE")
    if case.rule is risky_merchant_alerts:
        references["watchlist"] = spark.createDataFrame(
            [("m-risk-test", "manual review")], "merchant_id STRING, reason STRING"
        )
    return case, partial(case.rule, settings=settings, **references)


def epoch_millis(offset):
    return int((START + timedelta(seconds=offset)).timestamp() * 1_000)


def test_spark_alert_contract(spark, scenario):
    case, detect = scenario
    transactions = spark.createDataFrame(case.positives, TRANSACTION_SCHEMA)
    alerts = detect(transactions)

    assert dict(alerts.dtypes) == ALERT_COLUMNS
    rows = alerts.withColumn("event_millis", F.unix_millis("event_timestamp")).collect()
    assert Counter(row.transaction_id for row in rows) == Counter(case.expected.keys())
    assert len({UUID(row.alert_id) for row in rows}) == len(rows)

    for row in rows:
        expected = case.expected[row.transaction_id]
        assert all(value.strip() for value in (row.alert_id, row.transaction_id, row.card_id))
        assert row.card_id == expected.card_id
        assert row.rule == case.rule_name
        assert isfinite(row.fraud_score) and 0.0 <= row.fraud_score <= 1.0
        assert row.fraud_score == pytest.approx(expected.score)
        assert isinstance(row.detected_at, datetime)
        assert isinstance(row.event_timestamp, datetime)
        assert row.event_millis == epoch_millis(expected.event_offset)
        assert json.loads(row.details) == expected.details


def test_negative_scenario_returns_empty_alert_schema(spark, scenario):
    case, detect = scenario
    alerts = detect(spark.createDataFrame(case.negatives, TRANSACTION_SCHEMA))

    assert dict(alerts.dtypes) == ALERT_COLUMNS
    assert alerts.collect() == []


def test_alert_decisions_are_independent_of_evaluation_labels(spark, scenario):
    case, detect = scenario
    events = case.positives + case.negatives
    base = spark.createDataFrame(events, TRANSACTION_SCHEMA)
    alternating = F.col("transaction_id").isin(*[row["transaction_id"] for row in events[::2]])
    variants = {
        "absent": base,
        "true": base.withColumns({name: F.lit(True) for name in LABEL_NAMES}),
        "false": base.withColumns({name: F.lit(False) for name in LABEL_NAMES}),
        "null": base.withColumns({name: F.lit(None).cast("boolean") for name in LABEL_NAMES}),
        "mixed": base.withColumns({
            "evaluation_label": alternating,
            "fraude_injectee": ~alternating,
            "fraud_injected": alternating,
        }),
    }

    frames = [
        detect(transactions).select(
            F.lit(name).alias("variant"),
            "transaction_id", "card_id", "rule", "fraud_score",
            F.unix_millis("event_timestamp").alias("event_millis"),
            "details",
        )
        for name, transactions in variants.items()
    ]
    decisions = defaultdict(Counter)
    for row in reduce(lambda left, right: left.unionByName(right), frames).collect():
        details = json.dumps(json.loads(row.details), sort_keys=True)
        decision = (row.transaction_id, row.card_id, row.rule, row.fraud_score, row.event_millis, details)
        decisions[row.variant][decision] += 1

    # Compare the complete stable output as a multiset, checking the positive and negative inputs together.
    baseline = decisions["absent"]
    baseline_ids = Counter()
    for decision, multiplicity in baseline.items():
        baseline_ids[decision[0]] += multiplicity
    assert baseline_ids == Counter(case.expected.keys())
    for name in variants:
        assert decisions[name] == baseline, name


def test_kafka_transaction_parser_keeps_label_only_for_evaluation(spark):
    variants = {
        "true": ({"fraude_injectee": True}, True),
        "false": ({"fraude_injectee": False}, False),
        "absent": ({}, None),
        "null": ({"fraude_injectee": None}, None),
        "alias-true": ({"fraud_injected": True}, True),
        "alias-false": ({"fraud_injected": False}, False),
    }
    payloads = []
    for name, (labels, _) in variants.items():
        transaction = event(name)
        transaction["event_timestamp"] = START.isoformat().replace("+00:00", "Z")
        payloads.append((json.dumps({**transaction, **labels}).encode("utf-8"),))

    parsed = parse_transactions(spark.createDataFrame(payloads, "value BINARY"))
    actual = {
        row.transaction_id: (row.is_valid, row.evaluation_label)
        for row in parsed.select("transaction_id", "is_valid", "evaluation_label").collect()
    }
    assert actual == {name: (True, expected) for name, (_, expected) in variants.items()}

    detection = detection_frame(parsed)
    assert dict(detection.dtypes) == TRANSACTION_COLUMNS
    rows = detection.withColumn("event_millis", F.unix_millis("event_timestamp")).collect()
    assert Counter(row.transaction_id for row in rows) == Counter(variants.keys())
    for row in rows:
        assert row.event_millis == epoch_millis(0)
        assert {
            key: row[key] for key in TRANSACTION_COLUMNS if key not in {"event_timestamp", "transaction_id"}
        } == {
            key: value for key, value in event(row.transaction_id).items()
            if key not in {"event_timestamp", "transaction_id"}
        }


def test_kafka_alert_serializer_preserves_the_wire_contract(spark):
    alert_id = "5daff3a8-615b-4a58-9e73-47f6fb2ab52b"
    details = json.dumps({"merchant_id": "m-test", "reason": "contr\u00f4le manuel"}, ensure_ascii=False)
    alert = {
        "alert_id": alert_id,
        "transaction_id": "txn-wire",
        "card_id": "card-wire",
        "rule": "risky_merchant",
        "fraud_score": 0.7,
        "detected_at": START + timedelta(seconds=3, milliseconds=123),
        "event_timestamp": START + timedelta(milliseconds=456),
        "details": details,
    }
    payloads = _alert_payload(spark.createDataFrame([alert], ALERT_SCHEMA))
    assert dict(payloads.dtypes) == {"key": "string", "value": "string"}
    (record,) = payloads.collect()
    assert record.key == "card-wire"
    payload = json.loads(record.value)
    schema_path = REPO_ROOT / "schemas/alert.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    assert set(schema["required"]) <= payload.keys()
    assert payload == {
        **alert,
        "detected_at": "2026-12-01T10:00:03.123Z",
        "event_timestamp": "2026-12-01T10:00:00.456Z",
    }
    assert type(payload["fraud_score"]) is float
    assert isfinite(payload["fraud_score"]) and 0.0 <= payload["fraud_score"] <= 1.0
    assert json.loads(payload["details"]) == json.loads(details)
