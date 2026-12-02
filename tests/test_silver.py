"""Data quality tests for the production Bronze-to-Silver transformation."""

from datetime import UTC, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from batch.bronze_to_silver import clean_transactions

START = datetime(2026, 12, 1, 10, tzinfo=UTC)
SILVER_TYPES = (
    ("transaction_id", "string"),
    ("card_id", "string"),
    ("merchant_id", "string"),
    ("amount", "double"),
    ("currency", "string"),
    ("city", "string"),
    ("latitude", "double"),
    ("longitude", "double"),
    ("event_timestamp", "timestamp"),
)
BRONZE_TYPES = SILVER_TYPES + (("ingestion_timestamp", "timestamp"), ("evaluation_label", "boolean"))
BRONZE_SCHEMA = ", ".join(f"{name} {kind}" for name, kind in BRONZE_TYPES)


class KnownEvaluationLabelLoss(AssertionError):
    """The reproduced loss of evaluation_label while the business rows survive."""


def transaction(transaction_id, **changes):
    return {
        "transaction_id": transaction_id,
        "card_id": "card-a",
        "merchant_id": "m-0001",
        "amount": 42.5,
        "currency": "EUR",
        "city": "Paris",
        "latitude": 48.8566,
        "longitude": 2.3522,
        "event_timestamp": START,
        "ingestion_timestamp": START + timedelta(seconds=2),
        "evaluation_label": None,
        **changes,
    }


def silver_batch(spark, rows):
    return clean_transactions(spark.createDataFrame(rows, BRONZE_SCHEMA))


def records(frame):
    # Collect timestamps as epoch milliseconds so Python's local time zone has no effect.
    return [
        row.asDict()
        for row in frame.withColumn("event_timestamp", F.unix_millis("event_timestamp")).collect()
    ]


def business_fields(row):
    return {column: row[column] for column, _ in SILVER_TYPES}


def expected_record(row):
    values = business_fields(row)
    values["event_timestamp"] = int(row["event_timestamp"].timestamp() * 1_000)
    return values


def test_valid_transaction_keeps_its_silver_schema_and_values(spark):
    valid = transaction("valid-a")
    silver = silver_batch(spark, [valid])

    assert silver.dtypes == list(SILVER_TYPES)
    assert records(silver) == [expected_record(valid)]


def test_multiple_valid_transactions_are_preserved(spark):
    first = transaction("valid-a")
    second = transaction(
        "valid-b", card_id="card-b", merchant_id="m-0002", amount=0.01, currency="USD", city="Lyon",
        latitude=45.7640, longitude=4.8357, event_timestamp=START + timedelta(milliseconds=250),
    )

    actual = sorted(records(silver_batch(spark, [second, first])), key=lambda row: row["transaction_id"])
    assert actual == [expected_record(first), expected_record(second)]


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        pytest.param(None, [], id="null-id-is-rejected"),
        pytest.param("txn-valid", ["txn-valid"], id="valid-id-is-kept"),
        pytest.param("", [""], id="empty-id-is-kept-by-the-current-silver-filter"),
    ],
)
def test_transaction_identifier_filter(spark, identifier, expected):
    result = silver_batch(spark, [transaction(identifier)])
    assert [row.transaction_id for row in result.select("transaction_id").collect()] == expected


def test_amount_must_be_strictly_positive(spark):
    amounts = [("positive", 12.5), ("tiny", 0.01), ("zero", 0.0), ("negative", -1.0), ("null", None)]
    result = silver_batch(spark, [transaction(name, amount=value) for name, value in amounts])

    assert sorted(row.transaction_id for row in result.select("transaction_id").collect()) == [
        "positive", "tiny",
    ]


@pytest.mark.parametrize(
    ("axis", "values", "kept"),
    [
        pytest.param(
            "latitude",
            [
                ("center", 0.0), ("inside", 45.0), ("low", -90.0), ("high", 90.0),
                ("below", -90.01), ("above", 90.01), ("missing", None),
            ],
            ["center", "high", "inside", "low", "missing"],
            id="latitude",
        ),
        pytest.param(
            "longitude",
            [
                ("center", 0.0), ("inside", 45.0), ("low", -180.0), ("high", 180.0),
                ("below", -180.01), ("above", 180.01), ("missing", None),
            ],
            ["center", "high", "inside", "low", "missing"],
            id="longitude",
        ),
    ],
)
def test_geographic_bounds_and_null_coordinates(spark, axis, values, kept):
    result = silver_batch(spark, [transaction(name, **{axis: value}) for name, value in values])
    actual = sorted((row.transaction_id, row[axis]) for row in result.select("transaction_id", axis).collect())
    coordinates = dict(values)
    assert actual == [(name, coordinates[name]) for name in kept]


def test_deduplication_is_by_transaction_id_and_keeps_distinct_rows_on_one_card(spark):
    repeated = transaction("txn-a")
    distinct = transaction("txn-b", amount=50.0)
    rows = records(silver_batch(spark, [repeated, distinct, repeated.copy(), repeated.copy()]))

    assert sorted(rows, key=lambda row: row["transaction_id"]) == [
        expected_record(repeated),
        expected_record(distinct),
    ]


def test_conflicting_duplicate_keeps_one_of_the_original_rows(spark):
    first = transaction("txn-conflict")
    second = transaction(
        "txn-conflict", amount=99.0, merchant_id="m-0002", event_timestamp=START + timedelta(seconds=7),
    )
    (survivor,) = records(silver_batch(spark, [second, first]))

    # Silver defines no rule for choosing the winner when valid rows conflict.
    assert survivor in (expected_record(first), expected_record(second))


def test_mixed_bronze_batch_keeps_only_the_expected_transactions(spark):
    valid = [
        transaction("mix-a"),
        transaction("mix-b", amount=0.01),
        transaction("mix-c", card_id="card-b", longitude=None),
    ]
    invalid = [
        transaction(None),
        transaction("mix-null-amount", amount=None),
        transaction("mix-negative", amount=-2.0),
        transaction("mix-zero", amount=0.0),
        transaction("mix-bad-latitude", latitude=90.01),
        transaction("mix-bad-longitude", longitude=-180.01),
        transaction("mix-null-card", card_id=None),
        transaction("mix-null-timestamp", event_timestamp=None),
        transaction("mix-a", amount=None),
    ]
    rows = records(silver_batch(spark, [*invalid, *valid, valid[0].copy(), valid[2].copy()]))
    ids = [row["transaction_id"] for row in rows]

    assert len(ids) == len(set(ids)) == 3
    assert sorted(ids) == ["mix-a", "mix-b", "mix-c"]
    assert sorted(rows, key=lambda row: row["transaction_id"]) == [expected_record(row) for row in valid]


def test_empty_bronze_returns_empty_silver_with_its_schema(spark):
    silver = silver_batch(spark, [])

    assert silver.dtypes == list(SILVER_TYPES)
    assert silver.collect() == []


def test_cleaning_decisions_are_independent_of_the_evaluation_label(spark):
    labels = (("false", False), ("null", None), ("true", True))
    valid = [transaction(f"valid-{name}", evaluation_label=label) for name, label in labels]
    invalid = [
        row
        for name, label in labels
        for row in (
            transaction(f"bad-amount-{name}", amount=0.0, evaluation_label=label),
            transaction(f"bad-latitude-{name}", latitude=-90.01, evaluation_label=label),
            transaction(None, evaluation_label=label),
        )
    ]

    actual = sorted(records(silver_batch(spark, [*invalid, *valid])), key=lambda row: row["transaction_id"])
    assert actual == [expected_record(row) for row in valid]


@pytest.mark.xfail(
    strict=True,
    raises=KnownEvaluationLabelLoss,
    reason="The Silver projection and table DDL omit the Bronze evaluation_label column.",
)
def test_silver_preserves_the_bronze_evaluation_label(spark):
    labels = {"label-false": False, "label-null": None, "label-true": True}
    rows = [transaction(identifier, evaluation_label=label) for identifier, label in labels.items()]
    silver = silver_batch(spark, rows)
    actual = sorted(records(silver), key=lambda row: row["transaction_id"])

    assert [business_fields(row) for row in actual] == [expected_record(row) for row in rows]
    if "evaluation_label" not in silver.columns:
        assert silver.dtypes == list(SILVER_TYPES)
        raise KnownEvaluationLabelLoss("Bronze supplied True, False and null. Silver omitted the column.")

    assert dict(silver.dtypes)["evaluation_label"] == "boolean"
    assert {row["transaction_id"]: row["evaluation_label"] for row in actual} == labels
