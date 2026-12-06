"""Validation and byte identity of the watchlist used by both engines."""

from hashlib import sha256
import json

import pytest

from benchmark import flink_sql, watchlist
from streaming import benchmark as spark_benchmark


def test_reference_watchlist_is_shared_by_both_engines(benchmark_watchlist):
    assert flink_sql.load_watchlist is spark_benchmark.load_watchlist is watchlist.load_watchlist
    rows, digest = watchlist.load_watchlist(benchmark_watchlist)
    assert rows == [
        ("m-risk-01", "known_mule"), ("m-risk-02", "card_testing"), ("m-risk-03", "high_chargeback"),
    ]
    assert digest == sha256(benchmark_watchlist.read_bytes()).hexdigest()
    assert flink_sql.load_watchlist(benchmark_watchlist) == spark_benchmark.load_watchlist(benchmark_watchlist)


def test_load_preserves_unicode_special_characters_and_raw_file_hash(tmp_path):
    rows = [("client's\\store", "reason one"), ("marchand-\u00e9-\u5546\u5e97", "reason two")]
    records = [{"merchant_id": merchant_id, "reason": reason} for merchant_id, reason in rows]
    path = tmp_path / "watchlist.json"
    content = json.dumps(records, ensure_ascii=False).encode("utf-8")
    path.write_bytes(content)
    assert watchlist.load_watchlist(path) == (rows, sha256(content).hexdigest())
    path.write_bytes(content + b"\n")
    assert watchlist.load_watchlist(path) == (rows, sha256(content + b"\n").hexdigest())


def test_empty_watchlist_is_valid(tmp_path):
    path = tmp_path / "watchlist.json"
    path.write_bytes(b"[]\n")
    assert watchlist.load_watchlist(path) == ([], sha256(b"[]\n").hexdigest())


@pytest.mark.parametrize(("content", "message"), [
    (b"[", "Invalid watchlist JSON"),
    (b"{}", "must contain a JSON array"),
    (b"[null]", "must be an object"),
    (b'[{"reason":"test"}]', "needs a nonblank merchant_id"),
    (b'[{"merchant_id":17,"reason":"test"}]', "needs a nonblank merchant_id"),
    (b'[{"merchant_id":" ","reason":"test"}]', "needs a nonblank merchant_id"),
    (b'[{"merchant_id":"merchant"}]', "needs a nonblank reason"),
    (b'[{"merchant_id":"merchant","reason":null}]', "needs a nonblank reason"),
    (b'[{"merchant_id":"merchant","reason":" "}]', "needs a nonblank reason"),
    (b'[{"merchant_id":"m","reason":"a"},{"merchant_id":"m","reason":"b"}]', "Duplicate merchant_id"),
])
def test_load_rejects_invalid_watchlist(tmp_path, content, message):
    path = tmp_path / "watchlist.json"
    path.write_bytes(content)
    with pytest.raises(ValueError, match=message):
        watchlist.load_watchlist(path)
