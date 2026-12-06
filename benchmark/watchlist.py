"""Read the campaign watchlist shared by both benchmark engines."""

from hashlib import sha256
import json
from pathlib import Path


def load_watchlist(path: str | Path) -> tuple[list[tuple[str, str]], str]:
    """Return validated (merchant_id, reason) rows and the SHA-256 of their file."""
    path = Path(path)
    payload = path.read_bytes()
    try:
        records = json.loads(payload)
    except ValueError as error:
        raise ValueError(f"Invalid watchlist JSON in {path}: {error}") from error
    if not isinstance(records, list):
        raise ValueError(f"Watchlist {path} must contain a JSON array")

    rows = []
    merchant_ids = set()
    for index, record in enumerate(records, start=1):
        if not isinstance(record, dict):
            raise ValueError(f"Watchlist entry {index} in {path} must be an object")
        merchant_id = record.get("merchant_id")
        reason = record.get("reason")
        if not isinstance(merchant_id, str) or not merchant_id.strip():
            raise ValueError(f"Watchlist entry {index} in {path} needs a nonblank merchant_id")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"Watchlist entry {index} in {path} needs a nonblank reason")
        if merchant_id in merchant_ids:
            raise ValueError(f"Duplicate merchant_id {merchant_id!r} in watchlist {path}")
        merchant_ids.add(merchant_id)
        rows.append((merchant_id, reason))

    return rows, sha256(payload).hexdigest()
