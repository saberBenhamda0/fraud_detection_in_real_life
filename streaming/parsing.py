"""Pure field normalization. Spark parsing uses the same alias map."""

from __future__ import annotations

FIELD_ALIASES = {
    "transaction_id": ("transaction_id", "id_transaction"),
    "card_id": ("card_id", "id_carte"),
    "merchant_id": ("merchant_id", "id_commercant"),
    "amount": ("amount", "montant"),
    "currency": ("currency", "devise"),
    "city": ("city", "ville"),
    "latitude": ("latitude",),
    "longitude": ("longitude",),
    "event_timestamp": ("event_timestamp", "horodatage", "timestamp"),
    "fraude_injectee": ("fraude_injectee", "fraud_injected"),
}


def _pick(payload: dict, names: tuple[str, ...]):
    for name in names:
        if name in payload and payload[name] is not None:
            return payload[name]
    return None


def normalize_payload(payload: dict) -> dict:
    """Map English or French keys onto the canonical contract.

    The injected label is renamed to evaluation_label so callers can store it
    for scoring without passing it to a rule.
    """
    normalized = {field: _pick(payload, names) for field, names in FIELD_ALIASES.items()}
    label = normalized.pop("fraude_injectee")
    normalized["evaluation_label"] = None if label is None else bool(label)
    return normalized
