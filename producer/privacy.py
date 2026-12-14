"""Stable card identifiers shared by live ingestion and campaign replay."""

import hmac
import os


def pseudonymize_card(card_id: str) -> str:
    secret = os.getenv("CARD_HMAC_KEY", "")
    if len(secret) < 32:
        raise ValueError("Set CARD_HMAC_KEY to a random secret of at least 32 characters")
    return hmac.digest(secret.encode(), card_id.encode(), "sha256").hex()
