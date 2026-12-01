"""Read API for the 20 most recent transactions of a card."""

from __future__ import annotations

import logging

from fastapi import FastAPI, HTTPException, Query

from config.logging import configure_logging
from config.settings import Settings
from storage.cassandra_client import fetch_recent

settings = Settings.from_env()
configure_logging(settings)
logger = logging.getLogger(__name__)

app = FastAPI(title="PayTanja history", version="0.1.0")


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/cards/{card_id}/transactions")
def latest_transactions(card_id: str, limit: int = Query(default=20, ge=1)) -> dict:
    if limit > settings.history_limit:
        raise HTTPException(status_code=400, detail=f"limit cannot exceed {settings.history_limit}")
    try:
        transactions = fetch_recent(settings, card_id, limit)
    except Exception as exc:
        logger.exception("History read failed")
        raise HTTPException(status_code=503, detail="Transaction history is unavailable") from exc
    return {"card_id": card_id, "transactions": transactions}
