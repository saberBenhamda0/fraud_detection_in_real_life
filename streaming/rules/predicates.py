"""Thresholds shared by unit tests and the Spark rules."""

from __future__ import annotations

UNUSUAL_AMOUNT_MULTIPLIER = 10.0
BURST_COUNT_THRESHOLD = 5
TRAVEL_DISTANCE_KM = 300.0
TRAVEL_MAX_MINUTES = 30
RISKY_MERCHANT_SCORE = 0.7


def is_unusual_amount(amount: float | None, average: float | None, multiplier: float = UNUSUAL_AMOUNT_MULTIPLIER) -> bool:
    if amount is None or average is None or average <= 0:
        return False
    return amount > average * multiplier


def unusual_amount_score(amount: float, average: float, multiplier: float = UNUSUAL_AMOUNT_MULTIPLIER) -> float:
    ratio = amount / (average * multiplier)
    return max(0.0, min(1.0, ratio * 0.8))


def is_transaction_burst(count: int, threshold: int = BURST_COUNT_THRESHOLD) -> bool:
    return count > threshold


def burst_score(count: int) -> float:
    return max(0.0, min(1.0, count / 10.0))


def is_impossible_travel(
    distance_km: float | None,
    delta_minutes: float | None,
    max_distance_km: float = TRAVEL_DISTANCE_KM,
    max_minutes: float = TRAVEL_MAX_MINUTES,
) -> bool:
    if distance_km is None or delta_minutes is None:
        return False
    return distance_km > max_distance_km and 0 <= delta_minutes < max_minutes


def travel_score(distance_km: float, max_distance_km: float = TRAVEL_DISTANCE_KM) -> float:
    if max_distance_km <= 0:
        return 0.0
    return max(0.0, min(1.0, distance_km / (max_distance_km * 2)))
