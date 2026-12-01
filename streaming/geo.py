"""Great-circle distance. The Spark expression lives next to the pure function."""

from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    half = (
        math.sin(delta_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2) ** 2
    )
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(half))


def haversine_km_column(lat1, lon1, lat2, lon2):
    from pyspark.sql import functions as F

    phi1 = F.radians(lat1)
    phi2 = F.radians(lat2)
    delta_phi = F.radians(lat2 - lat1)
    delta_lambda = F.radians(lon2 - lon1)
    half = (
        F.pow(F.sin(delta_phi / 2), 2)
        + F.cos(phi1) * F.cos(phi2) * F.pow(F.sin(delta_lambda / 2), 2)
    )
    return F.lit(2.0 * EARTH_RADIUS_KM) * F.asin(F.sqrt(half))
