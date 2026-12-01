"""Environment-backed settings shared by every process."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value


@dataclass(frozen=True)
class Settings:
    log_level: str
    kafka_bootstrap_servers: str
    kafka_transactions_topic: str
    kafka_alerts_topic: str
    kafka_transactions_partitions: int
    kafka_replication_factor: int
    kafka_starting_offsets: str
    cassandra_contact_points: str
    cassandra_port: int
    cassandra_keyspace: str
    cassandra_username: str
    cassandra_password: str
    cassandra_local_dc: str
    cassandra_consistency: str
    iceberg_catalog: str
    iceberg_warehouse: str
    checkpoint_dir: str
    spark_master: str
    watermark_delay: str
    trigger_interval: str
    unusual_amount_multiplier: float
    burst_threshold: int
    burst_window: str
    travel_distance_km: float
    travel_max_minutes: int
    batch_lookback_days: int
    producer_rate: float
    producer_inject_every: int
    producer_card_count: int
    watchlist_path: str
    api_host: str
    api_port: int
    history_limit: int
    enable_bonus_rules: bool = False

    @property
    def cassandra_points(self) -> list[str]:
        return [host.strip() for host in self.cassandra_contact_points.split(",") if host.strip()]

    @property
    def bronze_transactions_table(self) -> str:
        return f"{self.iceberg_catalog}.bronze.transactions"

    @property
    def bronze_alerts_table(self) -> str:
        return f"{self.iceberg_catalog}.bronze.alerts"

    @property
    def gold_card_averages_table(self) -> str:
        return f"{self.iceberg_catalog}.gold.card_averages"

    @property
    def gold_daily_risk_table(self) -> str:
        return f"{self.iceberg_catalog}.gold.daily_risk_stats"

    @classmethod
    def from_env(cls) -> "Settings":
        bonus_rules = _env("STREAM_ENABLE_BONUS_RULES", "false").strip().lower()
        if bonus_rules not in ("true", "false"):
            raise ValueError("STREAM_ENABLE_BONUS_RULES must be true or false")
        watchlist = _env(
            "WATCHLIST_PATH",
            str(REPO_ROOT / "schemas" / "risky_merchants.json"),
        )
        return cls(
            log_level=_env("LOG_LEVEL", "INFO"),
            kafka_bootstrap_servers=_env(
                "KAFKA_BOOTSTRAP_SERVERS",
                "kafka-1:9092,kafka-2:9092,kafka-3:9092",
            ),
            kafka_transactions_topic=_env("KAFKA_TRANSACTIONS_TOPIC", "transactions"),
            kafka_alerts_topic=_env("KAFKA_ALERTS_TOPIC", "alertes"),
            kafka_transactions_partitions=int(_env("KAFKA_TRANSACTIONS_PARTITIONS", "6")),
            kafka_replication_factor=int(_env("KAFKA_REPLICATION_FACTOR", "3")),
            kafka_starting_offsets=_env("KAFKA_STARTING_OFFSETS", "earliest"),
            cassandra_contact_points=_env("CASSANDRA_CONTACT_POINTS", "cassandra"),
            cassandra_port=int(_env("CASSANDRA_PORT", "9042")),
            cassandra_keyspace=_env("CASSANDRA_KEYSPACE", "paytanja"),
            cassandra_username=_env("CASSANDRA_USERNAME", ""),
            cassandra_password=_env("CASSANDRA_PASSWORD", ""),
            cassandra_local_dc=_env("CASSANDRA_LOCAL_DC", "dc_tanger"),
            cassandra_consistency=_env("CASSANDRA_CONSISTENCY", "LOCAL_ONE"),
            iceberg_catalog=_env("ICEBERG_CATALOG", "paytanja"),
            iceberg_warehouse=_env("ICEBERG_WAREHOUSE", "file:///opt/warehouse/iceberg"),
            checkpoint_dir=_env("CHECKPOINT_DIR", "/opt/checkpoints"),
            spark_master=_env("SPARK_MASTER", "spark://spark-master:7077"),
            watermark_delay=_env("STREAM_WATERMARK", "1 minute"),
            trigger_interval=_env("STREAM_TRIGGER", "2 seconds"),
            unusual_amount_multiplier=float(_env("UNUSUAL_AMOUNT_MULTIPLIER", "10")),
            burst_threshold=int(_env("BURST_THRESHOLD", "5")),
            burst_window=_env("BURST_WINDOW", "1 minute"),
            travel_distance_km=float(_env("TRAVEL_DISTANCE_KM", "300")),
            travel_max_minutes=int(_env("TRAVEL_MAX_MINUTES", "30")),
            batch_lookback_days=int(_env("BATCH_LOOKBACK_DAYS", "30")),
            producer_rate=float(_env("PRODUCER_RATE", "25")),
            producer_inject_every=int(_env("PRODUCER_INJECT_EVERY", "40")),
            producer_card_count=int(_env("PRODUCER_CARD_COUNT", "40")),
            watchlist_path=watchlist,
            api_host=_env("API_HOST", "0.0.0.0"),
            api_port=int(_env("API_PORT", "8000")),
            history_limit=int(_env("HISTORY_LIMIT", "20")),
            enable_bonus_rules=bonus_rules == "true",
        )
