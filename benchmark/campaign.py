"""Freeze reproducible inputs and record the configuration of one benchmark campaign."""

from argparse import ArgumentParser
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from hashlib import file_digest, sha256
import json
from math import isfinite
import os
from pathlib import Path
import random
import re
from tempfile import NamedTemporaryFile
from uuid import uuid4
from base64 import urlsafe_b64encode
import sqlite3

from benchmark.monitor_store import RULE, open_database
from benchmark.watchlist import load_watchlist

ROOT = Path(__file__).resolve().parents[1]
DATASET = "transactions.jsonl"
TRUTH = "ground-truth.jsonl"
WATCHLIST = "risky_merchants.json"
MANIFEST = "manifest.json"
DELIVERIES = "confirmed.jsonl"
ATTEMPT = "replay.started"
SCORE = 0.7
PARTITIONS = 6
ENGINES = {"spark": ("spark",), "flink": ("flink",), "simultaneous": ("spark", "flink")}
LIMIT = 50_000
BASE_EVENT = datetime(2025, 1, 1, tzinfo=UTC)
LOCATIONS = (("Paris", 48.8566, 2.3522), ("Lyon", 45.7640, 4.8357), ("Lille", 50.6292, 3.0573))
FIELDS = frozenset(("transaction_id", "card_id", "merchant_id", "amount", "currency", "city",
                    "latitude", "longitude", "event_timestamp", "fraude_injectee", "phase"))
VERSIONS = {
    "kafka": "3.9.0", "spark": "4.1.2", "spark_scala": "2.13", "spark_kafka": "4.1.2",
    "flink": "2.3.1", "flink_kafka": "5.1.0-2.3", "java": "17",
    "monitor_python": "3.12.16", "confluent_kafka": "2.16.2",
    "prometheus": "3.13.6-distroless", "grafana": "11.6.1", "prometheus_client": "0.26.0",
}


def utc_text(value=None):
    current = datetime.now(UTC) if value is None else value.astimezone(UTC)
    return current.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False).encode("utf-8")


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    """Replace one metadata file atomically, including after a failed replay."""
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(canonical(value) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_rows(path):
    rows = []
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError(f"{path.name} requires one JSON object per line")
            rows.append(row)
    return rows


def write_rows(path, rows):
    with path.open("xb") as stream:
        for row in rows:
            stream.write(canonical(row) + b"\n")


def parameters(seed, rate, warmup_seconds, measure_seconds, risky_fraction):
    if type(seed) is not int or not 0 <= seed < 2**64:
        raise ValueError("seed must be an unsigned 64-bit integer")
    if (type(rate) is not int or not 1 <= rate <= 100 or type(warmup_seconds) is not int or warmup_seconds < 0
            or type(measure_seconds) is not int or measure_seconds < 1
            or rate * (warmup_seconds + measure_seconds) > LIMIT):
        raise ValueError("use 1-100 TPS, nonnegative warmup, positive measure and at most 50000 rows")
    fraction = Decimal(risky_fraction)
    if not fraction.is_finite() or not 0 < fraction <= 1:
        raise ValueError("risky fraction must be in (0, 1]")
    return {"seed": seed, "requested_tps": rate, "warmup_seconds": warmup_seconds,
            "measure_seconds": measure_seconds, "risky_fraction": format(fraction.normalize(), "f")}


def generate_dataset(workload, risky_ids):
    risky = sorted(risky_ids)
    if not risky:
        raise ValueError("the campaign watchlist must contain a Risky Merchant probe target")
    normal = [f"m-{index:04d}" for index in range(1, 101) if f"m-{index:04d}" not in risky_ids]
    if not normal and Decimal(workload["risky_fraction"]) < 1:
        raise ValueError("the watchlist must leave at least one normal merchant")
    rng = random.Random(workload["seed"])
    sequence = 0
    for phase in ("warmup", "measure"):
        count = workload["requested_tps"] * workload[f"{phase}_seconds"]
        risk_count = int((count * Decimal(workload["risky_fraction"])).to_integral_value(rounding=ROUND_HALF_UP))
        if phase == "measure" and risk_count == 0:
            raise ValueError("the measure phase must contain at least one expected alert")
        risky_positions = set(rng.sample(range(count), risk_count))
        for position in range(count):
            sequence += 1
            card = rng.randrange(1, 1001)
            city, latitude, longitude = LOCATIONS[card % len(LOCATIONS)]
            yield {
                "transaction_id": f"tx-{sequence:08d}", "card_id": f"card-{card:04d}",
                "merchant_id": rng.choice(risky if position in risky_positions else normal),
                "amount": rng.randrange(100, 40001) / 100, "currency": "EUR",
                "city": city, "latitude": latitude, "longitude": longitude,
                "event_timestamp": (BASE_EVENT + timedelta(seconds=sequence)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "fraude_injectee": False, "phase": phase,
            }


def ground_truth(transactions, risky_ids):
    """Evaluate canonical campaign rows using only the frozen merchant watchlist."""
    seen = set()
    for row in transactions:
        identifier = row.get("transaction_id")
        if (set(row) != FIELDS or not all(isinstance(row[field], str) and row[field] for field in (
                "transaction_id", "card_id", "merchant_id", "currency", "city", "event_timestamp", "phase"))
                or identifier in seen or row["phase"] not in ("warmup", "measure")
                or type(row["fraude_injectee"]) is not bool):
            raise ValueError(f"invalid or duplicate campaign transaction {identifier!r}")
        for field, minimum, maximum in (("amount", 0, None), ("latitude", -90, 90), ("longitude", -180, 180)):
            value = row[field]
            if (type(value) not in (int, float) or not isfinite(value) or value < minimum
                    or (field == "amount" and value == 0) or (maximum is not None and value > maximum)):
                raise ValueError(f"invalid {field} in transaction {identifier}")
        time = row["event_timestamp"]
        if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", time):
            raise ValueError(f"invalid event time in transaction {identifier}")
        datetime.fromisoformat(time)
        seen.add(identifier)
        expected = row["merchant_id"] in risky_ids
        yield {"transaction_id": identifier, "phase": row["phase"], "expected": expected,
               "rule": RULE if expected else None, "score": SCORE if expected else None}


def plan_counts(transactions, truth):
    return {phase: {
        "transactions": sum(row["phase"] == phase for row in transactions),
        "expected_alerts_per_engine": sum(row["phase"] == phase and row["expected"] for row in truth),
    } for phase in ("warmup", "measure")}


def load_campaign(directory):
    manifest = read_json(directory / MANIFEST)
    run_id = manifest["run_id"]
    if (manifest["schema_version"] != 1 or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run_id)
            or manifest["engines"] != list(ENGINES[manifest["mode"]])
            or manifest["compose_project"] != f"paytanja-benchmark-{run_id}"):
        raise ValueError("incompatible campaign manifest")
    for filename, key in ((DATASET, "dataset_sha256"), (WATCHLIST, "watchlist_sha256"), (TRUTH, "truth_sha256")):
        if digest(directory / filename) != manifest["inputs"][key]:
            raise ValueError(f"SHA-256 mismatch for {filename}")
    if manifest["inputs"]["dataset_id"] != "sha256:" + manifest["inputs"]["dataset_sha256"]:
        raise ValueError("dataset ID does not match its checksum")
    transactions = read_rows(directory / DATASET)
    truth = read_rows(directory / TRUTH)
    watchlist, frozen_digest = load_watchlist(directory / WATCHLIST)
    risky_ids = {merchant for merchant, _ in watchlist}
    if not risky_ids or frozen_digest != manifest["inputs"]["watchlist_sha256"]:
        raise ValueError("invalid frozen watchlist")
    if truth != list(ground_truth(transactions, risky_ids)):
        raise ValueError("ground truth does not match the dataset and frozen watchlist")
    workload = manifest["workload"]
    checked = parameters(workload["seed"], workload["requested_tps"], workload["warmup_seconds"],
                         workload["measure_seconds"], workload["risky_fraction"])
    actual = plan_counts(transactions, truth)
    if (workload != checked or manifest["planned"] != actual or not actual["measure"]["expected_alerts_per_engine"]
            or any(actual[phase]["transactions"] != workload["requested_tps"] * workload[f"{phase}_seconds"]
                   for phase in ("warmup", "measure"))
            or [row["phase"] for row in transactions] != ["warmup"] * actual["warmup"]["transactions"]
            + ["measure"] * actual["measure"]["transactions"]):
        raise ValueError("campaign plan does not match the input counts or order")
    return manifest, transactions, truth, risky_ids


def compose_env(out, run_id, watchlist_digest, ports, overrides):
    lines = (ROOT / "infra/benchmark/.env.example").read_text(encoding="utf-8").splitlines()
    settings = {key: val.strip("'") for line in lines if line and not line.startswith("#")
                for key, _, val in [line.partition("=")]}
    adjustable = {
        key for key in settings if key.endswith(("_CPUS", "_MEMORY", "_THREADS", "_SLOTS", "_HEAP"))
    } | {"BENCHMARK_SPARK_TRIGGER", "BENCHMARK_FLINK_PARALLELISM", "BENCHMARK_FLINK_CHECKPOINT_MS"}
    if not isinstance(overrides, dict) or not overrides.keys() <= adjustable:
        raise ValueError("Compose overrides must be JSON keys for resource or engine settings")
    for key, value in overrides.items():
        text = str(value)
        pattern = (r"(?:[1-9][0-9]*|0)(?:\.[0-9]+)?" if key.endswith("_CPUS") else
                   r"[1-9][0-9]*m" if key.endswith(("_MEMORY", "_HEAP")) else
                   r"[1-9][0-9]* (?:milliseconds|seconds)" if key.endswith("_TRIGGER") else r"[1-9][0-9]*")
        if not re.fullmatch(pattern, text) or (key.endswith("_CPUS") and Decimal(text) == 0):
            raise ValueError(f"invalid value for {key}")
        settings[key] = text
    for limit, process in (
        ("SPARK_MEMORY", "SPARK_DRIVER_MEMORY"), ("FLINK_JM_MEMORY", "FLINK_JM_PROCESS_MEMORY"),
        ("FLINK_TM_MEMORY", "FLINK_TM_PROCESS_MEMORY"), ("FLINK_SQL_MEMORY", "FLINK_SQL_HEAP"),
    ):
        if int(settings[f"BENCHMARK_{limit}"][:-1]) <= int(settings[f"BENCHMARK_{process}"][:-1]):
            raise ValueError(f"{limit} must exceed {process}")
    if int(settings["BENCHMARK_FLINK_PARALLELISM"]) > int(settings["BENCHMARK_FLINK_SLOTS"]):
        raise ValueError("Flink parallelism cannot exceed available slots")
    if len(set(ports)) != 3 or any(not 1024 <= port <= 65535 for port in ports):
        raise ValueError("use distinct unprivileged Kafka, Prometheus and Grafana ports")
    # These values are only written to the local Compose environment file.
    private = {
        "COMPOSE_PROJECT_NAME": f"paytanja-benchmark-{run_id}",
        "BENCHMARK_RUN_ID": run_id,
        "BENCHMARK_CAMPAIGN_DIR": str(out),
        "BENCHMARK_WATCHLIST_PATH": str(out / "run" / WATCHLIST),
        "BENCHMARK_WATCHLIST_SHA256": watchlist_digest,
        "BENCHMARK_KAFKA_CLUSTER_ID": urlsafe_b64encode(uuid4().bytes).decode().rstrip("="),
        "BENCHMARK_KAFKA_PORT": str(ports[0]), "BENCHMARK_PROMETHEUS_PORT": str(ports[1]),
        "BENCHMARK_GRAFANA_PORT": str(ports[2]),
        "BENCHMARK_GRAFANA_ADMIN_PASSWORD": os.urandom(24).hex(),
        "BENCHMARK_REPLAY_UID": str(getattr(os, "getuid", lambda: 10001)()),
        "BENCHMARK_REPLAY_GID": str(getattr(os, "getgid", lambda: 10001)()),
    }
    rendered = []
    for line in lines:
        key, _, _ = line.partition("=")
        if key in private or key in overrides:
            value = private[key] if key in private else settings[key]
            escaped = value.replace("'", "\\'")
            rendered.append(f"{key}='{escaped}'")
        else:
            rendered.append(line)
    return settings, private["BENCHMARK_KAFKA_CLUSTER_ID"], "\n".join(rendered) + "\n"


def prepare(root, run_id, mode, repetition, *, workload=None, watchlist=None, reuse=None, options=None,
            observability=False, drain_seconds=30, readiness_seconds=90, ports=(29092, 19090, 13000),
            revision=None):
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run_id) or mode not in ENGINES:
        raise ValueError("invalid run ID or experimental mode")
    if repetition < 1 or not 1 <= drain_seconds <= 600 or not 1 <= readiness_seconds <= 600:
        raise ValueError("use a positive repetition and a 1-600 second drain and readiness timeout")
    if revision is not None and not re.fullmatch(r"[a-f0-9]{40}", revision):
        raise ValueError("revision must be a full Git SHA")
    directory = root.resolve() / run_id
    if directory.exists():
        raise FileExistsError(f"campaign already exists: {directory}")
    if reuse is not None:
        source, transactions, truth, _ = load_campaign(reuse)
        if workload is not None or watchlist is not None or source["run_id"] == run_id:
            raise ValueError("reuse keeps the original inputs and requires a different run ID")
        workload = source["workload"]
        frozen = (reuse / WATCHLIST).read_bytes()
    else:
        if workload is None or watchlist is None:
            raise ValueError("provide workload and watchlist for a new dataset")
        rows, watchlist_digest = load_watchlist(watchlist)
        frozen = watchlist.read_bytes()
        if sha256(frozen).hexdigest() != watchlist_digest:
            raise ValueError("watchlist changed while it was being read")
        risky_ids = {merchant for merchant, _ in rows}
        transactions = list(generate_dataset(workload, risky_ids))
        truth = list(ground_truth(transactions, risky_ids))

    watchlist_digest = sha256(frozen).hexdigest()
    settings, cluster_id, rendered = compose_env(directory, run_id, watchlist_digest, ports, options or {})
    directory.mkdir(parents=True, mode=0o700)
    output = directory / "run"
    output.mkdir(mode=0o700)
    (output / WATCHLIST).write_bytes(frozen)
    if reuse is None:
        write_rows(output / DATASET, transactions)
        write_rows(output / TRUTH, truth)
    else:
        for filename, key in ((DATASET, "dataset_sha256"), (TRUTH, "truth_sha256"), (WATCHLIST, "watchlist_sha256")):
            if filename != WATCHLIST:
                (output / filename).write_bytes((reuse / filename).read_bytes())
            if digest(output / filename) != source["inputs"][key]:
                raise ValueError(f"source campaign changed while copying {filename}")
    for name in (DATASET, TRUTH, WATCHLIST):
        (output / name).chmod(0o444)
    dataset_digest = digest(output / DATASET)
    manifest = {
        "schema_version": 1, "run_id": run_id, "compose_project": f"paytanja-benchmark-{run_id}",
        "mode": mode, "engines": list(ENGINES[mode]), "repetition": repetition,
        "inputs": {"dataset_id": "sha256:" + dataset_digest, "dataset_sha256": dataset_digest,
                   "truth_sha256": digest(output / TRUTH), "watchlist_sha256": watchlist_digest},
        "workload": workload, "planned": plan_counts(transactions, truth), "versions": VERSIONS,
        "revision": revision, "observability": observability,
        "drain_seconds": drain_seconds, "readiness_seconds": readiness_seconds,
        "kafka": {"broker": "kafka:9092", "cluster_id": cluster_id,
                  "partitions": PARTITIONS, "replication": 1, "min_isr": 1,
                  "transactions_topic": settings["BENCHMARK_TRANSACTIONS_TOPIC"],
                  "spark_topic": settings["BENCHMARK_SPARK_ALERTS_TOPIC"],
                  "flink_topic": settings["BENCHMARK_FLINK_ALERTS_TOPIC"],
                  "monitor_group": f'{settings["BENCHMARK_MONITOR_GROUP_PREFIX"]}-{run_id}',
                  "monitor_offsets": settings["BENCHMARK_MONITOR_STARTING_OFFSETS"]},
        "spark": {"trigger": settings["BENCHMARK_SPARK_TRIGGER"], "threads": int(settings["BENCHMARK_SPARK_THREADS"]),
                  "group_prefix": settings["BENCHMARK_SPARK_GROUP_PREFIX"], "offsets": settings["BENCHMARK_STARTING_OFFSETS"]},
        "flink": {"parallelism": int(settings["BENCHMARK_FLINK_PARALLELISM"]),
                  "slots": int(settings["BENCHMARK_FLINK_SLOTS"]), "offsets": settings["BENCHMARK_STARTING_OFFSETS"],
                  "group_prefix": settings["BENCHMARK_FLINK_GROUP_PREFIX"],
                  "checkpoint_interval_ms": int(settings["BENCHMARK_FLINK_CHECKPOINT_MS"])},
        "allocated_resources": {key: value for key, value in settings.items()
                                if key.endswith(("_CPUS", "_MEMORY", "_HEAP"))},
        "observations": {"hardware": None, "observed_resources": None, "clock_sync": None, "monitor": None, "kafka_lag": None},
        "created_at": utc_text(), "started_at": None, "ended_at": None, "status": "prepared",
        "end_reason": None, "errors": [], "publication": {}, "drain": None, "confirmed_sha256": None,
    }
    write_json(output / MANIFEST, manifest)
    descriptor = os.open(directory / "compose.env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(rendered)
    return output


@contextmanager
def monitor_database(path, manifest):
    """Read a consistent L05 ledger without changing its state or offsets."""
    with closing(open_database(path, read_only=True, timeout=2)) as db, db:
        db.execute("BEGIN")
        run = db.execute("SELECT * FROM monitor_run WHERE singleton = 1").fetchone()
        kafka = manifest["kafka"]
        expected = {
            "run_id": manifest["run_id"], "group_id": kafka["monitor_group"],
            "bootstrap_servers": kafka["broker"], "spark_topic": kafka["spark_topic"],
            "flink_topic": kafka["flink_topic"], "starting_offsets": kafka["monitor_offsets"],
        }
        if run is None or any(run[key] != value for key, value in expected.items()):
            raise ValueError("SQLite monitor run or Kafka configuration differs from the campaign manifest")
        yield db


def partition_watermarks(db):
    return [{"topic": row["topic"], "partition": row["partition_id"], "next_offset": row["next_offset"]}
            for row in db.execute("SELECT topic, partition_id, next_offset FROM kafka_positions ORDER BY topic, partition_id")]


def main():
    parser = ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    create = subparsers.add_parser("prepare")
    create.add_argument("--root", type=Path, required=True)
    create.add_argument("--run-id", required=True)
    create.add_argument("--mode", choices=ENGINES, required=True)
    create.add_argument("--repetition", type=int, required=True)
    create.add_argument("--watchlist", type=Path)
    create.add_argument("--reuse-from", type=Path)
    create.add_argument("--seed", type=int)
    create.add_argument("--rate", type=int)
    create.add_argument("--warmup-seconds", type=int)
    create.add_argument("--measure-seconds", type=int)
    create.add_argument("--risky-fraction")
    create.add_argument("--drain-seconds", type=int, default=30)
    create.add_argument("--readiness-seconds", type=int, default=90)
    create.add_argument("--kafka-port", type=int, default=29092)
    create.add_argument("--prometheus-port", type=int, default=19090)
    create.add_argument("--grafana-port", type=int, default=13000)
    create.add_argument("--compose-overrides", type=Path)
    create.add_argument("--observability", action="store_true")
    create.add_argument("--revision", required=True)
    verify = subparsers.add_parser("verify")
    verify.add_argument("--campaign", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "verify":
            manifest, _, _, _ = load_campaign(args.campaign)
            print(json.dumps(manifest["inputs"], indent=2))
            return
        supplied = (args.seed, args.rate, args.warmup_seconds, args.measure_seconds, args.risky_fraction)
        if args.reuse_from is not None and any(value is not None for value in supplied):
            raise ValueError("do not override workload parameters when reusing a frozen dataset")
        values = [default if value is None else value
                  for value, default in zip(supplied, (42, 20, 60, 300, "0.10"), strict=True)]
        output = prepare(
            args.root, args.run_id, args.mode, args.repetition,
            workload=None if args.reuse_from else parameters(*values),
            watchlist=args.watchlist if args.watchlist else (None if args.reuse_from else ROOT / "schemas" / WATCHLIST),
            reuse=args.reuse_from, drain_seconds=args.drain_seconds, readiness_seconds=args.readiness_seconds,
            ports=(args.kafka_port, args.prometheus_port, args.grafana_port), revision=args.revision,
            options=read_json(args.compose_overrides) if args.compose_overrides else None,
            observability=args.observability,
        )
        print(output)
    except (OSError, ValueError, InvalidOperation, KeyError, TypeError, sqlite3.Error) as error:
        parser.exit(1, f"Campaign error: {error}\n")


if __name__ == "__main__":
    main()
