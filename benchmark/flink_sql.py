"""Render and submit the Risky Merchant job to a Flink session JobManager."""

from argparse import ArgumentParser, ArgumentTypeError, Namespace
import os
from pathlib import Path
import re
from string import Template
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from benchmark.watchlist import load_watchlist
from streaming.parsing import FIELD_ALIASES
from streaming.rules.predicates import RISKY_MERCHANT_SCORE

SQL_TEMPLATE = Path(__file__).resolve().parents[1] / "infra" / "flink" / "risky-merchant.sql"
TOPIC_NAME = re.compile(r"[a-zA-Z0-9._-]{1,249}")
BROKER_ADDRESS = re.compile(r"(?:[a-zA-Z0-9._-]+|\[[a-fA-F0-9:.]+\]):([0-9]{1,5})")


def _literal(value: str) -> str:
    """Quote a SQL string literal without introducing statement boundaries."""
    if any(ord(character) < 32 for character in value):
        raise ValueError("SQL parameter contains a control character")
    return "'" + value.replace("'", "''") + "'"


def _json_value(name: str) -> str:
    path = _literal(f"strict $.{name}")
    return f"JSON_VALUE(payload, {path} RETURNING STRING NULL ON EMPTY NULL ON ERROR)"


def _json_string(name: str) -> str:
    path = _literal(f"strict $.{name}")
    # JSON_VALUE also converts numeric scalars to strings. The wrapper retains the
    # original JSON type, so only a single JSON string can pass this check.
    wrapped = f"JSON_QUERY(payload, {path} WITH UNCONDITIONAL ARRAY WRAPPER NULL ON EMPTY NULL ON ERROR)"
    return f"""CASE WHEN {wrapped} LIKE '["%' THEN {_json_value(name)} END"""


def _aliased_field(field: str) -> str:
    expressions = []
    for name in FIELD_ALIASES[field]:
        path = _literal(f"strict $.{name}")
        composite = f"JSON_QUERY(payload, {path} NULL ON EMPTY NULL ON ERROR)"
        expressions.extend((_json_value(name), composite))
    return f"COALESCE({', '.join(expressions)})"


def render_sql(args: Namespace, merchants: list[tuple[str, str]]) -> str:
    checkpoint = f"{args.checkpoint_dir.rstrip('/')}/flink-benchmark/run-{args.run_id}"
    restore_statement = ""
    if args.restore_from:
        restore_statement = f"SET 'execution.state-recovery.path' = {_literal(args.restore_from)};"
    # Hex encodes identifiers before interpolation, including quotes, backslashes,
    # and Unicode. SQL decodes the literal to the original UTF-8 text for equality.
    ids = [f"DECODE(UNHEX('{merchant_id.encode('utf-8').hex()}'), 'UTF-8')" for merchant_id, _ in merchants]
    watchlist_predicate = f"merchant_id IN ({', '.join(ids)})" if ids else "FALSE"
    fields = ("transaction_id", "card_id", "merchant_id", "event_timestamp", "amount", "latitude", "longitude")
    return Template(SQL_TEMPLATE.read_text(encoding="utf-8")).substitute(
        job_name=_literal(f"flink-benchmark-{args.run_id}"),
        parallelism=_literal(str(args.parallelism)),
        checkpoint_interval=_literal(f"{args.checkpoint_interval_ms} ms"),
        checkpoint_dir=_literal(checkpoint),
        restore_statement=restore_statement,
        transactions_topic=_literal(args.transactions_topic),
        alerts_topic=_literal(args.alerts_topic),
        bootstrap_servers=_literal(args.bootstrap_servers),
        group_id=_literal(f"{args.group_prefix}-{args.run_id}"),
        starting_mode=_literal(f"{args.starting_offsets}-offset"),
        run_id=_literal(args.run_id),
        run_id_text=_json_string("run_id"),
        phase_text=_json_string("phase"),
        sent_at_text=_json_string("sent_at"),
        fraud_score=str(RISKY_MERCHANT_SCORE),
        watchlist_predicate=watchlist_predicate,
        **{f"{field}_text": _aliased_field(field) for field in fields},
    )


def _positive_integer(value: str) -> int:
    result = int(value)
    if result < 1:
        raise ArgumentTypeError("expected a positive integer")
    return result


def _storage_uri(value: str) -> str:
    location = urlsplit(value)
    if not location.scheme or not location.path.startswith("/") or location.query or location.fragment:
        raise ArgumentTypeError("expected an absolute storage URI such as file:///checkpoints")
    return value


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS"))
    parser.add_argument("--transactions-topic", default=os.getenv("KAFKA_TRANSACTIONS_TOPIC") or "transactions")
    parser.add_argument("--alerts-topic", default="alerts-flink-benchmark")
    parser.add_argument("--group-prefix", default="paytanja-flink-benchmark")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--starting-offsets", choices=("latest", "earliest"), default="latest")
    parser.add_argument("--watchlist", type=Path, required=True, help="Frozen campaign watchlist JSON")
    parser.add_argument("--watchlist-sha256", required=True, help="SHA-256 of the copy also used by Spark")
    parser.add_argument("--checkpoint-dir", type=_storage_uri, required=True, help="Shared checkpoint directory URI")
    parser.add_argument("--checkpoint-interval-ms", type=_positive_integer, default=10000)
    parser.add_argument("--restore-from", type=_storage_uri, help="Checkpoint or savepoint URI for the same run")
    parser.add_argument("--parallelism", type=_positive_integer, default=2)
    parser.add_argument("--jobmanager", default="flink-jobmanager", help="JobManager REST hostname")
    parser.add_argument("--rest-port", type=_positive_integer, default=8081)
    parser.add_argument("--render-only", action="store_true", help="Print SQL without submitting it")
    args = parser.parse_args()

    if re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", args.run_id) is None:
        parser.error("--run-id must match the Spark benchmark run ID format")
    if not TOPIC_NAME.fullmatch(args.transactions_topic) or args.transactions_topic in {".", ".."}:
        parser.error("--transactions-topic must be a single Kafka topic name")
    if (
        not re.fullmatch(r"alerts-flink-benchmark(?:-[a-zA-Z0-9._-]+)?", args.alerts_topic)
        or len(args.alerts_topic) > 249
        or args.alerts_topic in {args.transactions_topic, os.getenv("KAFKA_ALERTS_TOPIC", "alertes")}
    ):
        parser.error("--alerts-topic must be a dedicated Flink benchmark topic")
    if not re.fullmatch(r"paytanja-flink-benchmark(?:-[a-zA-Z0-9._-]+)?", args.group_prefix):
        parser.error("--group-prefix must use the paytanja-flink-benchmark namespace")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*", args.jobmanager) or args.rest_port > 65535:
        parser.error("invalid JobManager hostname or REST port")

    brokers = [broker.strip() for broker in (args.bootstrap_servers or "").split(",")]
    for broker in brokers:
        address = BROKER_ADDRESS.fullmatch(broker)
        if address is None or not 1 <= int(address[1]) <= 65535:
            parser.error("--bootstrap-servers or KAFKA_BOOTSTRAP_SERVERS must list Kafka host:port addresses")
    args.bootstrap_servers = ",".join(brokers)
    if not re.fullmatch(r"[0-9a-fA-F]{64}", args.watchlist_sha256):
        parser.error("--watchlist-sha256 must be a 64-digit hexadecimal SHA-256")

    try:
        merchants, watchlist_sha256 = load_watchlist(args.watchlist)
        if watchlist_sha256 != args.watchlist_sha256.lower():
            parser.error("--watchlist-sha256 does not match the frozen watchlist")
        sql = render_sql(args, merchants)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"Cannot prepare the Flink benchmark SQL: {error}\n")
    if args.render_only:
        print(sql, end="")
        return

    print(f"Submitting Flink benchmark run={args.run_id} watchlist_sha256={watchlist_sha256}", file=sys.stderr)
    client = Path(os.getenv("FLINK_HOME", "/opt/flink")) / "bin" / "sql-client.sh"
    try:
        with TemporaryDirectory(prefix="paytanja-flink-") as directory:
            script = Path(directory) / "risky-merchant.sql"
            script.write_text(sql, encoding="utf-8")
            subprocess.run(
                [
                    str(client), "embedded",
                    "-Dexecution.target=remote",
                    f"-Drest.address={args.jobmanager}", f"-Drest.port={args.rest_port}",
                    "-f", str(script),
                ],
                check=True,
            )
    except (OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Flink SQL submission failed: {error}\n")
    print("Submission completed. Check the JobManager and Kafka consumption before starting the replay.", file=sys.stderr)


if __name__ == "__main__":
    main()
