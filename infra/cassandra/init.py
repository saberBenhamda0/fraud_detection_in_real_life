"""Initialize the local schema after checking the live Cassandra metadata."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys


SCHEMA = Path("/schema/schema.cql")


def execute(statement):
    port = os.environ.get("CASSANDRA_PORT") or "9042"
    result = subprocess.run(
        ["cqlsh", "cassandra", port, "--connect-timeout=5", "--request-timeout=10", "--disable-history",
         "-e", statement],
        capture_output=True, text=True, timeout=25,
    )
    if result.returncode:
        raise RuntimeError(f"cqlsh failed: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout


def read_row(statement):
    output = execute(statement)
    rows = [json.loads(line.strip()) for line in output.splitlines()
            if line.lstrip().startswith("{")]
    if len(rows) == 1 and "(1 rows)" in output:
        return rows[0]
    if not rows and "(0 rows)" in output:
        return None
    raise RuntimeError("Expected zero or one Cassandra metadata row")


def initialize(keyspace, datacenter):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", keyspace):
        raise ValueError("CASSANDRA_KEYSPACE must be a lowercase CQL identifier (1–48 characters)")
    if not re.fullmatch(r"[a-z][a-z0-9_]*", datacenter):
        raise ValueError("CASSANDRA_LOCAL_DC must be a lowercase datacenter identifier")

    local = read_row("SELECT JSON data_center FROM system.local;")
    observed_dc = local.get("data_center") if local else None
    if observed_dc != datacenter:
        raise RuntimeError(
            f"Cassandra datacenter is {observed_dc!r}, expected {datacenter!r}. "
            "Inspect the existing node and volume before migration."
        )

    schema = SCHEMA.read_text(encoding="utf-8")
    schema = schema.replace("{{keyspace}}", keyspace).replace("{{datacenter}}", datacenter)
    create_keyspace, create_table = schema.split(";", maxsplit=1)
    metadata_query = (
        "SELECT JSON replication, durable_writes FROM system_schema.keyspaces "
        f"WHERE keyspace_name = '{keyspace}';"
    )
    row = read_row(metadata_query)
    if row is None:
        execute(create_keyspace + ";")
        row = read_row(metadata_query)

    replication = row.get("replication") if row else None
    strategy = ""
    if isinstance(replication, dict):
        replication = replication.copy()
        strategy = str(replication.pop("class", "")).rsplit(".", 1)[-1]
    if (strategy != "NetworkTopologyStrategy" or replication != {datacenter: "1"}
            or row.get("durable_writes") is not True):
        raise RuntimeError(
            f"Keyspace {keyspace!r} has incompatible metadata: {row!r}. "
            f"Expected NetworkTopologyStrategy with {datacenter}: 1 and durable writes. "
            "An explicit migration is required."
        )

    execute(create_table)
    print(f"Cassandra schema ready: {keyspace} in {datacenter}")


if __name__ == "__main__":
    try:
        initialize(
            os.environ.get("CASSANDRA_KEYSPACE") or "paytanja",
            os.environ.get("CASSANDRA_LOCAL_DC") or "dc_tanger",
        )
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
        sys.exit(f"Cassandra initialization failed: {error}")
