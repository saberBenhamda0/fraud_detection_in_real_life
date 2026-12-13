"""Submit one Flink benchmark job after its session cluster can schedule it."""

import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic, sleep
from urllib.parse import urlsplit
from urllib.request import urlopen

JOBMANAGER = "flink-jobmanager"
CHECKPOINTS = Path("/opt/flink/checkpoints")
TERMINAL_STATES = {"FINISHED", "CANCELED", "FAILED"}


def read_rest(path):
    with urlopen(f"http://{JOBMANAGER}:8081{path}", timeout=3) as response:
        return json.load(response)


def wait_for_slots(job_name, parallelism):
    deadline = monotonic() + 120
    last_status = "no response"
    while monotonic() < deadline:
        try:
            jobs = read_rest("/jobs/overview")["jobs"]
            if any(job["name"] == job_name and job["state"] not in TERMINAL_STATES for job in jobs):
                raise RuntimeError(f"{job_name} already exists in this session. Inspect its state before retrying.")
            available = read_rest("/overview")["slots-available"]
            if available >= parallelism:
                return
            last_status = f"{available} free slot(s), {parallelism} required"
        except (OSError, ValueError, KeyError) as error:
            last_status = str(error)
        sleep(2)
    raise RuntimeError(f"Flink session not ready: {last_status}")


def main():
    env = os.environ
    run_id = env["BENCHMARK_RUN_ID"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run_id):
        raise ValueError("BENCHMARK_RUN_ID must match the Spark and Flink run ID format")
    parallelism = int(env["BENCHMARK_FLINK_PARALLELISM"])
    if parallelism < 1:
        raise ValueError("BENCHMARK_FLINK_PARALLELISM must be positive")

    command = [
        sys.executable, "-m", "benchmark.flink_sql",
        "--bootstrap-servers", env["KAFKA_BOOTSTRAP_SERVERS"],
        "--transactions-topic", env["KAFKA_TRANSACTIONS_TOPIC"],
        "--alerts-topic", env["BENCHMARK_FLINK_ALERTS_TOPIC"],
        "--group-prefix", env["BENCHMARK_FLINK_GROUP_PREFIX"],
        "--run-id", run_id,
        "--watchlist", "/campaign/risky_merchants.json",
        "--watchlist-sha256", env["BENCHMARK_WATCHLIST_SHA256"],
        "--checkpoint-dir", CHECKPOINTS.as_uri(),
        "--starting-offsets", env["BENCHMARK_STARTING_OFFSETS"],
        "--checkpoint-interval-ms", env["BENCHMARK_FLINK_CHECKPOINT_MS"],
        "--parallelism", str(parallelism),
        "--jobmanager", JOBMANAGER,
    ]
    restore = env["BENCHMARK_FLINK_RESTORE_FROM"]
    if restore:
        uri = urlsplit(restore)
        run_directory = CHECKPOINTS / "flink-benchmark" / f"run-{run_id}"
        path = Path(uri.path).resolve()
        metadata = path / "_metadata" if path.is_dir() else path
        if (uri.scheme != "file" or uri.netloc or uri.query or uri.fragment
                or not path.is_relative_to(run_directory) or not metadata.is_file()):
            raise ValueError(f"Restore from an existing checkpoint or savepoint under {run_directory}")
        command.extend(("--restore-from", restore))

    with (CHECKPOINTS / f".submit-{run_id}.lock").open("a", encoding="utf-8") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(f"Another Flink submission is in progress for {run_id}") from error
        wait_for_slots(f"flink-benchmark-{run_id}", parallelism)
        subprocess.run(command, check=True)


if __name__ == "__main__":
    try:
        main()
    except (KeyError, OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Flink submission stopped: {error}") from error
