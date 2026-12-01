"""Check the standalone master's state or this worker's registration."""

import argparse
import json
import sys
from urllib.request import urlopen


def read_state(host, port):
    with urlopen(f"http://{host}:{port}/json/", timeout=3) as response:
        return json.load(response)


def check(role):
    if role == "master":
        master = read_state("127.0.0.1", 8080)
        if master.get("status") != "ALIVE":
            raise RuntimeError("Spark master is not ALIVE")
        return

    worker_id = read_state("127.0.0.1", 8081)["id"]
    master = read_state("spark-master", 8080)
    if master.get("status") != "ALIVE" or not any(
        worker.get("id") == worker_id and worker.get("state") == "ALIVE"
        for worker in master.get("workers", [])
    ):
        raise RuntimeError(f"Spark worker {worker_id!r} is not registered as ALIVE")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("master", "worker"))
    try:
        check(parser.parse_args().role)
    except (KeyError, OSError, RuntimeError, ValueError) as error:
        sys.exit(str(error))
