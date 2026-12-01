"""Initialize Iceberg tables or check the Gold reference without writing it."""

import argparse

from config.settings import Settings
from storage.iceberg.ddl import apply_iceberg_ddl
from storage.iceberg.readiness import require_gold_reference
from streaming.session import build_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init-iceberg", "check-gold"))
    action = parser.parse_args().action
    settings = Settings.from_env()
    spark = build_session(settings, f"paytanja-{action}")
    try:
        if action == "init-iceberg":
            apply_iceberg_ddl(spark, settings)
        else:
            require_gold_reference(spark, settings)
        print(f"{action} completed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
