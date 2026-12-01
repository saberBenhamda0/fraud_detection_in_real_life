"""Process-wide logging setup."""

import logging

from config.settings import Settings


def configure_logging(settings: Settings | None = None) -> None:
    level_name = settings.log_level if settings else "INFO"
    logging.basicConfig(
        level=getattr(logging, level_name.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )
