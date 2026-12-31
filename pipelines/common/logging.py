from __future__ import annotations

import logging

from pipelines.common.config import get_settings

QUIET_LOGGERS = ("httpx", "httpx2", "typesafe_sdk", "google_genai.models")


def get_logger(name: str) -> logging.Logger:
    level = get_settings().log_level.upper()

    if level not in logging._nameToLevel:
        level = "INFO"

    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    quiet = logging.NOTSET if level == "DEBUG" else logging.WARNING
    for noisy in QUIET_LOGGERS:
        logging.getLogger(noisy).setLevel(quiet)

    return logging.getLogger(name)
