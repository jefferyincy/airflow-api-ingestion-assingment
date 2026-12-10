"""Logging setup for standalone runs.

Airflow installs its own handlers before a task runs. Replacing them with
basicConfig(force=True) makes Airflow's log proxy write to itself and die with
a RecursionError, so this only configures logging when nobody else has.
"""

from __future__ import annotations

import logging
import os

LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def configure_logging(level: str | None = None) -> None:
    resolved = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    root = logging.getLogger()

    if root.handlers:
        root.setLevel(resolved)
        return

    logging.basicConfig(level=resolved, format=LOG_FORMAT, datefmt=DATE_FORMAT)
