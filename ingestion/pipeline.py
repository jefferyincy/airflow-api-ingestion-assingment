"""The full pipeline, runnable without Airflow.

Keeping this separate means the ETL logic can be exercised in a single process
before a scheduler is involved. run_local.py is the entry point.
"""

from __future__ import annotations

import logging

from ingestion.api import fetch_posts
from ingestion.config import Settings, load_settings
from ingestion.database import connect, finish_run, start_run, upsert_posts
from ingestion.transform import transform_posts

logger = logging.getLogger(__name__)


def run_pipeline(settings: Settings | None = None, dag_run_id: str | None = None) -> dict:
    """Extract, transform and load once, recording the outcome.

    Returns e.g. {"status": "success", "fetched": 100, "written": 100}.
    """
    settings = settings or load_settings()

    with connect(settings) as connection:
        run_id = start_run(connection, dag_run_id=dag_run_id)

        try:
            raw_records = fetch_posts(settings)
            rows = transform_posts(raw_records)
            written = upsert_posts(connection, rows)
        except Exception as exc:
            # Roll back so the connection is usable, then record the failure.
            # Re-raising lets Airflow mark the task failed and retry it.
            connection.rollback()
            finish_run(connection, run_id, status="failed", error=str(exc))
            raise

        finish_run(
            connection,
            run_id,
            status="success",
            rows_fetched=len(raw_records),
            rows_written=written,
        )

    return {"status": "success", "fetched": len(raw_records), "written": written}
