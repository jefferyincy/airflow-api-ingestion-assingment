"""Run extract -> transform -> load once, without Airflow.

Entry point: run_local.py. The DAG in dags/ does the same work on a schedule.
"""

from __future__ import annotations

from ingestion.api import fetch_posts
from ingestion.config import Settings, load_settings
from ingestion.database import connect, tracked_run, upsert_posts
from ingestion.transform import transform_posts


def run_pipeline(settings: Settings | None = None, dag_run_id: str | None = None) -> dict:
    """Run one ingestion and record it in pipeline_runs.

    Returns {"status": "success", "fetched": N, "written": N}. On failure the
    run is recorded as failed and the exception re-raised.
    """
    settings = settings or load_settings()

    with connect(settings) as connection, tracked_run(
        connection, dag_run_id=dag_run_id
    ) as counts:
        raw_records = fetch_posts(settings)
        counts["rows_fetched"] = len(raw_records)
        rows = transform_posts(raw_records)
        counts["rows_written"] = upsert_posts(connection, rows)

    return {
        "status": "success",
        "fetched": counts["rows_fetched"],
        "written": counts["rows_written"],
    }
