"""Ingest JSONPlaceholder posts into PostgreSQL.

The DAG only orchestrates: extract_posts -> load_posts -> verify_load.
All the work lives in the ingestion package so it stays testable without
Airflow. Tasks retry twice with backoff; notify_failure alerts once they
are exhausted.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import requests
from airflow.decorators import dag, task

from ingestion.api import fetch_posts
from ingestion.config import load_settings
from ingestion.database import connect, count_posts, finish_run, start_run, upsert_posts
from ingestion.transform import transform_posts

logger = logging.getLogger(__name__)


def notify_failure(context: dict) -> None:
    """Alert on a failed task: Slack webhook if configured, else the task log."""
    task_instance = context["task_instance"]
    error = context.get("exception")

    message = (
        f"[ALERT] DAG {task_instance.dag_id} task {task_instance.task_id} "
        f"failed on try {task_instance.try_number}. Reason: {error}"
    )

    webhook_url = os.getenv("SLACK_WEBHOOK_URL")
    if webhook_url:
        try:
            response = requests.post(webhook_url, json={"text": message}, timeout=10)
            response.raise_for_status()
            logger.info("Failure alert sent to Slack")
            return
        except requests.RequestException:
            logger.exception("Could not reach the Slack webhook")

    logger.error(message)


default_args = {
    "owner": "intern",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="posts_ingestion",
    description="Ingest JSONPlaceholder posts into PostgreSQL",
    schedule="*/15 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ingestion", "jsonplaceholder", "postgres"],
)
def posts_ingestion():

    @task
    def extract_posts() -> list[dict]:
        settings = load_settings()
        rows = transform_posts(fetch_posts(settings))
        logger.info("Extracted %d valid rows", len(rows))
        return rows

    @task
    def load_posts(rows: list[dict]) -> int:
        settings = load_settings()

        with connect(settings) as connection:
            run_id = start_run(connection)
            try:
                written = upsert_posts(connection, rows)
            except Exception as exc:
                connection.rollback()
                finish_run(
                    connection,
                    run_id,
                    status="failed",
                    rows_fetched=len(rows),
                    error=str(exc),
                )
                raise

            finish_run(
                connection,
                run_id,
                status="success",
                rows_fetched=len(rows),
                rows_written=written,
            )

        return written

    @task
    def verify_load(written: int) -> int:
        with connect(load_settings()) as connection:
            total = count_posts(connection)

        logger.info("Wrote %d rows this run; %d rows in table now", written, total)

        if total == 0:
            raise ValueError("posts table is empty after the load step")

        return total

    verify_load(load_posts(extract_posts()))


posts_ingestion()
