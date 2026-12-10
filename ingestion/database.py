"""Load transformed rows into PostgreSQL.

Loading is idempotent: post_id is the primary key and inserts use
ON CONFLICT DO UPDATE, so re-running the pipeline never duplicates data.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import execute_values

from ingestion.config import Settings

logger = logging.getLogger(__name__)

UPSERT_SQL = """
INSERT INTO posts (post_id, user_id, title, body) VALUES %s
ON CONFLICT (post_id) DO UPDATE
   SET user_id    = EXCLUDED.user_id,
       title      = EXCLUDED.title,
       body       = EXCLUDED.body,
       updated_at = now()
"""


@contextmanager
def connect(settings: Settings) -> Iterator[psycopg2.extensions.connection]:
    logger.info(
        "Connecting to postgres %s:%s/%s as %s",
        settings.db_host,
        settings.db_port,
        settings.db_name,
        settings.db_user,
    )
    connection = psycopg2.connect(**settings.db_connect_kwargs())
    try:
        yield connection
    finally:
        connection.close()


def upsert_posts(connection: psycopg2.extensions.connection, rows: list[dict]) -> int:
    """Insert or update every row in a single batch. Returns rows affected."""
    if not rows:
        logger.warning("No rows to write")
        return 0

    values = [
        (row["post_id"], row["user_id"], row["title"], row["body"]) for row in rows
    ]

    with connection.cursor() as cursor:
        execute_values(cursor, UPSERT_SQL, values, page_size=100)
        affected = cursor.rowcount
    connection.commit()

    logger.info("Upserted %d row(s) into posts", affected)
    return affected


def start_run(
    connection: psycopg2.extensions.connection, dag_run_id: str | None = None
) -> int:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO pipeline_runs (dag_run_id, status)
            VALUES (%s, 'running')
            RETURNING run_id
            """,
            (dag_run_id,),
        )
        run_id = cursor.fetchone()[0]
    connection.commit()
    logger.info("Started pipeline_run %s", run_id)
    return run_id


def finish_run(
    connection: psycopg2.extensions.connection,
    run_id: int,
    status: str,
    rows_fetched: int = 0,
    rows_written: int = 0,
    error: str | None = None,
) -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE pipeline_runs
               SET status        = %s,
                   finished_at   = now(),
                   rows_fetched  = %s,
                   rows_written  = %s,
                   error_message = %s
             WHERE run_id = %s
            """,
            (status, rows_fetched, rows_written, error, run_id),
        )
    connection.commit()
    logger.info("Finished pipeline_run %s with status=%s", run_id, status)


@contextmanager
def tracked_run(
    connection: psycopg2.extensions.connection, dag_run_id: str | None = None
) -> Iterator[dict[str, int]]:
    """Record one pipeline_runs row for the work done in this block.

    Callers update the yielded counts as work progresses. On exception the
    connection is rolled back, the run is recorded as failed, and the
    exception re-raised so the caller (e.g. Airflow) can retry.
    """
    run_id = start_run(connection, dag_run_id=dag_run_id)
    counts: dict[str, int] = {"rows_fetched": 0, "rows_written": 0}
    try:
        yield counts
    except Exception as exc:
        connection.rollback()
        finish_run(connection, run_id, status="failed", error=str(exc), **counts)
        raise
    finish_run(connection, run_id, status="success", **counts)


def count_posts(connection: psycopg2.extensions.connection) -> int:
    with connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM posts")
        total = cursor.fetchone()[0]
    return int(total)
