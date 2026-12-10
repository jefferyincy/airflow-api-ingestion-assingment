"""Turn raw API records into database-ready rows.

Pure function: no network, no database, no clock, so it is trivially testable.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def transform_posts(raw_records: list[dict]) -> list[dict]:
    """Map JSONPlaceholder records onto the posts table columns.

    {"userId", "id", "title", "body"} -> {"user_id", "post_id", "title", "body"}

    Malformed records are logged and skipped rather than failing the run.
    """
    rows: dict[int, dict] = {}
    skipped = 0

    for record in raw_records:
        try:
            row = {
                "post_id": int(record["id"]),
                "user_id": int(record["userId"]),
                "title": str(record["title"]).strip(),
                "body": str(record["body"]).strip(),
            }
        except (KeyError, TypeError, ValueError) as exc:
            skipped += 1
            logger.warning("Skipping malformed record %r: %s", record, exc)
            continue

        # Keyed by post_id so duplicate ids collapse instead of breaking the
        # upsert ("ON CONFLICT DO UPDATE cannot affect row a second time").
        rows[row["post_id"]] = row

    if skipped:
        logger.warning("Skipped %d malformed record(s)", skipped)

    logger.info("Transformed %d valid row(s)", len(rows))
    return list(rows.values())
