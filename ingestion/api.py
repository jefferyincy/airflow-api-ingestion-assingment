"""Fetch raw post records from the public API."""

from __future__ import annotations

import json
import logging

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingestion.config import Settings

logger = logging.getLogger(__name__)


def _build_session(max_retries: int) -> requests.Session:
    """Session that retries 429/5xx with exponential backoff."""
    retry = Retry(
        total=max_retries,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        raise_on_status=False,
    )

    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def fetch_posts(settings: Settings) -> list[dict]:
    """Return the decoded JSON list from the posts endpoint."""
    logger.info("Fetching %s", settings.api_url)
    session = _build_session(settings.max_retries)

    try:
        response = session.get(settings.api_url, timeout=settings.request_timeout)
        response.raise_for_status()
        payload = response.json()
    finally:
        session.close()

    if not isinstance(payload, list):
        raise ValueError(
            f"Expected a JSON list from the API, got {type(payload).__name__}"
        )

    logger.info("API returned %d records", len(payload))

    if payload:
        logger.info("Sample record: %s", json.dumps(payload[0])[:300])

    return payload
