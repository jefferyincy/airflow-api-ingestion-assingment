"""Configuration read from environment variables.

The same code runs on a laptop (DB_HOST=localhost) and inside Docker
(DB_HOST=postgres), so the host cannot be hardcoded.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

# Loads a local .env if present. Real environment variables win, so
# docker-compose values take precedence inside the containers.
load_dotenv(override=False)


@dataclass(frozen=True)
class Settings:
    api_url: str
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str
    request_timeout: int = 15
    max_retries: int = 3

    def db_connect_kwargs(self) -> dict:
        return {
            "host": self.db_host,
            "port": self.db_port,
            "dbname": self.db_name,
            "user": self.db_user,
            "password": self.db_password,
            "connect_timeout": 10,
        }


def _env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def load_settings() -> Settings:
    return Settings(
        api_url=os.getenv("API_URL", "https://jsonplaceholder.typicode.com/posts"),
        db_host=os.getenv("DB_HOST", "localhost"),
        db_port=_env_int("DB_PORT", 5432),
        db_name=os.getenv("DB_NAME", "ingestion"),
        db_user=os.getenv("DB_USER", "airflow"),
        db_password=os.getenv("DB_PASSWORD", "airflow"),
        request_timeout=_env_int("REQUEST_TIMEOUT", 15),
        max_retries=_env_int("MAX_RETRIES", 3),
    )
