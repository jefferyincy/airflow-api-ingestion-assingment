# Airflow API ingestion

Pulls posts from the JSONPlaceholder API and loads them into PostgreSQL.
Runs every 15 minutes via an Airflow DAG. Built for the Fipsar Python assignment.

```
JSONPlaceholder /posts -> Python (ingestion/) -> PostgreSQL
                              Airflow runs it every 15 min
```

## Run it

With Docker Desktop running:

```
docker compose up -d --build
```

- Airflow: http://localhost:8080 (admin / admin). Enable `posts_ingestion`, then trigger it.
- Data viewer: http://localhost:8081 (server `postgres`, user `airflow`, password `airflow`, database `ingestion`).

Stop:

```
docker compose down        # keep data
docker compose down -v     # delete data too
```

Check the result:

```
docker compose exec postgres psql -U airflow -d ingestion
SELECT count(*) FROM posts;   -- should be 100
```

Run again: still 100. Loads are upserts, so retries and re-runs don't duplicate rows.

Without Airflow (needs Postgres up):

```
pip install -r requirements-dev.txt
python run_local.py
```

## How it works

Three Airflow tasks, in order: `extract_posts`, `load_posts`, `verify_load`.
All the real code is in `ingestion/`; the DAG (`dags/posts_ingestion_dag.py`) only schedules it.

| File | Does |
|---|---|
| `ingestion/api.py` | GET the posts. Timeout, retries on 429/5xx, logs one sample record. |
| `ingestion/transform.py` | `id`→`post_id`, `userId`→`user_id`, strips whitespace, skips bad rows, drops duplicate ids. |
| `ingestion/database.py` | Batched upsert (`ON CONFLICT (post_id) DO UPDATE`). Also writes a `pipeline_runs` audit row per run (`tracked_run`). |
| `ingestion/pipeline.py` | Extract → transform → load in one call, for `run_local.py`. |
| `ingestion/config.py` | Reads settings from env vars / `.env`. |
| `sql/02_schema.sql` | Tables: `posts` (post_id PK, user_id, title, body, timestamps) and `pipeline_runs` (status, row counts, error). |

Failure handling: HTTP retries in `api.py`, then Airflow retries the task twice,
then `notify_failure` alerts (Slack if `SLACK_WEBHOOK_URL` is set, otherwise just logs).
Every run, success or failure, lands in `pipeline_runs`.

To test failure: `docker compose stop postgres`, trigger the DAG, then `docker compose start postgres`.

## Tests

```
pytest -q
```

Five tests, all for `transform_posts` in `tests/test_transform.py`.

## Limits

- JSONPlaceholder data never changes, so each run loads the same 100 posts.
- Full reload every run. No incremental loading.
- Passwords are in `.env` in plain text.

## Troubleshooting

- UI not up yet? The webserver needs a minute. `docker compose logs airflow-webserver`.
- DAG missing? `docker compose exec airflow-scheduler airflow dags list-import-errors`
- `database "ingestion" does not exist`? Init SQL runs once. `docker compose down -v && docker compose up -d`
