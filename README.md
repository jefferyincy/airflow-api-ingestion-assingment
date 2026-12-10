# Posts ingestion: JSONPlaceholder to PostgreSQL via Airflow

A small ETL pipeline. Every 15 minutes it fetches posts from
[JSONPlaceholder](https://jsonplaceholder.typicode.com/posts), cleans them in
Python, and upserts them into PostgreSQL. Airflow handles scheduling and
retries. This was built for the Fipsar Python assignment.

```
JSONPlaceholder API → extract → transform → load → verify
                                          │
                                          └→ pipeline_runs (audit row per run)
```

```
extract_posts ──► load_posts ──► verify_load
```

## Where things live

| File | What it does |
|---|---|
| `ingestion/api.py` | GET request, timeout, retries on 429/5xx, JSON check |
| `ingestion/transform.py` | Rename fields, strip whitespace, skip bad rows, dedupe by id |
| `ingestion/database.py` | Connection, batched upsert, `tracked_run` audit helper |
| `ingestion/pipeline.py` | One-shot extract→transform→load, no Airflow |
| `ingestion/config.py` | Settings from environment variables / `.env` |
| `ingestion/logging_setup.py` | Logging for standalone runs (no-op under Airflow) |
| `dags/posts_ingestion_dag.py` | The Airflow DAG: three tasks, schedule, retries |
| `sql/02_schema.sql` | `posts` and `pipeline_runs` tables |
| `tests/test_transform.py` | Unit tests for `transform_posts` |

The DAG only decides when to run and what happens on failure. The work itself
is plain Python in `ingestion/`, which means it can be run and tested without
Airflow. `run_local.py` does exactly that; the DAG calls the same functions.

Assignment requirements, mapped to files: API consumption in `api.py`, schema
and insert in `sql/02_schema.sql` and `database.py`, DAG with 2 retries in
`dags/posts_ingestion_dag.py`, failure callback plus audit table in the same
two files.

## Quick start

Docker Desktop running, then:

```bash
docker compose up -d --build
docker compose ps   # wait for postgres and webserver to be healthy
```

Airflow UI: http://localhost:8080 (admin / admin). Toggle **posts_ingestion**
on, then trigger it with the play button. The Graph view shows
`extract_posts → load_posts → verify_load`.

Stop it with `docker compose down`, or `docker compose down -v` to also drop
the database volume.

### Seeing the data

Adminer runs at http://localhost:8081. Log in as: system PostgreSQL, server
`postgres`, username `airflow`, password `airflow`, database `ingestion`.
(`postgres` is the Docker service name; from your laptop it would be
`localhost`.)

Or from a shell:

```bash
docker compose exec postgres psql -U airflow -d ingestion
SELECT count(*) FROM posts;                 -- expect 100
SELECT * FROM pipeline_runs ORDER BY run_id DESC LIMIT 5;
```

Run the DAG a second time. The count stays at 100, because the load is an
upsert keyed on `post_id` (see below).

### Without Docker/Airflow

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements-dev.txt
docker compose up -d postgres   # just the database
python run_local.py
```

## How a run works

**Extract** (`api.py`). One GET with a 15s timeout. `raise_for_status()` turns
HTTP errors into exceptions, which is what lets the retry layers above it do
their job. A `urllib3.Retry` adapter retries 429/500/502/503/504 three times
with backoff (1s, 2s, 4s). The response must be a JSON list; the first record
is logged as a sample so a run's output shows the API actually responded.

**Transform** (`transform.py`). `userId`→`user_id`, `id`→`post_id`, title and
body stripped. A record missing a field (or with a non-numeric id) is logged
and skipped rather than failing the batch. Duplicate ids collapse, last one
wins — needed because Postgres rejects a single upsert that touches the same
row twice. The function is pure (no I/O), which is why it is the part with
unit tests.

**Load** (`database.py`). All rows go in as one statement via
`execute_values`, with an `ON CONFLICT (post_id) DO UPDATE` clause. Re-running
inserts nothing new and updates the existing rows, so retries and repeat runs
are safe. That is the property that makes task-level retries harmless:
Airflow can re-run a task after a partial failure without creating duplicates.

**Verify** (in the DAG). Fails if `posts` ends up empty, or holds fewer rows
than this run wrote.

### Scheduling and retries

The DAG runs on `*/15 * * * *` with `catchup=False` (no flooding of historical
slots at startup) and `max_active_runs=1` (no overlapping writes). Tasks retry
twice with exponential backoff starting at 1 minute, capped at 10.

Every run writes one `pipeline_runs` row: `running` at the start, then
`success` or `failed` with row counts and the error message if there was one.
Both the standalone pipeline and the DAG's load task use the same
`tracked_run()` helper for this, so the bookkeeping cannot drift between them.

## Schema

```sql
CREATE TABLE posts (
    post_id     INTEGER     PRIMARY KEY,   -- the API's own id
    user_id     INTEGER     NOT NULL,
    title       TEXT        NOT NULL,
    body        TEXT        NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_posts_user_id ON posts (user_id);
```

`post_id` as primary key is what makes the upsert work. `fetched_at` is when a
row first appeared, `updated_at` when it last changed; `now() - max(updated_at)`
gives you data staleness in one query. `pipeline_runs` (in the same file) holds
`dag_run_id`, start/finish times, status (`running`/`success`/`failed`, enforced
by a CHECK constraint), `rows_fetched`, `rows_written`, and `error_message`.

Useful checks:

```sql
SELECT count(*) FROM posts;
SELECT run_id, status, rows_fetched, rows_written, error_message
FROM pipeline_runs ORDER BY run_id DESC LIMIT 5;
SELECT count(*) FROM pipeline_runs
WHERE status = 'failed' AND started_at > now() - interval '1 day';
```

## Failures

Handling is layered, because the failures are different in kind:

1. Transient HTTP problems (429, 5xx, slow API) are retried inside `api.py`.
2. Anything else fails the task, and Airflow retries it twice with backoff.
   Safe to retry because the load is idempotent.
3. After retries are exhausted, `notify_failure` posts to
   `SLACK_WEBHOOK_URL` if it is set, otherwise writes an `[ALERT]` line to the
   task log. The run is also recorded as `failed` in `pipeline_runs`.

To see it happen: `docker compose stop postgres`, trigger the DAG, watch the
retries and the alert, then `docker compose start postgres`.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

Five tests, all on `transform_posts`: field mapping and stripping, missing
fields, non-dict records, non-numeric ids, duplicate handling, empty input.
That's the logic most likely to break if the API changes shape. The API client
and database code are covered only by running the pipeline; that is a known
gap, not a deliberate choice.

## Troubleshooting

| Symptom | Fix |
|---|---|
| UI not loading on :8080 | Webserver takes ~60s to start; check `docker compose logs airflow-webserver` |
| DAG missing | `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| `connection refused` to Postgres | Wait until `docker compose ps` shows `healthy` |
| `database "ingestion" does not exist` | Init SQL only runs on first start: `docker compose down -v && docker compose up -d` |
| `ModuleNotFoundError: ingestion` | `PYTHONPATH` should be `/opt/project` (set in `docker-compose.yml`) |
| Tables missing after a schema change | Same fix: the volume kept the old init, so `docker compose down -v` |

## Known limits

- JSONPlaceholder never changes, so every run loads identical data. The
  schedule and idempotency machinery are real, the "streaming" data is not.
  Point `API_URL` at a live feed to change that.
- Each run reloads all 100 posts. No incremental/watermark loading.
- The rows pass between tasks via XCom. Fine at this size; at scale, stage to
  object storage and pass a path instead.
- Credentials sit in `.env` in plaintext. A real deployment would use Airflow
  connections or a secrets manager.
- `LocalExecutor` on one machine. Production would want Celery or Kubernetes
  executors, and a proper data-quality check in place of `verify_load`.
