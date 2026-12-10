# Real-Time Data Ingestion from an API

An end-to-end ETL pipeline built for the Fipsar Python assignment:

```
JSONPlaceholder API  ──►  Python (extract + transform)  ──►  PostgreSQL
                                    ▲
                                    │  scheduled, retried, monitored
                              Apache Airflow
```

Every 15 minutes Airflow runs three tasks in order:

```
extract_posts ──► load_posts ──► verify_load
```

---

## 1. What the assignment asked for, and where it lives

| Assignment step | Requirement | Where it is implemented |
|---|---|---|
| 1. Consume the API | GET request with `requests` | `ingestion/api.py` |
| 1. Parse the JSON | extract relevant fields | `ingestion/transform.py` |
| 1. Log a portion of the data | prove retrieval worked | `ingestion/api.py` (`Sample record:`) |
| 2. Design a schema | tables + keys + indexes | `sql/02_schema.sql` |
| 2. Insert parsed data | batched upsert | `ingestion/database.py` |
| 3. Create an Airflow DAG | DAG + tasks + dependencies | `dags/posts_ingestion_dag.py` |
| 3. Retries | 2 retries, exponential backoff | `default_args` in the DAG |
| Exception handling & monitoring | failure callback + audit table | `notify_failure()` + `pipeline_runs` |

---

## 2. Project structure

```
New folder/
├── docker-compose.yml          Postgres + Airflow in one command
├── Dockerfile                  Airflow image + our Python packages
├── requirements.txt            runtime dependencies
├── requirements-dev.txt        + pytest
├── .env / .env.example         configuration (API url, DB credentials)
├── run_local.py                run the pipeline once, no Airflow
│
├── sql/
│   ├── 01_create_databases.sql creates the "ingestion" database
│   └── 02_schema.sql           creates the posts + pipeline_runs tables
│
├── ingestion/                  <-- the reusable ETL code
│   ├── config.py               reads settings from environment variables
│   ├── logging_setup.py        one logging format for everything
│   ├── api.py                  HTTP call, timeouts, retries, JSON parsing
│   ├── transform.py            validate + normalise records (pure function)
│   ├── database.py             connection, upsert, run tracking
│   └── pipeline.py             extract -> transform -> load, standalone
│
├── dags/
│   └── posts_ingestion_dag.py  the Airflow DAG (orchestration only)
│
└── tests/
    └── test_transform.py       unit tests for the transformation logic
```

The key architectural decision: **the DAG contains almost no logic.**
All the work sits in `ingestion/`, which is plain Python that can be run and
tested without Airflow. The DAG only decides *when* things run and *what
happens when they fail*. That separation is the single most important thing to
say in the demo.

---

## 3. Quick start

Prerequisites: Docker Desktop running.

```bash
# 1. build the image and start everything
docker compose up -d --build

# 2. watch it come up (init runs once, then exits)
docker compose ps

# 3. open the Airflow UI
#    http://localhost:8080     username: admin   password: admin
```

In the UI:

1. Find the DAG **posts_ingestion**.
2. Toggle it **on** (top-left switch).
3. Click **Trigger DAG** (play button) to run it immediately.
4. Click the DAG name → **Graph** to see the three tasks turn green.

Stop everything:

```bash
docker compose down          # keep the data
docker compose down -v       # also delete the database volume
```

### Viewing the data in a browser (Adminer)

The stack also ships a lightweight database viewer so you can show the output
without typing SQL in a terminal:

```
http://localhost:8081
```

Log in with:

| Field    | Value       |
|----------|-------------|
| System   | PostgreSQL  |
| Server   | postgres    |
| Username | airflow     |
| Password | airflow     |
| Database | ingestion   |

Then click **posts → Select** to see all 100 rows, or **pipeline_runs** to see
the success/failed history. There is also a **SQL command** tab for running
`SELECT count(*) FROM posts;` live during the demo.

`Server` is `postgres` (not `localhost`) because Adminer is talking to Postgres
over the internal Docker network, where services are addressed by name.

### Run it without Airflow (optional, for debugging)

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements-dev.txt
python run_local.py
```

This writes to the same database, as long as Postgres is up
(`docker compose up -d postgres`).

---

## 4. How the pipeline works, step by step

### Step 1 — Extract (`ingestion/api.py`)

```python
response = session.get(settings.api_url, timeout=settings.request_timeout)
response.raise_for_status()
payload = response.json()
```

Three details that matter:

* **`timeout`** — without it, a dead API hangs the task forever.
* **`raise_for_status()`** — a `503` would otherwise be parsed as if it were
  data, producing an empty or garbage load. Turning HTTP errors into exceptions
  is what makes retries possible.
* **`urllib3.Retry`** on an `HTTPAdapter` — retries transient problems
  (429, 500, 502, 503, 504) automatically with exponential backoff (1s, 2s, 4s).
  This is *network-level* retrying; Airflow retries the *task-level* failure.

The API response looks like:

```json
[{"userId": 1, "id": 1, "title": "sunt aut facere...", "body": "quia et suscipit..."}]
```

### Step 2 — Transform (`ingestion/transform.py`)

`transform_posts()` converts API field names into database column names:

| API | Database | Note |
|---|---|---|
| `id` | `post_id` | primary key → enables idempotency |
| `userId` | `user_id` | snake_case, per SQL convention |
| `title` | `title` | whitespace stripped |
| `body` | `body` | whitespace stripped |

It is a **pure function** — same input always gives the same output, no network
or database. That is why it can be unit tested with `pytest` in milliseconds.

A malformed record is logged and skipped, not fatal. One bad row should not
throw away 99 good ones.

Duplicate ids are collapsed (last one wins) because PostgreSQL rejects an
upsert that touches the same row twice in a single statement.

### Step 3 — Load (`ingestion/database.py`)

```sql
INSERT INTO posts (post_id, user_id, title, body) VALUES (...), (...), ...
ON CONFLICT (post_id) DO UPDATE
   SET user_id    = EXCLUDED.user_id,
       title      = EXCLUDED.title,
       body       = EXCLUDED.body,
       updated_at = now();
```

Two things to understand here:

**Idempotency.** `ON CONFLICT (post_id) DO UPDATE` is an "upsert": insert the
row, or if that `post_id` already exists, update it. So running the pipeline
once or a hundred times leaves the table in exactly the same state. This is
what makes a scheduled pipeline safe — if a task retries after a partial
failure, it does not create duplicates.

**Batching.** `execute_values()` sends all 100 rows as one statement instead of
100 separate round trips. Same result, far less network overhead.

### Step 4 — Orchestrate (`dags/posts_ingestion_dag.py`)

```python
extracted = extract_posts()      # returns list[dict] -> stored in XCom
loaded    = load_posts(extracted)
verify_load(loaded)
```

Airflow concepts used:

| Concept | Meaning | Where |
|---|---|---|
| DAG | the workflow: tasks + their order + a schedule | `@dag(...)` |
| Task | one unit of work | `@task` |
| Dependency | "B runs after A" | `load_posts(extracted)` |
| XCom | small data passed between tasks | the `rows` argument |
| Retry | re-run a failed task | `"retries": 2` |
| Schedule | cron expression | `"*/15 * * * *"` |
| Executor | *how* tasks run | `LocalExecutor` |
| Callback | code to run on failure | `notify_failure` |

`catchup=False` means "do not backfill every 15-minute slot since the
start_date". Without it, the first run would queue thousands of runs.
`max_active_runs=1` prevents two runs from writing to the database
simultaneously.

---

## 5. Database schema

```sql
CREATE TABLE posts (
    post_id     INTEGER     PRIMARY KEY,
    user_id     INTEGER     NOT NULL,
    title       TEXT        NOT NULL,
    body        TEXT        NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Design choices to justify in the demo:

* `post_id` is the API's own id and is the **primary key** — this is what
  guarantees no duplicates.
* `user_id` is a separate column with an index, so "all posts by user 3" is
  fast.
* `fetched_at` vs `updated_at` — first seen vs last changed. Useful for
  freshness monitoring (`now() - updated_at` tells you how stale the data is).
* `TIMESTAMPTZ`, not `TIMESTAMP` — always store timezone-aware timestamps in a
  data pipeline.

Plus an audit table:

```sql
CREATE TABLE pipeline_runs (
    run_id        BIGSERIAL PRIMARY KEY,
    dag_run_id    TEXT,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    status        TEXT NOT NULL CHECK (status IN ('running','success','failed')),
    rows_fetched  INTEGER NOT NULL DEFAULT 0,
    rows_written  INTEGER NOT NULL DEFAULT 0,
    error_message TEXT
);
```

Every execution inserts a `running` row and updates it to `success` or
`failed`. That means you can answer operational questions with SQL alone:

```sql
-- last 5 runs
SELECT run_id, status, rows_fetched, rows_written, error_message
FROM pipeline_runs ORDER BY run_id DESC LIMIT 5;

-- did anything fail today?
SELECT count(*) FROM pipeline_runs
WHERE status = 'failed' AND started_at > now() - interval '1 day';

-- is the data fresh?
SELECT max(updated_at), now() - max(updated_at) AS staleness FROM posts;
```

---

## 6. Verifying it works

Open a shell inside the database container:

```bash
docker compose exec postgres psql -U airflow -d ingestion
```

Then:

```sql
\dt                                -- show tables
SELECT count(*) FROM posts;        -- should be 100
SELECT * FROM posts LIMIT 3;
SELECT * FROM pipeline_runs ORDER BY run_id DESC LIMIT 5;
```

Expected: 100 rows, and one `success` row in `pipeline_runs` per pipeline run.
Run the DAG again — the row count **stays 100**. That is idempotency, and it is
the single most convincing thing to demonstrate.

---

## 7. Exception handling and monitoring

Three layers, because each catches a different class of problem:

1. **HTTP level** (`api.py`) — timeouts and automatic retries for 429/5xx.
   Recovers from transient network blips without bothering anyone.
2. **Task level** (DAG `default_args`) — `retries: 2` with exponential backoff.
   Airflow re-runs the whole task, which is safe precisely because the load is
   idempotent.
3. **Human level** (`notify_failure`) — once retries are exhausted,
   `on_failure_callback` fires. It posts to `SLACK_WEBHOOK_URL` if set,
   otherwise logs `[ALERT]` into the task log.

Additionally, audit rows in `pipeline_runs` keep a permanent record, including
the exact error message, so failures are debuggable after the fact.

To test the failure path deliberately, set a bad configuration:

```bash
# stop the database, then trigger the DAG
docker compose stop postgres
```

The tasks will retry, then fail, then the alert callback runs. Restart with
`docker compose start postgres`.

---

## 8. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| UI not loading on :8080 | webserver still starting (~60s) | `docker compose logs -f airflow-webserver` |
| DAG missing from the list | import error in the DAG file | `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| `connection refused` to Postgres | DB not healthy yet | `docker compose ps` until `healthy` |
| `database "ingestion" does not exist` | init scripts run only on first start | `docker compose down -v && docker compose up -d` |
| `ModuleNotFoundError: ingestion` | `PYTHONPATH` not set | check `PYTHONPATH: /opt/project` in compose |
| Tables missing after a config change | the volume kept the old init | `docker compose down -v` then start again |

Useful commands:

```bash
docker compose logs -f airflow-scheduler     # scheduler activity
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow tasks list posts_ingestion
docker compose down -v                       # full reset
```

---

## 9. Running the tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

Five tests cover the transform step: field mapping, whitespace, missing fields,
non-dict records, non-numeric ids, duplicates, and empty input.

---

## 10. Demo script

A short structure for the "what, how, why" session:

1. **What** — "A scheduled ETL pipeline: it pulls posts from a public REST API,
   cleans them in Python, and upserts them into PostgreSQL. Airflow runs it
   every 15 minutes with retries and failure alerting."
2. **How** — walk the task graph left to right, then show the code for
   `fetch_posts` → `transform_posts` → `upsert_posts`. Show the SQL schema, then
   `SELECT count(*) FROM posts` before and after a second run to prove no
   duplicates.
3. **Why these choices**
   * API module separate from DAG → testable without Airflow.
   * Upsert instead of insert → safe retries, safe re-runs.
   * Primary key from the source id → idempotency.
   * Batched insert → one round trip instead of 100.
   * Timeouts + two retry layers → transient failures self-heal.
   * `pipeline_runs` audit table → we can answer "did it run, and did it work?"
   * Config from environment variables → same code runs locally and in Docker.

Likely questions:

* *Why not SQLite?* — The assignment specifies Postgres/MySQL; Postgres also
  gives real upsert semantics and concurrent access.
* *What happens if the API is down?* — Retries at HTTP level, then task level,
  then an alert; the audit row records the failure.
* *What if two runs overlap?* — `max_active_runs=1` prevents it.
* *Why XCom instead of passing a file?* — Simplicity for 100 small records. In
  production with large payloads you would stage to S3/a file and pass the path.

---

## 11. What I would improve next

Honest limitations, which are good to mention rather than hide:

* **"Real-time" is simulated.** JSONPlaceholder is static, so re-runs produce
  identical data. Pointing `API_URL` at a live feed (weather, crypto, IoT) would
  make it genuinely real-time.
* **Full-refresh every run.** We load all 100 posts each time. A production job
  would use incremental loading (watermark column, or `since` parameters).
* **XCom holds the whole payload.** Fine at 100 rows; use object storage at
  scale.
* **Plain-text credentials in `.env`.** A real deployment uses a secrets
  manager or Airflow Connections.
* **No dbt / data quality framework.** `verify_load` is a minimal check; dbt
  tests or Great Expectations would formalise it.
* **Single-node Airflow.** `LocalExecutor` is right for a laptop;
  `KubernetesExecutor` or Celery is right for production.
