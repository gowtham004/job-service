# job-service

Asynchronous LLM summarization job service built with FastAPI, PostgreSQL, Celery, Redis, Alembic, and Ollama (`phi3`).

## Key Features

- **Typed Configuration:** Centralized environment settings via `pydantic-settings` (`app/config.py`) with Docker Compose overrides for container networking.
- **Atomic Idempotency & Row Locking:** Deduplicates submissions using a unique `idempotency_key` constraint and `payload_hash`, and prevents double execution with atomic `UPDATE ... WHERE status = 'queued' RETURNING id` claims.
- **Retry & Stale-Job Recovery:** Worker retries LLM timeouts with backoff (ending in `timeout_exhausted` on max retries) while Celery Beat reaps stuck `processing` rows.
- **Indexed PostgreSQL Queries:** Alembic-managed schema (`8b5c8700368b` -> `6486e9daa71e`) with a partial index (`idx_jobs_processing_updated_at`) for the Beat reaper and a composite index (`idx_jobs_status_model_id_desc`) for paginated listing.
- **Security & Rate Limiting:** Constant-time `X-API-Key` verification (`secrets.compare_digest`) plus an atomic Redis Lua fixed-window rate limiter returning `429 Too Many Requests` with `Retry-After` headers.
- **Health Probes:** Unauthenticated `/health` (liveness) and `/ready` (PostgreSQL `SELECT 1` + Redis `PING`, returning `503` on dependency failure).

## Tech Stack

- **API & Validation:** FastAPI, Pydantic v2, `pydantic-settings`
- **Data & Migrations:** PostgreSQL 19, SQLAlchemy 2.0 (raw SQL + `pg8000`), Alembic
- **Async Processing & Cache:** Celery, Celery Beat, Redis 8
- **LLM Runtime:** Ollama (`phi3` via `host.docker.internal:11434`)
- **Quality & CI:** `uv`, `pytest`, Ruff, GitHub Actions

## API Endpoints

| Method & Path | Auth | Purpose |
| :--- | :--- | :--- |
| `GET /health` | None | Liveness probe (`200 OK`) |
| `GET /ready` | None | Readiness probe checking Postgres & Redis (`200` / `503`) |
| `POST /v1/jobs` | `X-API-Key` | Submit an idempotent summarization job |
| `GET /v1/jobs` | `X-API-Key` | List jobs with `status` / `model` filters and pagination |
| `GET /v1/jobs/{job_id}` | `X-API-Key` | Fetch a single job's status and result |

## Local Setup

1. Copy `.env.example` to `.env` and fill in local values (never commit `.env`).
2. Ensure Ollama is running locally with `phi3` available.
3. Start PostgreSQL, Redis, API, Celery worker, and Celery Beat:

```cmd
docker compose up -d --build
```

4. Apply database migrations:

```cmd
uv run python -m alembic upgrade head
```

### Quick Smoke Test

```cmd
curl -i http://localhost:8000/health
curl -i http://localhost:8000/v1/jobs
curl -i -H "X-API-Key: dev-local-key" http://localhost:8000/v1/jobs
```

## Testing & Linting

Tests run against an isolated `jobservice_test` database configured in `tests/conftest.py` (never dev):

```cmd
docker exec jobservice-pg psql -U appuser -d postgres -c "CREATE DATABASE jobservice_test;"
set "DATABASE_URL=postgresql+pg8000://appuser:apppassword@localhost:5433/jobservice_test"
uv run python -m alembic upgrade head

uv run python -m ruff check .
uv run python -m pytest -v
```

Test coverage (`28` tests) includes API validation, idempotency, pagination, probes, worker success/retry/`timeout_exhausted` transitions, a 2-thread row-claim race test, `X-API-Key` auth, and Redis rate limiting.

## Shutdown

```cmd
docker compose down
```
