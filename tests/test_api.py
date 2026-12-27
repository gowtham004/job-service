import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

os.environ["DATABASE_URL"] = "postgresql+pg8000://appuser:apppassword@localhost:5433/jobservice_test"
import app.main as main_module
from app.config import settings
from app.db import SessionLocal, engine
from app.main import app, get_enqueue
from app.service import fail_stale_jobs

client = TestClient(main_module.app, headers={"X-API-Key": settings.api_key})

@pytest.fixture(autouse=True)
def reset_state():
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM jobs WHERE idempotency_key LIKE 'test-%'"))
    yield
    app.dependency_overrides.clear()
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM jobs WHERE idempotency_key LIKE 'test-%'"))


class SpyQueue:
    def __init__(self):
        self.calls: list[tuple[int, str]] = []
        self.request_ids: list[str] = []

    def __call__(self, job_id: int, text_value: str, request_id: str) -> None:
        self.calls.append((job_id, text_value))
        self.request_ids.append(request_id)

@pytest.fixture
def spy_queue():
    queue = SpyQueue()

    def get_this_spy():
        return queue

    app.dependency_overrides[get_enqueue] = get_this_spy
    return queue


def test_submit_returns_202_and_enqueues_once(spy_queue):
    response = client.post(
        "/v1/analyze",
        json={"text": "Valid input text."},
        headers={"Idempotency-Key": "test-submit"},
    )
    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "queued"
    assert data["summary"] is None
    assert data["model"] is None
    assert spy_queue.calls == [(data["job_id"], "Valid input text.")]
    assert spy_queue.request_ids == [response.headers["x-request-id"]]



def test_get_job_returns_status_and_404_for_missing(spy_queue):
    created = client.post(
        "/v1/analyze",
        json={"text": "Check status."},
        headers={"Idempotency-Key": "test-get-job"},
    )
    job_id = created.json()["job_id"]

    found = client.get(f"/v1/jobs/{job_id}")
    assert found.status_code == 200
    assert found.json()["job_id"] == job_id
    assert found.json()["status"] == "queued"

    missing = client.get("/v1/jobs/99999999")
    assert missing.status_code == 404


def test_empty_string_returns_422_without_enqueue(spy_queue):
    response = client.post(
        "/v1/analyze",
        json={"text": "   "},
        headers={"Idempotency-Key": "test-empty"},
    )
    assert response.status_code == 422
    assert len(spy_queue.calls) == 0


def test_text_too_long_returns_422_without_enqueue(spy_queue):
    response = client.post(
        "/v1/analyze",
        json={"text": "a" * 2001},
        headers={"Idempotency-Key": "test-long"},
    )
    assert response.status_code == 422
    assert len(spy_queue.calls) == 0


def test_missing_idempotency_key_returns_422_without_enqueue(spy_queue):
    response = client.post("/v1/analyze", json={"text": "hello"})
    assert response.status_code == 422
    assert len(spy_queue.calls) == 0


def test_replay_queued_job_skips_duplicate_enqueue(spy_queue):
    headers = {"Idempotency-Key": "test-replay-queued"}
    body = {"text": "replay while queued"}

    first = client.post("/v1/analyze", json=body, headers=headers)
    second = client.post("/v1/analyze", json=body, headers=headers)

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["job_id"] == second.json()["job_id"]
    assert len(spy_queue.calls) == 1


def test_replay_completed_job_returns_200_with_summary(spy_queue):
    headers = {"Idempotency-Key": "test-replay-completed"}
    body = {"text": "replay after worker finishes"}

    first = client.post("/v1/analyze", json=body, headers=headers)
    assert first.status_code == 202
    job_id = first.json()["job_id"]

    # Simulate the Celery worker completing the job in Postgres
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE jobs "
                "SET status = 'completed', summary = 'Done', model = 'fake-llm-v1' "
                "WHERE id = :id"
            ),
            {"id": job_id},
        )

    second = client.post("/v1/analyze", json=body, headers=headers)
    assert second.status_code == 200
    assert second.json() == {
        "job_id": job_id,
        "status": "completed",
        "summary": "Done",
        "model": "fake-llm-v1",
    }
    assert len(spy_queue.calls) == 1
    assert spy_queue.request_ids == [first.headers["x-request-id"]]



def test_conflict_returns_409_without_second_enqueue(spy_queue):
    headers = {"Idempotency-Key": "test-conflict"}

    first = client.post("/v1/analyze", json={"text": "first text"}, headers=headers)
    second = client.post("/v1/analyze", json={"text": "second text"}, headers=headers)

    assert first.status_code == 202
    assert second.status_code == 409
    assert len(spy_queue.calls) == 1


def test_queue_failure_returns_503_and_allows_retry():
    headers = {"Idempotency-Key": "test-queue-down"}
    body = {"text": "retry after redis recovers"}

    def broken_enqueue(job_id: int, text_value: str, request_id: str) -> None:
        raise RuntimeError("redis down")


    def get_broken():
        return broken_enqueue

    app.dependency_overrides[get_enqueue] = get_broken
    first = client.post("/v1/analyze", json=body, headers=headers)
    assert first.status_code == 503

    recovery = SpyQueue()

    def get_recovery():
        return recovery

    app.dependency_overrides[get_enqueue] = get_recovery
    second = client.post("/v1/analyze", json=body, headers=headers)
    assert second.status_code == 202
    assert len(recovery.calls) == 1

def test_fail_stale_jobs_only_fails_old_processing_rows():
    now = datetime.now(UTC)
    ten_mins_ago = now - timedelta(minutes=10)
    one_min_ago = now - timedelta(minutes=1)

    insert_sql = text("""
        INSERT INTO jobs (idempotency_key, payload_hash, status, updated_at, error_message)
        VALUES (:key, :hash, :status, :updated_at, NULL)
        RETURNING id
    """)

    # 1. Setup (direct SQL, committed on exit from engine.begin())
    with engine.begin() as conn:
        id_a = conn.execute(insert_sql, {
            "key": "test-stale-a",
            "hash": "a" * 64,
            "status": "processing",
            "updated_at": ten_mins_ago,
        }).scalar_one()

        id_b = conn.execute(insert_sql, {
            "key": "test-stale-b",
            "hash": "b" * 64,
            "status": "processing",
            "updated_at": one_min_ago,
        }).scalar_one()

        id_c = conn.execute(insert_sql, {
            "key": "test-stale-c",
            "hash": "c" * 64,
            "status": "queued",
            "updated_at": ten_mins_ago,
        }).scalar_one()

    try:
        # 2. Act
        db = SessionLocal()
        try:
            failed_ids = fail_stale_jobs(db, stale_minutes=5)
        finally:
            db.close()

        # 3. Assert return value
        assert id_a in failed_ids
        assert id_b not in failed_ids
        assert id_c not in failed_ids

        # 4. Assert DB state
        select_sql = text("""
            SELECT id, status, error_message
            FROM jobs
            WHERE id IN (:id_a, :id_b, :id_c)
        """)
        with engine.connect() as conn:
            rows = conn.execute(
                select_sql, {"id_a": id_a, "id_b": id_b, "id_c": id_c}
            ).all()

        state_by_id = {row.id: (row.status, row.error_message) for row in rows}
        assert state_by_id[id_a] == ("failed", "worker_timeout")
        assert state_by_id[id_b] == ("processing", None)
        assert state_by_id[id_c] == ("queued", None)

    finally:
        # 5. Cleanup
        delete_sql = text("DELETE FROM jobs WHERE id IN (:id_a, :id_b, :id_c)")
        with engine.begin() as conn:
            conn.execute(delete_sql, {"id_a": id_a, "id_b": id_b, "id_c": id_c})

def test_list_jobs_filtering_and_pagination():
    run_id = uuid.uuid4().hex[:8]
    test_model = f"test-{run_id}"
    other_model = f"other-{run_id}"
    now = datetime.now(UTC)

    insert_sql = text("""
        INSERT INTO jobs (idempotency_key, payload_hash, summary, status, model, updated_at, error_message)
        VALUES (:key, :hash, :summary, :status, :model, :updated_at, :error_message)
        RETURNING id
    """)

    # 1. Setup above try: so partial insert failures roll back cleanly without UnboundLocalError
    with engine.begin() as conn:
        id_a = conn.execute(
            insert_sql,
            {
                "key": f"test-job-list-a-{run_id}",
                "hash": "a" * 64,
                "summary": "completed job 1",
                "status": "completed",
                "model": test_model,
                "updated_at": now,
                "error_message": None,
            },
        ).scalar_one()

        id_b = conn.execute(
            insert_sql,
            {
                "key": f"test-job-list-b-{run_id}",
                "hash": "b" * 64,
                "summary": "completed job 2",
                "status": "completed",
                "model": test_model,
                "updated_at": now + timedelta(seconds=1),
                "error_message": None,
            },
        ).scalar_one()

        id_c = conn.execute(
            insert_sql,
            {
                "key": f"test-job-list-c-{run_id}",
                "hash": "c" * 64,
                "summary": "failed job 3",
                "status": "failed",
                "model": test_model,
                "updated_at": now + timedelta(seconds=2),
                "error_message": "timeout_exhausted",
            },
        ).scalar_one()

        id_d = conn.execute(
            insert_sql,
            {
                "key": f"test-job-list-d-{run_id}",
                "hash": "d" * 64,
                "summary": "completed job other model",
                "status": "completed",
                "model": other_model,
                "updated_at": now + timedelta(seconds=3),
                "error_message": None,
            },
        ).scalar_one()

    try:
        # Section 1: Filter by status="completed" and model=test_model (excludes id_c and id_d)
        filtered = client.get(
            "/v1/jobs",
            params={"status": "completed", "model": test_model},
        )
        assert filtered.status_code == 200
        filtered_data = filtered.json()
        assert filtered_data["total"] == 2
        assert [item["job_id"] for item in filtered_data["items"]] == [id_b, id_a]

        # Section 2: Pagination across all test_model rows (verifies descending order and id_d exclusion)
        page_1 = client.get(
            "/v1/jobs",
            params={"model": test_model, "limit": 2, "offset": 0},
        )
        page_2 = client.get(
            "/v1/jobs",
            params={"model": test_model, "limit": 2, "offset": 2},
        )
        assert page_1.status_code == 200
        assert page_2.status_code == 200

        p1_data = page_1.json()
        p2_data = page_2.json()
        assert p1_data["total"] == 3
        assert len(p1_data["items"]) == 2
        assert p2_data["total"] == 3
        assert len(p2_data["items"]) == 1

        combined_ids = [item["job_id"] for item in p1_data["items"] + p2_data["items"]]
        assert combined_ids == [id_c, id_b, id_a]

        # Section 3: Filter by status="failed" and model=test_model (matches only id_c)
        failed = client.get(
            "/v1/jobs",
            params={"status": "failed", "model": test_model},
        )
        assert failed.status_code == 200
        failed_data = failed.json()
        assert failed_data["total"] == 1
        assert len(failed_data["items"]) == 1
        assert failed_data["items"][0]["job_id"] == id_c
        assert failed_data["items"][0]["error_message"] == "timeout_exhausted"

        # Bonus: Past-the-end pagination returns empty list while preserving total
        past_end = client.get(
            "/v1/jobs",
            params={"model": test_model, "offset": 99},
        )
        assert past_end.status_code == 200
        pe_data = past_end.json()
        assert pe_data["items"] == []
        assert pe_data["total"] == 3

    finally:
        delete_sql = text("DELETE FROM jobs WHERE id IN (:id_a, :id_b, :id_c, :id_d)")
        with engine.begin() as conn:
            conn.execute(delete_sql, {"id_a": id_a, "id_b": id_b, "id_c": id_c, "id_d": id_d})


@pytest.mark.parametrize(
    "query_params",
    [
        {"status": "bogus"},
        {"limit": 0},
        {"limit": 101},
        {"offset": -1},
    ],
)
def test_list_jobs_invalid_query_params(query_params):
    response = client.get("/v1/jobs", params=query_params)
    assert response.status_code == 422

def test_health_returns_ok():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_ready_returns_200_when_dependencies_are_up():
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "database": "ok",
        "redis": "ok",
    }


def test_ready_returns_503_when_redis_fails(monkeypatch):
    monkeypatch.setattr(main_module, "check_redis", lambda: False)
    response = client.get("/ready")
    assert response.status_code == 503
    assert response.json() == {
        "status": "not_ready",
        "database": "ok",
        "redis": "error",
    }


def test_ready_returns_503_when_db_fails(monkeypatch):
    monkeypatch.setattr(main_module, "check_db", lambda db: False)
    response = client.get("/ready")
    assert response.status_code == 503
    assert response.json() == {
        "status": "not_ready",
        "database": "error",
        "redis": "ok",
    }