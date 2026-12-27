import threading

import pytest
from celery.exceptions import MaxRetriesExceededError
from sqlalchemy import text

import app.worker as worker_module
from app.db import SessionLocal


class FakeRetryCalled(Exception):
    def __init__(self, kwargs):
        super().__init__("retry called")
        self.kwargs = kwargs


class FakeResponse:
    def __init__(self, payload: dict):
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict:
        return self._payload


def _insert_queued_job(key: str = "worker-test-1", model: str = "phi3") -> int:
    db = SessionLocal()
    try:
        job_id = db.execute(
            text("""
                INSERT INTO jobs (idempotency_key, payload_hash, status, model)
                VALUES (:key, :hash, 'queued', :model)
                RETURNING id
            """),
            {"key": key, "hash": "a" * 64, "model": model},
        ).scalar_one()
        db.commit()
        return job_id
    finally:
        db.close()


def _fetch_job(job_id: int) -> dict:
    db = SessionLocal()
    try:
        row = (
            db.execute(
                text("SELECT id, status, summary, model, error_message FROM jobs WHERE id = :id"),
                {"id": job_id},
            )
            .mappings()
            .one()
        )
        return dict(row)
    finally:
        db.close()


def test_analyze_job_task_completes_successfully(monkeypatch):
    job_id = _insert_queued_job("worker-happy-1")

    monkeypatch.setattr(
        worker_module,
        "call_llm",
        lambda text_value: ("Short test summary", "phi3"),
    )

    worker_module.analyze_job_task.push_request(retries=0)
    try:
        worker_module.analyze_job_task.run(job_id, "sample input text")
    finally:
        worker_module.analyze_job_task.pop_request()

    job = _fetch_job(job_id)
    assert job["status"] == "completed"
    assert job["summary"] == "Short test summary"
    assert job["model"] == "phi3"
    assert job["error_message"] is None

def test_analyze_job_task_timeout_resets_to_queued_and_retries(monkeypatch):
    job_id = _insert_queued_job("worker-retry-1")
    retry_calls = []

    def fake_call_llm(text_value):
        raise TimeoutError("ollama timed out")

    def fake_retry(*args, **kwargs):
        retry_calls.append(kwargs)
        raise FakeRetryCalled(kwargs)

    monkeypatch.setattr(worker_module, "call_llm", fake_call_llm)
    monkeypatch.setattr(worker_module.analyze_job_task, "retry", fake_retry)

    worker_module.analyze_job_task.push_request(retries=0)
    try:
        with pytest.raises(FakeRetryCalled):
            worker_module.analyze_job_task.run(job_id, "sample input text")
    finally:
        worker_module.analyze_job_task.pop_request()

    assert len(retry_calls) == 1
    job = _fetch_job(job_id)
    assert job["status"] == "queued"


def test_analyze_job_task_timeout_exhausted_marks_failed(monkeypatch):
    job_id = _insert_queued_job("worker-exhausted-1")
    retry_calls = []

    def fake_call_llm(text_value):
        raise TimeoutError("ollama timed out")

    def fake_retry(*args, **kwargs):
        retry_calls.append(kwargs)
        raise MaxRetriesExceededError("max retries exceeded")

    monkeypatch.setattr(worker_module, "call_llm", fake_call_llm)
    monkeypatch.setattr(worker_module.analyze_job_task, "retry", fake_retry)

    worker_module.analyze_job_task.push_request(
        retries=worker_module.analyze_job_task.max_retries
    )
    try:
        with pytest.raises(TimeoutError):
            worker_module.analyze_job_task.run(job_id, "sample input text")
    finally:
        worker_module.analyze_job_task.pop_request()

    assert retry_calls == []
    job = _fetch_job(job_id)
    assert job["status"] == "failed"
    assert job["error_message"] == "timeout_exhausted"


def test_concurrent_row_claim_allows_only_one_winner():
    job_id = _insert_queued_job("worker-race-1")
    barrier = threading.Barrier(2, timeout=5)
    lock = threading.Lock()
    results = []
    errors = []

    def claim():
        db = SessionLocal()
        try:
            barrier.wait()
            claimed_id = db.execute(
                text("""
                    UPDATE jobs
                    SET status = 'processing', updated_at = NOW()
                    WHERE id = :id AND status = 'queued'
                    RETURNING id
                """),
                {"id": job_id},
            ).scalar()
            db.commit()
            with lock:
                results.append(claimed_id)
        except Exception as exc:  # noqa: BLE001
            db.rollback()
            with lock:
                errors.append(exc)
        finally:
            db.close()

    t1 = threading.Thread(target=claim)
    t2 = threading.Thread(target=claim)
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)

    assert not errors, f"Worker thread raised: {errors}"
    assert len(results) == 2
    assert results.count(job_id) == 1
    assert results.count(None) == 1
    assert _fetch_job(job_id)["status"] == "processing"
