import time

import httpx
from celery import Celery
from sqlalchemy import text

from app.config import settings
from app.db import SessionLocal
from app.logging_config import get_logger
from app.service import fail_stale_jobs

logger = get_logger(__name__)


REDIS_URL = settings.redis_url
LLM_API_URL = settings.llm_api_url
LLM_MODEL = settings.llm_model
LLM_TIMEOUT_SECONDS = settings.llm_timeout_seconds

def call_llm(text_value: str) -> tuple[str, str]:
    payload = {
        "model": LLM_MODEL,
        "prompt": f"Summarize the following text:\n\n{text_value}",
        "stream": False,
    }
    try:
        response = httpx.post(
            LLM_API_URL,
            json=payload,
            timeout=LLM_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
    except httpx.TimeoutException as exc:
        # Normalize to Python's built-in TimeoutError so Celery's
        # `except TimeoutError:` retry block catches it seamlessly
        raise TimeoutError(f"LLM request timed out after {LLM_TIMEOUT_SECONDS}s") from exc

    data = response.json()
    summary = data["response"].strip()
    return summary, LLM_MODEL

celery_app = Celery("job_service", broker=REDIS_URL)

@celery_app.task(name="analyze_job_task", bind=True, max_retries=3)
def analyze_job_task(
    self,
    job_id: int,
    text_value: str,
    request_id: str | None = None,
) -> None:
    req_id = request_id or "unknown"
    start = time.perf_counter()
    db = SessionLocal()
    try:
        claimed = (
            db.execute(
                text(
                    "UPDATE jobs "
                    "SET status = 'processing', updated_at = NOW() "
                    "WHERE id = :id AND status = 'queued' "
                    "RETURNING id"
                ),
                { "id" :job_id }
            )
            .mappings()
            .first()
            )
        db.commit()

        if claimed is None:
            logger.warning(
                "job_skipped",
                extra={"data": {"request_id": req_id, "job_id": job_id}},
            )
            return

        logger.info(
            "job_claimed",
            extra={"data": {"request_id": req_id, "job_id": job_id}},
        )

        try:
            
            summary_text,model_used = call_llm(text_value)
        except TimeoutError as exc:
            if self.request.retries >= self.max_retries:
                db.execute(
                    text(
                        "UPDATE jobs " \
                        "SET status = 'failed',updated_at = now(), error_message = 'timeout_exhausted'"
                        " WHERE id = :id"),
                        {"id": job_id},
                        )
                db.commit()
                logger.error(
                    "job_failed",
                    extra={
                        "data": {
                            "request_id": req_id,
                            "job_id": job_id,
                            "reason": "timeout_exhausted",
                        }
                    },
                )
                raise

            logger.warning(
                "job_retrying",
                extra={
                    "data": {
                        "request_id": req_id,
                        "job_id": job_id,
                        "attempt": self.request.retries + 1,
                    }
                },
            )

            db.execute(
                text("UPDATE jobs SET status = 'queued', updated_at = NOW() WHERE id = :id"),
                {"id": job_id},
                )
            db.commit()
            raise self.retry(exc=exc, countdown=2 ** self.request.retries)

        db.execute(
            text(
                "UPDATE jobs "
                "SET status = 'completed', summary = :summary, model = :model, updated_at = NOW() "
                "WHERE id = :id AND status = 'processing'"
            ),
            {"summary": summary_text, "model": model_used, "id": job_id},
        )
        db.commit()

        duration_ms = round((time.perf_counter() - start) * 1000, 2)
        logger.info(
            "job_completed",
            extra={
                "data": {
                    "request_id": req_id,
                    "job_id": job_id,
                    "duration_ms": duration_ms,
                }
            },
        )
    finally:
        db.close()

celery_app.conf.update(
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
    beat_schedule={
        "reap-stale-jobs-every-minute": {
            "task": "reap_stale_jobs_task",
            "schedule": 60.0,
        }
    },
)

@celery_app.task(name="reap_stale_jobs_task")
def reap_stale_jobs_task(stale_minutes: int = 5) -> None:
    db = SessionLocal()
    try:
        fail_stale_jobs(db, stale_minutes=stale_minutes)
    finally:
        db.close()
