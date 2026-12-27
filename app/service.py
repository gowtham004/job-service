import hashlib
from collections.abc import Callable

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.db import CLAIM_JOB_SQL, COUNT_JOBS_SQL, FAIL_STALE_JOB_SQL, LIST_JOBS_SQL
from app.logging_config import get_logger

logger = get_logger(__name__)


class JobConflictError(Exception):
    pass


class QueueUnavailableError(Exception):
    pass


def _hash_payload(text_value: str) -> str:
    return hashlib.sha256(text_value.strip().encode("utf-8")).hexdigest()


def submit_analysis_job(
    *,
    text_value: str,
    idempotency_key: str,
    request_id: str,
    db: Session,
    enqueue: Callable[[int, str, str], object],
) -> dict:
    payload_hash = _hash_payload(text_value)

    row = (
        db.execute(CLAIM_JOB_SQL, {"key": idempotency_key, "hash": payload_hash})
        .mappings()
        .one()
    )
    db.commit()

    if not row["inserted"]:
        if row["payload_hash"] != payload_hash:
            logger.warning(
                "job_conflict",
                extra={"data": {"request_id": request_id, "job_id": row["id"]}},
            )
            raise JobConflictError("Idempotency-Key reused with different payload")

        logger.info(
            "job_replayed",
            extra={
                "data": {
                    "request_id": request_id,
                    "job_id": row["id"],
                    "status": row["status"],
                }
            },
        )
        return {
            "job_id": row["id"],
            "status": row["status"],
            "summary": row["summary"],
            "model": row["model"],
        }

    try:
        enqueue(row["id"], text_value, request_id)
    except Exception as exc:
        logger.exception(
            "job_enqueue_failed",
            extra={"data": {"request_id": request_id, "job_id": row["id"]}},
        )
        db.execute(text("DELETE FROM jobs WHERE id = :id"), {"id": row["id"]})
        db.commit()
        raise QueueUnavailableError("Failed to enqueue job") from exc

    logger.info(
        "job_queued",
        extra={"data": {"request_id": request_id, "job_id": row["id"]}},
    )
    return {
        "job_id": row["id"],
        "status": "queued",
        "summary": None,
        "model": None,
    }


def get_job_by_id(job_id: int, db: Session) -> dict | None:
    row = (
        db.execute(
            text("SELECT id, status, summary, model FROM jobs WHERE id = :id"),
            {"id": job_id},
        )
        .mappings()
        .first()
    )
    if row is None:
        return None
    return {
        "job_id": row["id"],
        "status": row["status"],
        "summary": row["summary"],
        "model": row["model"],
    }

def fail_stale_jobs(db: Session, stale_minutes: int = 5) -> list[int]:

    stale_ids = list(
    db.execute(FAIL_STALE_JOB_SQL, {"stale_minutes": stale_minutes})
    .scalars()
    .all()
)
    db.commit()

    if stale_ids:
        logger.info(
            "fail_stale_jobs",
            extra=
            {
                "data" : {
                    "job_ids": stale_ids, 
                    "count": len(stale_ids)
                        }
                    },
                )

    return stale_ids

def list_jobs(db: Session, status: str | None = None, 
              model: str | None = None, limit: int = 20, offset: int = 0) -> dict:

    total: int = db.execute(
        COUNT_JOBS_SQL,
        {"status": status, "model": model},
    ).scalar_one()

    rows = db.execute(
            LIST_JOBS_SQL,
            {"status": status, "model": model, "limit":limit, "offset":offset},
        ).mappings().all()
    items = [dict(r) for r in rows]
    
    logger.info(
            "list_jobs",
            extra={
                "data": {
                    "total": total,
                    "returned": len(items),
                    "status": status,
                    "model": model
                }
            },
        )
    return {
        "items": items,
        "total": total,
        "limit": limit,
        "offset": offset,
    }