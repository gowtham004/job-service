import time
import uuid
from collections.abc import Callable
from datetime import datetime
from typing import Literal

import redis
from fastapi import (
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    status,
)
from pydantic import BaseModel, Field, field_validator
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.config import settings
from app.db import get_db
from app.logging_config import get_logger
from app.security import enforce_rate_limit
from app.service import (
    JobConflictError,
    QueueUnavailableError,
    get_job_by_id,
    list_jobs,
    submit_analysis_job,
)
from app.worker import analyze_job_task

app = FastAPI()
logger = get_logger(__name__)

class HealthResponse(BaseModel):
    status: str

class ReadyResponse(BaseModel):
    status: str
    database: str
    redis: str

def check_db(db: Session) -> bool:
    try:
        db.execute(text("select 1"))
        return True
    except SQLAlchemyError as exc:
        logger.error(
    "readiness_check_failed",
    extra={"data": {"dependency": "database", "error": type(exc).__name__}},
)
        return False

def check_redis() -> bool:
    client = redis.Redis.from_url(
        settings.redis_url,
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
    )
    try:
        client.ping()
        return True
    except RedisError as exc:
        logger.error(
            "readiness_check_failed",
            extra={"data": {"dependency": "redis", "error": type(exc).__name__}},
        )
        return False
    finally:
        client.close()

@app.get("/health", response_model=HealthResponse)
def health():
    return HealthResponse(status="ok")


@app.get("/ready", response_model=ReadyResponse)
def ready(response: Response, db: Session = Depends(get_db)):
    db_ok = check_db(db)
    redis_ok = check_redis()
    if not (db_ok and redis_ok):
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        overall = "not_ready"
    else:
        overall = "ready"

    return ReadyResponse(
        status=overall,
        database="ok" if db_ok else "error",
        redis="ok" if redis_ok else "error",
    )

@app.middleware("http")
async def request_logging_middleware(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request.state.request_id = request_id
    start = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["X-Request-ID"] = request_id
        return response
    finally:
        duration_ms = round((time.perf_counter() - start) * 1000, 2)
        logger.info(
            "http_request",
            extra={
                "data": {
                    "request_id": request_id,
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": status_code,
                    "duration_ms": duration_ms,
                }
            },
        )


class AnalyzeRequest(BaseModel):
    text: str = Field(..., max_length=2000)

    @field_validator("text", mode="after")
    @classmethod
    def valid_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Empty string")
        return value


class JobResponse(BaseModel):
    job_id: int
    status: str
    summary: str | None = None
    model: str | None = None

class JobListItem(JobResponse):
    error_message: str | None = None
    updated_at: datetime

class JobListResponse(BaseModel):
    items: list[JobListItem]
    total: int
    limit: int
    offset: int


def get_enqueue() -> Callable[[int, str, str], object]:
    return analyze_job_task.delay


@app.post("/v1/analyze", response_model=JobResponse, status_code=status.HTTP_202_ACCEPTED)
def query_text(
    request: Request,
    payload: AnalyzeRequest,
    response: Response,
    enqueue: Callable[[int, str, str], object] = Depends(get_enqueue),
    idempotency_key: str = Header(..., alias="Idempotency-Key", min_length=1, max_length=128),
    db: Session = Depends(get_db),
):
    try:
        result = submit_analysis_job(
            text_value=payload.text,
            idempotency_key=idempotency_key,
            request_id=request.state.request_id,
            db=db,
            enqueue=enqueue,
        )
    except JobConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except QueueUnavailableError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc

    if result["status"] == "completed":
        response.status_code = status.HTTP_200_OK

    return JobResponse(**result)


@app.get("/v1/jobs/{job_id}", response_model=JobResponse,dependencies=[Depends(enforce_rate_limit)])
def read_job(job_id: int, db: Session = Depends(get_db)):
    job = get_job_by_id(job_id, db)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    return JobResponse(**job)


@app.get("/v1/jobs", response_model=JobListResponse, dependencies=[Depends(enforce_rate_limit)])
def get_list_jobs(
    status: Literal["queued", "processing", "completed", "failed"] | None = None,
    model: str | None = None,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db)
):
    result = list_jobs(db, status=status, model=model, limit=limit, offset=offset)
    
    return JobListResponse(**result)