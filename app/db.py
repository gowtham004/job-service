from collections.abc import Generator
from datetime import datetime

from sqlalchemy import DateTime, Integer, String, Text, create_engine, func, text
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from app.config import settings

CLAIM_JOB_SQL = text("""
    INSERT INTO jobs (idempotency_key, payload_hash, status)
    VALUES (:key, :hash, 'queued')
    ON CONFLICT (idempotency_key) DO SELECT
    RETURNING id, payload_hash, status, summary, model, (OLD.id IS NULL) AS inserted
""")

FAIL_STALE_JOB_SQL = text (
        """UPDATE jobs 
        SET status =  'failed', updated_at = NOW(), error_message = 'worker_timeout' 
        WHERE status = 'processing' AND updated_at < NOW() - make_interval(mins => :stale_minutes) 
        RETURNING id""")

COUNT_JOBS_SQL = text("""
    SELECT COUNT(1) AS total
    FROM jobs
    WHERE (CAST(:status AS TEXT) IS NULL OR status = :status)
      AND (CAST(:model AS TEXT) IS NULL OR model = :model)
""")

LIST_JOBS_SQL = text("""
    Select id AS job_id, status, summary, model, error_message, updated_at from jobs 
    WHERE 
    (CAST(:status AS TEXT) IS NULL OR status = :status)
    AND (CAST(:model AS TEXT) IS NULL OR model = :model)
    ORDER BY id DESC
    LIMIT :limit OFFSET :offset
""")

DATABASE_URL = settings.database_url
engine = create_engine(DATABASE_URL, pool_pre_ping=True)

SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)


class Base(DeclarativeBase):
    pass


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    model: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


def init_db() -> None:
    Base.metadata.create_all(bind=engine)


def get_db() -> Generator[Session]:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

