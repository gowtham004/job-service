import os

# Must run before any app.* imports so pydantic-settings points at the test DB
os.environ["DATABASE_URL"] = (
    "postgresql+pg8000://appuser:apppassword@localhost:5433/jobservice_test"
)

import pytest
from sqlalchemy import text

from app.config import settings
from app.db import SessionLocal

os.environ["API_KEY"] = "test-api-key"
os.environ["RATE_LIMIT_REQUESTS"] = "1000"

@pytest.fixture(scope="session", autouse=True)
def verify_test_database():
    assert "jobservice_test" in settings.database_url, (
        f"Refusing to run tests against non-test DB: {settings.database_url}"
    )


@pytest.fixture(autouse=True)
def clean_jobs_table():
    db = SessionLocal()
    try:
        db.execute(text("TRUNCATE TABLE jobs RESTART IDENTITY;"))
        db.commit()
    finally:
        db.close()
    yield
