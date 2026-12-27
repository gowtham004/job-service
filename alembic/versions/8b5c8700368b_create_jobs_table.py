"""create jobs table

Revision ID: 8b5c8700368b
Revises: 
Create Date: 2026-12-27 13:14:14.147814

"""
from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = '8b5c8700368b'
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE jobs (
            id SERIAL PRIMARY KEY,
            idempotency_key VARCHAR(128) NOT NULL UNIQUE,
            payload_hash VARCHAR(64) NOT NULL,
            status VARCHAR(32) NOT NULL,
            summary TEXT,
            model VARCHAR(128),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            error_message TEXT
        );
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS jobs;")
