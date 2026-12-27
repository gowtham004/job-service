"""add jobs indexes

Revision ID: 6486e9daa71e
Revises: 8b5c8700368b
Create Date: 2026-12-27 13:19:00.000000

"""
from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = '6486e9daa71e'
down_revision: str | Sequence[str] | None = '8b5c8700368b'
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("""
        CREATE INDEX idx_jobs_processing_updated_at
        ON jobs (updated_at)
        WHERE status = 'processing';
    """)
    op.execute("""
        CREATE INDEX idx_jobs_status_model_id_desc
        ON jobs (status, model, id DESC);
    """)


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_jobs_status_model_id_desc;")
    op.execute("DROP INDEX IF EXISTS idx_jobs_processing_updated_at;")
