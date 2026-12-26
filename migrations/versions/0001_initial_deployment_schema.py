"""Create application schema and upgrade legacy SQLite databases safely."""

from alembic import op

from app.database import upgrade_schema


revision = "0001_initial_deployment_schema"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    upgrade_schema(op.get_bind())


def downgrade() -> None:
    raise RuntimeError(
        "The initial schema migration is intentionally irreversible; restore a backup instead."
    )
