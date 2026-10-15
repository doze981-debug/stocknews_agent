"""status reasons: why a topic is in error / why a source was disabled

Revision ID: 0003
Revises: 0002
"""

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("topics", sa.Column("status_reason", sa.Text))
    op.add_column("sources", sa.Column("status_reason", sa.Text))


def downgrade() -> None:
    op.drop_column("sources", "status_reason")
    op.drop_column("topics", "status_reason")
