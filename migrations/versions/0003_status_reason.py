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


MAX_DESCRIPTION = 500  # TopicProfile.description max_length (contracts/topics.py)


def upgrade() -> None:
    op.add_column("topics", sa.Column("status_reason", sa.Text))
    op.add_column("sources", sa.Column("status_reason", sa.Text))
    # Data fix: profiles stored under 0002 had no description cap. Over-long descriptions
    # would now fail TopicProfile validation on read (topic skipped by the registry, 500 on
    # GET /v1/topics/{id}, profiler DLQ). Truncate both copies to the new cap.
    op.execute(
        sa.text(
            "UPDATE topic_profiles "
            "SET description = left(description, :n) "
            "WHERE description IS NOT NULL AND length(description) > :n"
        ).bindparams(n=MAX_DESCRIPTION)
    )
    op.execute(
        sa.text(
            "UPDATE topic_profiles "
            "SET profile = jsonb_set(profile, '{description}', "
            "to_jsonb(left(profile->>'description', :n))) "
            "WHERE length(profile->>'description') > :n"
        ).bindparams(n=MAX_DESCRIPTION)
    )


def downgrade() -> None:
    # The description truncation is not reversible (and needs no reversal).
    op.drop_column("sources", "status_reason")
    op.drop_column("topics", "status_reason")
