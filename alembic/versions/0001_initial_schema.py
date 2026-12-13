"""Initial URL shortener and analytics schema.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-13

"""
from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = "0001_initial_schema"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE urls (
            id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            code VARCHAR(16) NOT NULL UNIQUE,
            original_url TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            expires_at TIMESTAMPTZ NOT NULL
        );
        """
    )

    op.execute(
        """
        CREATE TABLE click_events (
            event_id TEXT PRIMARY KEY,
            code VARCHAR(16) NOT NULL,
            clicked_at TIMESTAMPTZ NOT NULL,
            referrer TEXT,
            user_agent TEXT
        );
        """
    )

    op.execute(
        """
        CREATE INDEX idx_click_events_code_clicked_at
            ON click_events (code, clicked_at DESC);
        """
    )

    op.execute(
        """
        CREATE TABLE click_hourly (
            code VARCHAR(16) NOT NULL,
            hour TIMESTAMPTZ NOT NULL,
            clicks BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (code, hour)
        );
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS click_hourly;")
    op.execute("DROP TABLE IF EXISTS click_events;")
    op.execute("DROP TABLE IF EXISTS urls;")
