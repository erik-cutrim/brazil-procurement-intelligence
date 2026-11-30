"""ops schema, extensions and the Portuguese accent-insensitive text search configuration.

Revision ID: 0001
Revises:
Create Date: 2026-11-30
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.execute("CREATE EXTENSION IF NOT EXISTS unaccent")
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    # "Licitação" and "licitacao" must match: Portuguese stemming over unaccented words.
    op.execute("CREATE TEXT SEARCH CONFIGURATION public.pt_unaccent (COPY = pg_catalog.portuguese)")
    op.execute(
        "ALTER TEXT SEARCH CONFIGURATION public.pt_unaccent "
        "ALTER MAPPING FOR hword, hword_part, word WITH unaccent, portuguese_stem"
    )
    op.execute(
        """
        CREATE TABLE ops.publication (
            publication_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            gold_run_id text NOT NULL,
            silver_run_id text NOT NULL,
            gold_version text NOT NULL,
            kind text NOT NULL CHECK (kind IN ('production', 'sample')),
            status text NOT NULL CHECK (status IN ('published', 'failed')),
            started_at timestamptz NOT NULL,
            finished_at timestamptz NOT NULL,
            row_counts jsonb NOT NULL DEFAULT '{}'::jsonb,
            embedding_model text,
            error text
        )
        """
    )
    op.execute("CREATE INDEX publication_finished_idx ON ops.publication (finished_at DESC)")


def downgrade() -> None:
    op.execute("DROP TABLE ops.publication")
    op.execute("DROP TEXT SEARCH CONFIGURATION public.pt_unaccent")
