"""Give the outbox a request_id column, and defaults that live in the database.

Until now the request id lived only inside the JSONB payload. The reconciler joins the ledger
to the outbox once a minute for every tenant, and `payload->>'request_id'` makes that a
sequential scan over the whole outbox: fine at ten rows, not fine at the size this table is
designed to reach (it is append-only until retention runs).

Backfill and index are separate statements on purpose, and the index is built CONCURRENTLY,
because this table is written to by every completed request and a plain CREATE INDEX takes a
lock that blocks those writes for the length of the build. CONCURRENTLY cannot run inside a
transaction, hence the `autocommit_block`.

The backfill tests the value with a regex rather than casting whatever is there: a payload
written by a future version might hold something that is not a uuid, and a migration that
raises halfway through is a worse outcome than a row left for the reconciler to ignore.

Two of the outbox's NOT NULL columns, `attempts` and `dead`, had their defaults only in the
ORM. Any INSERT that did not go through SQLAlchemy therefore failed on a not-null violation,
which is a strange thing for a queue table to do: psql, a migration, a repair script and a
test fixture are all legitimate writers. Defaults move into the schema, where a constraint's
companion belongs.

Revision ID: 0002
Revises: 0001
Create Date: 2026-07-22
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: Sequence[str] | None = None
depends_on: Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("outbox", sa.Column("request_id", UUID(as_uuid=True), nullable=True))
    op.alter_column("outbox", "attempts", server_default=sa.text("0"))
    op.alter_column("outbox", "dead", server_default=sa.text("false"))
    # Rows written before this migration keep their id in the payload. Reading it back out is
    # a one-off cost here so that nothing downstream ever has to know there were two formats.
    op.execute(
        """
        UPDATE outbox
        SET request_id = (payload->>'request_id')::uuid
        WHERE request_id IS NULL
          AND payload->>'request_id' ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-'
                                       '[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
        """
    )
    with op.get_context().autocommit_block():
        op.create_index(
            "ix_outbox_request_id",
            "outbox",
            ["request_id"],
            unique=False,
            postgresql_where=sa.text("request_id IS NOT NULL"),
            postgresql_concurrently=True,
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index("ix_outbox_request_id", table_name="outbox", postgresql_concurrently=True)
    op.alter_column("outbox", "dead", server_default=None)
    op.alter_column("outbox", "attempts", server_default=None)
    op.drop_column("outbox", "request_id")
