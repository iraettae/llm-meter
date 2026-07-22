"""The migration, verified offline through alembic's `--sql` mode.

This does not replace running the migration against a real Postgres (that is an
integration test); it catches the cheaper and likelier failure first: someone edits the
migration and silently drops load-bearing DDL. Every assertion here is a piece of schema
that an ADR depends on, so removing the fix removes a line from this list and the test
names which guarantee died.
"""

import io
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config

_REPO_ROOT = Path(__file__).parents[1]


def _render(revision_range: str) -> str:
    buf = io.StringIO()
    cfg = Config(toml_file=_REPO_ROOT / "pyproject.toml", output_buffer=buf)
    command.upgrade(cfg, revision_range, sql=True)
    return buf.getvalue()


def _render_downgrade(revision_range: str) -> str:
    buf = io.StringIO()
    cfg = Config(toml_file=_REPO_ROOT / "pyproject.toml", output_buffer=buf)
    command.downgrade(cfg, revision_range, sql=True)
    return buf.getvalue()


@pytest.fixture(scope="module")
def upgrade_sql() -> str:
    return _render("head")


@pytest.mark.parametrize(
    ("guarantee", "ddl"),
    [
        # ADR 0004: the idempotency backstop is a PARTIAL unique index. A plain UNIQUE over
        # the nullable column would be wrong in a documented way.
        ("idempotency partial unique index", "WHERE idempotency_key IS NOT NULL"),
        # ...and it is per-tenant, because idempotency keys are client-generated.
        ("idempotency key is per tenant", "ON request_log (tenant_id, idempotency_key)"),
        # The reasoning lives IN the migration, not only in a doc.
        ("comment on the index", "COMMENT ON INDEX uq_request_log_tenant_idempotency_key"),
        # ADR 0004: Redis Lua compares doubles; budgets above 2**53 would compare wrong.
        ("budget capped at 2**53", "budget_limit_pico_usd <= 9007199254740992"),
        # The sign IS the semantics: usage is a plain SUM because signs are enforced.
        ("ledger sign matches kind", "ck_ledger_sign_matches_kind"),
        # Effectively-once per (request, kind), enforced by the database.
        ("no double hold/commit", "uq_ledger_request_id_kind"),
        # ADR 0004: append-only survives session_replication_role='replica'.
        ("trigger survives replica mode", "ENABLE ALWAYS TRIGGER"),
        # RAISE, not RETURN NULL: a silently swallowed UPDATE is the worst ledger failure.
        ("mutation raises loudly", "ledger is append-only"),
        # TRUNCATE does not fire row triggers; it needs its own statement trigger.
        ("truncate is also blocked", "BEFORE TRUNCATE ON ledger"),
        # ADR 0003: the degraded budget check aggregates the ledger; INCLUDE makes it an
        # index-only scan.
        ("covering index for degraded path", "INCLUDE (delta_pico_usd)"),
        # ADR 0001: the claim query's partial index, sized by the unprocessed tail.
        ("outbox pending partial index", "processed_at IS NULL AND NOT dead"),
        # Ledger ids are ordered evidence; identity, not UUID.
        ("ledger id is monotonic", "GENERATED ALWAYS AS IDENTITY"),
        # Scopes are constrained in the database, not just validated in code.
        ("api key scopes are closed-world", "ck_api_keys_scopes_known"),
        # 0002: the reconciler joins the ledger to the outbox on request_id, not on a JSONB
        # expression that would sequential-scan.
        ("outbox has a request_id column", "ADD COLUMN request_id UUID"),
        # ...backfilled from the payload for rows written before the column existed.
        ("old rows are backfilled", "SET request_id = (payload->>'request_id')::uuid"),
        # ...and the index the join uses is partial on NOT NULL.
        ("request_id index is partial", "WHERE request_id IS NOT NULL"),
    ],
)
def test_upgrade_contains_the_load_bearing_ddl(upgrade_sql: str, guarantee: str, ddl: str) -> None:
    assert ddl in upgrade_sql, f"missing from migration: {guarantee}"


def test_the_request_id_index_is_built_without_locking_the_queue() -> None:
    """CONCURRENTLY, because the outbox is on the request path: a plain CREATE INDEX takes a
    lock that blocks every completed request for the length of the build. That it renders at
    all also proves the autocommit_block did its job, since CONCURRENTLY cannot run in a
    transaction."""
    assert "CREATE INDEX CONCURRENTLY" in _render("0001:0002")


def test_migration_is_reversible() -> None:
    """`downgrade` must drop everything `upgrade` created, triggers and function included."""
    sql = _render_downgrade("head:base")
    for ddl in [
        "DROP INDEX CONCURRENTLY",  # 0002's request_id index comes off first
        "DROP TABLE outbox",
        "DROP TABLE usage_rollup_hourly",
        "DROP TABLE request_log",
        "DROP TRIGGER trg_ledger_no_truncate ON ledger",
        "DROP TRIGGER trg_ledger_append_only ON ledger",
        "DROP FUNCTION ledger_append_only()",
        "DROP TABLE ledger",
        "DROP TABLE api_keys",
        "DROP TABLE tenants",
    ]:
        assert ddl in sql
    # ...and in dependency order: children before the tables they reference.
    assert sql.index("DROP TABLE request_log") < sql.index("DROP TABLE api_keys")
    assert sql.index("DROP TABLE api_keys") < sql.index("DROP TABLE tenants")
    assert sql.index("DROP TRIGGER trg_ledger_append_only") < sql.index("DROP TABLE ledger")


def test_models_and_migration_agree_on_table_names() -> None:
    """A cheap offline drift check: every model table appears in the rendered SQL.

    The real drift check (upgrade a live Postgres, compare against Base.metadata) is an
    integration test; this one only catches the crude failure of adding a model and
    forgetting the migration entirely.
    """
    from llm_meter.db import Base

    sql = _render("head")
    for table_name in Base.metadata.tables:
        assert f"CREATE TABLE {table_name}" in sql, f"model {table_name} missing from migration"
