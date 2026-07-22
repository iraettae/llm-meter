"""The schema. PostgreSQL is the source of truth; every table here is part of that claim.

Where an invariant can live in the database, it lives in the database, not in code that
promises to be careful: the sign of a ledger row matches its kind (CHECK), a request cannot
hold twice (UNIQUE), an idempotency key cannot charge twice (partial UNIQUE), a budget limit
cannot exceed what Redis Lua can compare exactly (CHECK against 2**53, ADR 0004).

Enum-like columns are TEXT plus a CHECK, not native PG enums, on purpose: adding a value to
a CHECK is one cheap migration, while ALTER TYPE ... ADD VALUE cannot run inside a
transaction block and complicates every tool in the chain. The set of kinds is small and
stable; the flexibility is worth more than the storage.

The migration under migrations/versions is written BY HAND and mirrors these models.
Alembic's autogenerate cannot detect partial indexes (alembic issue #750), so relying on it
here would silently drop the most load-bearing index in the schema. Drift between models and
migration is caught by an integration test that upgrades a real Postgres and compares.
"""

import datetime
import uuid

from sqlalchemy import (
    TIMESTAMP,
    BigInteger,
    Boolean,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from llm_meter.db.base import Base

__all__ = [
    "ApiKey",
    "LedgerEntry",
    "Outbox",
    "RequestLog",
    "Tenant",
    "UsageRollupHourly",
]

# 2**53: the largest integer Redis Lua (IEEE-754 double) compares exactly. ADR 0004.
_MAX_BUDGET_PICO_USD = 9_007_199_254_740_992


class Tenant(Base):
    __tablename__ = "tenants"
    __table_args__ = (
        CheckConstraint(
            f"budget_limit_pico_usd > 0 AND budget_limit_pico_usd <= {_MAX_BUDGET_PICO_USD}",
            name="budget_fits_redis_lua_double",
        ),
        CheckConstraint("default_max_tokens > 0", name="default_max_tokens_positive"),
        CheckConstraint("rate_limit_rps > 0", name="rate_limit_rps_positive"),
        CheckConstraint("rate_limit_tokens_per_minute > 0", name="rate_limit_tpm_positive"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")
    )
    name: Mapped[str] = mapped_column(Text, unique=True)
    #: Prepaid-balance semantics: SUM over the ledger is `used`, and used + reserved must
    #: stay under this. Capped at 2**53 because the comparison happens inside Redis Lua,
    #: where integers above that are no longer exact. Raising the cap has a known price
    #: (ADR 0004); period budgets are a possible later feature, recorded in Limitations.
    budget_limit_pico_usd: Mapped[int] = mapped_column(
        BigInteger,
        comment="Prepaid budget in pico_usd. <= 2**53 so Redis Lua compares it exactly.",
    )
    #: Applied when the client sends no max_tokens, which is the COMMON case, not the rare
    #: one. Without this, a pessimistic reserve at the model maximum eats the whole budget
    #: on the first request.
    default_max_tokens: Mapped[int] = mapped_column(Integer)
    rate_limit_rps: Mapped[int] = mapped_column(Integer)
    rate_limit_tokens_per_minute: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime.datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )


class ApiKey(Base):
    __tablename__ = "api_keys"
    __table_args__ = (
        CheckConstraint(
            "scopes <@ ARRAY['llm:invoke', 'usage:read']::text[] AND cardinality(scopes) > 0",
            name="scopes_known",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id"), index=True
    )
    #: The public lookup segment of `lm_<prefix>_<secret>`. Unique so auth fetches exactly
    #: one row and runs argon2 exactly once (see llm_meter.auth.keys).
    prefix: Mapped[str] = mapped_column(Text, unique=True)
    key_hash: Mapped[str] = mapped_column(
        Text, comment="argon2id hash of the FULL presented key. The key itself is never stored."
    )
    scopes: Mapped[list[str]] = mapped_column(ARRAY(Text))
    created_at: Mapped[datetime.datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )
    revoked_at: Mapped[datetime.datetime | None] = mapped_column(
        TIMESTAMP(timezone=True), default=None
    )


class LedgerEntry(Base):
    """Append-only. The migration adds ENABLE ALWAYS triggers that reject UPDATE, DELETE
    and TRUNCATE, and the app role gets no such grants. A superuser can still bypass all of
    it: this is a guard rail against our own code, not a security boundary (ADR 0004).
    """

    __tablename__ = "ledger"
    __table_args__ = (
        CheckConstraint(
            "kind IN ('hold', 'commit', 'refund')",
            name="kind_valid",
        ),
        # The sign IS the semantics: hold reserves (+), refund releases the exact hold (-),
        # commit records what the provider actually charged (>= 0, zero for a failed call).
        # With signs enforced, a tenant's usage is SUM(delta_pico_usd), no CASE expression.
        CheckConstraint(
            "(kind = 'hold' AND delta_pico_usd > 0)"
            " OR (kind = 'refund' AND delta_pico_usd < 0)"
            " OR (kind = 'commit' AND delta_pico_usd >= 0)",
            name="sign_matches_kind",
        ),
        CheckConstraint(
            "estimate_source IS NULL OR estimate_source IN ('tokenizer', 'heuristic')",
            name="estimate_source_valid",
        ),
        # Effectively-once per (request, kind) enforced by the database, not by hoping the
        # code never retries an INSERT: a request cannot hold twice or commit twice.
        UniqueConstraint("request_id", "kind", name="uq_ledger_request_id_kind"),
        # Covering index for the degraded-path aggregate (ADR 0003): with Redis down, the
        # budget check runs COALESCE(SUM(delta_pico_usd), 0) per tenant inside the request
        # transaction. INCLUDE lets that be an index-only scan.
        Index(
            "ix_ledger_tenant_id_id",
            "tenant_id",
            "id",
            postgresql_include=["delta_pico_usd"],
        ),
    )

    #: BIGINT identity, not UUID: ledger rows are ordered evidence, and the reconciler
    #: reasons about "rows since X" by a monotonic id.
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("tenants.id"))
    #: Groups the hold/commit/refund rows of one gateway request.
    request_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    kind: Mapped[str] = mapped_column(Text)
    delta_pico_usd: Mapped[int] = mapped_column(
        BigInteger,
        comment="Signed pico_usd (1e-12 USD). Integers only on the money path; ADR 0004.",
    )
    model: Mapped[str | None] = mapped_column(Text, default=None)
    #: Only meaningful on hold rows: how the reserved estimate was produced.
    estimate_source: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime.datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )


class RequestLog(Base):
    __tablename__ = "request_log"
    __table_args__ = (
        CheckConstraint(
            "estimate_source IS NULL OR estimate_source IN ('tokenizer', 'heuristic')",
            name="estimate_source_valid",
        ),
        # The idempotency backstop. Partial and per-tenant, and both words carry weight:
        # partial, because a plain UNIQUE over a nullable column does not constrain NULLs
        # (they are distinct by default), so requests without a key must not collide; and
        # per-tenant, because idempotency keys are client-generated and two tenants may
        # legitimately pick the same string. The Redis lock is the fast path; this index is
        # the last line that makes double-charging impossible, not just unlikely.
        Index(
            "uq_request_log_tenant_idempotency_key",
            "tenant_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
    )

    #: The gateway-assigned request id; ledger rows reference it.
    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("tenants.id"))
    api_key_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("api_keys.id"), default=None
    )
    idempotency_key: Mapped[str | None] = mapped_column(Text, default=None)
    #: SHA-256 of the canonical request body. Same key + different body is a 422, not a
    #: silent replay of the first result; this hash is what the 422 check compares.
    body_hash: Mapped[str] = mapped_column(Text)
    model: Mapped[str] = mapped_column(Text)
    stream: Mapped[bool] = mapped_column(Boolean, default=False)
    status_code: Mapped[int | None] = mapped_column(Integer, default=None)
    error: Mapped[str | None] = mapped_column(Text, default=None)
    estimated_prompt_tokens: Mapped[int | None] = mapped_column(Integer, default=None)
    estimate_source: Mapped[str | None] = mapped_column(Text, default=None)
    reported_prompt_tokens: Mapped[int | None] = mapped_column(Integer, default=None)
    reported_completion_tokens: Mapped[int | None] = mapped_column(Integer, default=None)
    reported_cached_tokens: Mapped[int | None] = mapped_column(Integer, default=None)
    #: The stored provider response, replayed verbatim to an idempotent retry of a
    #: completed request (the 4+1 idempotency table). Present only once completed_at is set.
    response_status: Mapped[int | None] = mapped_column(Integer, default=None)
    response_body: Mapped[dict[str, object] | None] = mapped_column(JSONB, default=None)
    created_at: Mapped[datetime.datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )
    completed_at: Mapped[datetime.datetime | None] = mapped_column(
        TIMESTAMP(timezone=True), default=None
    )


class UsageRollupHourly(Base):
    """Per-tenant money lives HERE, not in Prometheus labels: tenant_id in a metric label
    is a cardinality bomb, so dashboards show top-N + other while exact per-tenant numbers
    are a SQL query away. Maintained by the outbox worker, idempotently.
    """

    __tablename__ = "usage_rollup_hourly"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("tenants.id"), primary_key=True
    )
    hour_start: Mapped[datetime.datetime] = mapped_column(
        TIMESTAMP(timezone=True), primary_key=True
    )
    model: Mapped[str] = mapped_column(Text, primary_key=True)
    requests: Mapped[int] = mapped_column(BigInteger, default=0)
    prompt_tokens: Mapped[int] = mapped_column(BigInteger, default=0)
    completion_tokens: Mapped[int] = mapped_column(BigInteger, default=0)
    cached_tokens: Mapped[int] = mapped_column(BigInteger, default=0)
    cost_pico_usd: Mapped[int] = mapped_column(BigInteger, default=0)


class Outbox(Base):
    """The queue (ADR 0001). Written in the same transaction as the ledger commit; drained
    by the worker with FOR UPDATE SKIP LOCKED. at-least-once by construction, so every
    consumer of a row must be idempotent.
    """

    __tablename__ = "outbox"
    __table_args__ = (
        CheckConstraint("attempts >= 0", name="attempts_nonnegative"),
        # The claim query's index: WHERE processed_at IS NULL AND NOT dead AND
        # next_retry_at <= now() ORDER BY id. Partial, so it stays the size of the
        # unprocessed tail, not of the whole history. It does NOT make the processed_at
        # UPDATE a HOT update (predicate columns count as indexed); that is fine and
        # documented rather than wished away.
        Index(
            "ix_outbox_pending",
            "id",
            postgresql_where=text("processed_at IS NULL AND NOT dead"),
        ),
        # The reconciler's join. Partial on NOT NULL because rows without a request are not
        # reachable through it and would only make the index bigger.
        Index(
            "ix_outbox_request_id", "request_id", postgresql_where=text("request_id IS NOT NULL")
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    kind: Mapped[str] = mapped_column(Text)
    #: Denormalised out of the payload so the reconciler can join on it. A JSONB expression
    #: would work and would be a sequential scan; the reconciler runs every minute over every
    #: tenant, which is exactly where that stops being acceptable. Nullable because a future
    #: outbox kind need not be about a single request.
    request_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), nullable=True, default=None
    )
    payload: Mapped[dict[str, object]] = mapped_column(JSONB)
    created_at: Mapped[datetime.datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )
    #: Set in the same transaction as the row's side effects. NULL means pending. Kept
    #: (rather than DELETE) for replay and audit; a retention job is stage 3's problem and
    #: is recorded there, because otherwise this table grows forever.
    processed_at: Mapped[datetime.datetime | None] = mapped_column(
        TIMESTAMP(timezone=True), default=None
    )
    #: server_default, not just default: a queue table is written to by more than the ORM
    #: (repair scripts, psql, fixtures), and a NOT NULL column whose default exists only in
    #: Python rejects every one of those writers.
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    next_retry_at: Mapped[datetime.datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )
    last_error: Mapped[str | None] = mapped_column(Text, default=None)
    #: Poison-pill flag: set after the retry budget is exhausted, so one bad row cannot
    #: wedge the queue forever. Dead rows are visible, not deleted.
    dead: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
