"""Draining the outbox: the queue is the table (ADR 0001).

The delivery guarantee is at-least-once, and the whole design follows from taking that
seriously rather than hoping the happy path holds.

**Claiming.** One `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)` per batch. The
claim commits on its own and pushes `next_retry_at` into the future by a lease: between the
claim and the result, the row is invisible to the other workers, so two replicas never work
the same row at once, and if this process dies the lease simply expires and someone else picks
it up. `attempts` is incremented in the claim, so a row that kills the worker every time still
counts its attempts and eventually goes `dead` instead of wedging the queue forever.

**The order of the two side effects is the load-bearing part.**

1. Redis first. Releasing the reservation is idempotent by construction: `settle.lua` is a
   compare-and-delete on the reservation marker, so a replay finds no marker and returns 0.
2. Postgres second, and the rollup UPDATE and the `processed_at` stamp go in ONE transaction.
   That is what makes the rollup exactly-once: a rollup that committed has a `processed_at`
   next to it, so the row is never seen again, and a rollup that did not commit left no trace
   to double.

Reversing these two is the classic bug. Stamp `processed_at` first and a crash before the
Redis call loses the release permanently: the row will never be claimed again, and the tenant
is short of budget until a human notices. This way round, a crash costs one replayed no-op.
"""

import asyncio
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.observability import Metrics, get_logger, get_tracer, link_from_traceparent
from llm_meter.outbox import (
    OUTBOX_KIND_SETTLE,
    SettlementInstruction,
    UnknownPayloadError,
    parse_settlement,
)
from llm_meter.worker.ports import BudgetSettlePort

__all__ = ["ClaimedRow", "OutboxWorker"]

_log = get_logger("llm_meter.worker")
_TRACER = get_tracer("llm_meter.worker")

#: How long a claimed row stays invisible to other workers. Generous against the work itself
#: (one Redis round trip and one small transaction) and short enough that a killed worker's
#: rows come back quickly. Also the floor on how long a crash can delay a settlement.
DEFAULT_LEASE_SECONDS = 30

#: After this many attempts a row is `dead`: kept, visible, and out of the way. Poison rows
#: exist (a payload from a future version, a tenant deleted underneath us), and one of them
#: must not be able to block every row behind it.
MAX_ATTEMPTS = 8

#: Exponential, capped. The cap matters more than the curve: an outbox row is a settlement
#: the tenant is waiting on, so backing off to hours would be worse than the failure.
_BACKOFF_BASE_SECONDS = 2
_BACKOFF_CAP_SECONDS = 300


@dataclass(frozen=True, slots=True)
class ClaimedRow:
    row_id: int
    kind: str
    payload: dict[str, object]
    #: Already incremented by the claim, so this is the number of this attempt, not of the
    #: ones before it. The backoff and the poison-pill threshold both read it that way.
    attempts: int


_CLAIM_SQL = text(
    """
    UPDATE outbox SET
        attempts = attempts + 1,
        next_retry_at = now() + make_interval(secs => :lease)
    WHERE id IN (
        SELECT id FROM outbox
        WHERE processed_at IS NULL AND NOT dead AND next_retry_at <= now()
        ORDER BY id
        FOR UPDATE SKIP LOCKED
        LIMIT :batch
    )
    RETURNING id, kind, payload, attempts
    """
)

#: The rollup and the stamp, together. `ON CONFLICT DO UPDATE` because two requests in the
#: same hour for the same model share a row, and the first one has to create it.
_ROLLUP_SQL = text(
    """
    INSERT INTO usage_rollup_hourly (
        tenant_id, hour_start, model, requests, prompt_tokens, completion_tokens,
        cached_tokens, cost_pico_usd
    )
    SELECT :tenant_id, date_trunc('hour', o.created_at), :model,
           :requests, :prompt_tokens, :completion_tokens, :cached_tokens, :cost
    FROM outbox o WHERE o.id = :row_id
    ON CONFLICT (tenant_id, hour_start, model) DO UPDATE SET
        requests = usage_rollup_hourly.requests + EXCLUDED.requests,
        prompt_tokens = usage_rollup_hourly.prompt_tokens + EXCLUDED.prompt_tokens,
        completion_tokens = usage_rollup_hourly.completion_tokens + EXCLUDED.completion_tokens,
        cached_tokens = usage_rollup_hourly.cached_tokens + EXCLUDED.cached_tokens,
        cost_pico_usd = usage_rollup_hourly.cost_pico_usd + EXCLUDED.cost_pico_usd
    """
)

_MARK_PROCESSED_SQL = text("UPDATE outbox SET processed_at = now() WHERE id = :row_id")

_FAIL_SQL = text(
    """
    UPDATE outbox SET
        last_error = :error,
        dead = :dead,
        next_retry_at = now() + make_interval(secs => :backoff)
    WHERE id = :row_id
    """
)


class OutboxWorker:
    """Drains `outbox`. One instance per process; safe to run many.

    The hour a request lands in comes from `outbox.created_at` inside the rollup statement,
    not from the worker's clock. A row processed at 09:00:02 after a two-minute outage belongs
    to the 08:00 hour, and the database is the only participant that still knows that.
    """

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        budget: BudgetSettlePort,
        *,
        batch_size: int = 64,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        metrics: Metrics | None = None,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._budget = budget
        self._batch_size = batch_size
        self._lease_seconds = lease_seconds
        self._metrics = metrics

    async def drain_once(self) -> int:
        """Claim one batch and process it. Returns how many rows were handled."""
        rows = await self._claim()
        for row in rows:
            await self._process(row)
        return len(rows)

    async def run(self, *, idle_sleep_seconds: float = 0.2) -> None:
        """Poll until cancelled. An empty batch sleeps; a full one comes straight back, so a
        backlog drains at the speed of the database rather than of the poll interval."""
        while True:
            try:
                handled = await self.drain_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                _log.exception("outbox_drain_failed")
                handled = 0
            if handled < self._batch_size:
                await asyncio.sleep(idle_sleep_seconds)

    async def _claim(self) -> list[ClaimedRow]:
        async with self._sessionmaker() as session, session.begin():
            result = await session.execute(
                _CLAIM_SQL, {"lease": self._lease_seconds, "batch": self._batch_size}
            )
            return [
                ClaimedRow(row_id=r[0], kind=r[1], payload=r[2], attempts=r[3])
                for r in result.all()
            ]

    async def _process(self, row: ClaimedRow) -> None:
        try:
            instruction = self._instruction_for(row)
            await self._settle(row, instruction)
        except UnknownPayloadError as exc:
            # Not retryable: the next attempt would fail identically. Dead immediately, so it
            # stops being claimed, and visible, so it can be found and looked at.
            await self._fail(row, str(exc), dead=True)
            _log.error("outbox_row_poison", row_id=row.row_id, error=str(exc))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            dead = row.attempts >= MAX_ATTEMPTS
            await self._fail(row, f"{type(exc).__name__}: {exc}", dead=dead)
            _log.warning(
                "outbox_row_failed",
                row_id=row.row_id,
                attempts=row.attempts,
                dead=dead,
                error=str(exc),
            )

    @staticmethod
    def _instruction_for(row: ClaimedRow) -> SettlementInstruction:
        if row.kind != OUTBOX_KIND_SETTLE:
            raise UnknownPayloadError(f"unknown outbox kind {row.kind!r}")
        return parse_settlement(row.payload)

    async def _settle(self, row: ClaimedRow, instruction: SettlementInstruction) -> None:
        # budget.commit: the settlement span, LINKED to the request trace rather than
        # parented to it. A parent would claim to live inside the request's lifetime, and this
        # runs in a different process after the request returned; a link points back without
        # lying about time. context=None gives the span its own trace; the link is the thread
        # back to the original request. A row with no traceparent (an old row, or one written
        # outside a trace) links to nothing and the span stands alone, honestly.
        link = link_from_traceparent(instruction.traceparent)
        span = _TRACER.start_span(
            "budget.commit",
            context=None,
            links=[link] if link is not None else (),
            attributes={
                "llm_meter.tenant_id": instruction.tenant_id,
                "llm_meter.model": instruction.model,
                "llm_meter.cost.reported_pico_usd": instruction.actual_pico_usd,
                "llm_meter.linked": link is not None,
            },
        )
        try:
            # (1) Redis, idempotent by construction. A replay finds no reservation marker and
            # releases nothing, which is why this can safely run before the durable stamp.
            result = await self._budget.settle(
                tenant_id=instruction.tenant_id,
                request_id=instruction.request_id,
                actual_cost_pico_usd=instruction.actual_pico_usd,
            )
            if result.was_replay:
                _log.info(
                    "outbox_settle_replayed", row_id=row.row_id, request_id=instruction.request_id
                )

            # (2) Postgres, rollup and stamp in one transaction. Either both or neither.
            async with self._sessionmaker() as session, session.begin():
                await session.execute(
                    _ROLLUP_SQL,
                    {
                        "row_id": row.row_id,
                        "tenant_id": instruction.tenant_id,
                        "model": instruction.model,
                        "requests": 1 if instruction.counts_as_request else 0,
                        "prompt_tokens": instruction.prompt_tokens,
                        "completion_tokens": instruction.completion_tokens,
                        "cached_tokens": instruction.cached_tokens,
                        "cost": instruction.actual_pico_usd,
                    },
                )
                await session.execute(_MARK_PROCESSED_SQL, {"row_id": row.row_id})
        finally:
            span.end()

        if self._metrics is not None:
            self._metrics.record_outbox_processed(replayed=result.was_replay)

    async def _fail(self, row: ClaimedRow, error: str, *, dead: bool) -> None:
        backoff = min(_BACKOFF_BASE_SECONDS**row.attempts, _BACKOFF_CAP_SECONDS)
        async with self._sessionmaker() as session, session.begin():
            await session.execute(
                _FAIL_SQL,
                {"row_id": row.row_id, "error": error[:1000], "dead": dead, "backoff": backoff},
            )
        if self._metrics is not None:
            self._metrics.record_outbox_failed(dead=dead)
