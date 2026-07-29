"""A BudgetPort that survives Redis being down by checking the ledger instead (ADR 0003).

The normal path is the Redis Lua gate. When a Redis call raises (the server is unreachable),
this falls back to Postgres: `SELECT ... FOR UPDATE` on the tenant row to serialize the check,
and `COALESCE(SUM(delta_pico_usd), 0)` over the ledger as `used`. Because the hold row is
written to the ledger immediately (before the provider call), that SUM already includes
in-flight reservations, so the ledger stands in for the Redis `reserved` counter while Redis
is gone.

The degraded check does NOT write the hold in its own transaction; the pipeline writes it a
step later, exactly as on the fast path. So a bounded overshoot is possible between one
request's check and its hold landing, capped by the semaphore and reconciled like the fast
path's declared drift. See ADR 0003, which was corrected to state this honestly.

settle and release also degrade: with Redis down there is nothing to update, and the ledger is
already authoritative, so they become no-ops rather than errors. The reconciler trues up the
Redis counters once it is back.
"""

import asyncio

from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.observability import Metrics
from llm_meter.redisops import BudgetGate, ReserveResult, SettleResult

__all__ = ["DegradingBudgetGate"]

_CHECK = text(
    """
    WITH locked AS (
        SELECT id FROM tenants WHERE id = :tenant FOR UPDATE
    )
    SELECT COALESCE(SUM(l.delta_pico_usd), 0) AS used
    FROM locked
    LEFT JOIN ledger l ON l.tenant_id = locked.id
    """
)


class DegradingBudgetGate:
    def __init__(
        self,
        *,
        redis_gate: BudgetGate,
        sessionmaker: async_sessionmaker[AsyncSession],
        metrics: Metrics,
        max_concurrency: int,
    ) -> None:
        self._redis = redis_gate
        self._sessionmaker = sessionmaker
        self._metrics = metrics
        self._semaphore = asyncio.Semaphore(max_concurrency)

    async def reserve(
        self, *, tenant_id: str, request_id: str, limit_pico_usd: int, estimate_pico_usd: int
    ) -> ReserveResult:
        try:
            result = await self._redis.reserve(
                tenant_id=tenant_id,
                request_id=request_id,
                limit_pico_usd=limit_pico_usd,
                estimate_pico_usd=estimate_pico_usd,
            )
        except RedisError:
            self._metrics.set_degraded(degraded=True)
            return await self._reserve_via_postgres(
                tenant_id=tenant_id,
                limit_pico_usd=limit_pico_usd,
                estimate_pico_usd=estimate_pico_usd,
            )
        else:
            self._metrics.set_degraded(degraded=False)
            return result

    async def _reserve_via_postgres(
        self, *, tenant_id: str, limit_pico_usd: int, estimate_pico_usd: int
    ) -> ReserveResult:
        # The semaphore stops a Redis outage from turning into a Postgres outage: overflow is
        # a deny (surfaced as 402/backpressure) rather than an unbounded queue.
        async with self._semaphore, self._sessionmaker() as session, session.begin():
            used = int((await session.execute(_CHECK, {"tenant": tenant_id})).scalar_one())
            remaining = limit_pico_usd - used
            allowed = used + estimate_pico_usd <= limit_pico_usd
        return ReserveResult(allowed=allowed, remaining_pico_usd=remaining, degraded=True)

    async def settle(
        self, *, tenant_id: str, request_id: str, actual_cost_pico_usd: int
    ) -> SettleResult:
        try:
            return await self._redis.settle(
                tenant_id=tenant_id,
                request_id=request_id,
                actual_cost_pico_usd=actual_cost_pico_usd,
            )
        except RedisError:
            # Redis is down; the ledger already recorded the truth. Nothing to release.
            self._metrics.set_degraded(degraded=True)
            return SettleResult(released_estimate_pico_usd=0, new_used_pico_usd=0)

    async def release(self, *, tenant_id: str, request_id: str) -> SettleResult:
        try:
            return await self._redis.release(tenant_id=tenant_id, request_id=request_id)
        except RedisError:
            self._metrics.set_degraded(degraded=True)
            return SettleResult(released_estimate_pico_usd=0, new_used_pico_usd=0)
