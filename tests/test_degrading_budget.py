"""The degraded budget path on a real Postgres, with Redis pointed at a dead port (ADR 0003).

A Redis client aimed at a closed port makes every Redis call raise deterministically, which is
a cleaner way to simulate "Redis is down" than stopping a container mid-test. The ledger is the
tenant's real budget state here, so these tests seed it with hold rows and check the Postgres
fallback reads them.
"""

import uuid
from collections.abc import Awaitable, Callable

import pytest
from prometheus_client import CollectorRegistry
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.budget import DegradingBudgetGate
from llm_meter.observability import Metrics
from llm_meter.redisops import BudgetGate

pytestmark = pytest.mark.integration


def _dead_gate(
    sessionmaker: async_sessionmaker[AsyncSession], metrics: Metrics
) -> DegradingBudgetGate:
    # Port 6390 has nothing listening, so every Redis call raises ConnectionError.
    dead_redis: Redis = Redis.from_url("redis://127.0.0.1:6390/0", socket_connect_timeout=1)
    return DegradingBudgetGate(
        redis_gate=BudgetGate(dead_redis),
        sessionmaker=sessionmaker,
        metrics=metrics,
        max_concurrency=8,
    )


async def _seed_hold(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: str, pico: int
) -> None:
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO ledger (tenant_id, request_id, kind, delta_pico_usd)"
                " VALUES (:t, :r, 'hold', :d)"
            ),
            {"t": uuid.UUID(tenant_id), "r": uuid.uuid4(), "d": pico},
        )


async def test_redis_down_reserve_is_enforced_via_postgres(
    sessionmaker: async_sessionmaker[AsyncSession],
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """The load-bearing test: with Redis down, a reservation within the ledger-derived budget
    is allowed and one beyond it is denied. Reddens if the FOR UPDATE / ledger SUM check is
    removed (the fallback would have nothing to enforce against)."""
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    gate = _dead_gate(sessionmaker, metrics)
    tenant = await make_tenant(budget_limit_pico_usd=1_000_000)

    # Fits: nothing used yet.
    within = await gate.reserve(
        tenant_id=tenant, request_id="r1", limit_pico_usd=1_000_000, estimate_pico_usd=600_000
    )
    assert within.allowed
    assert within.remaining_pico_usd == 1_000_000  # ledger empty until a hold is written

    # Seed an in-flight hold in the ledger, then a request that would exceed the limit is denied.
    await _seed_hold(sessionmaker, tenant, 900_000)
    beyond = await gate.reserve(
        tenant_id=tenant, request_id="r2", limit_pico_usd=1_000_000, estimate_pico_usd=200_000
    )
    assert not beyond.allowed
    assert beyond.remaining_pico_usd == 100_000

    # The degraded gauge was flipped on, read through the public registry API.
    assert registry.get_sample_value("llm_meter_gateway_degraded_mode", {}) == 1


async def test_redis_down_in_flight_holds_count_against_the_budget(
    sessionmaker: async_sessionmaker[AsyncSession],
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """The ledger stands in for the Redis reserved counter: an existing hold reduces what a
    new request may reserve, exactly as reserved would in the fast path."""
    metrics = Metrics(CollectorRegistry())
    gate = _dead_gate(sessionmaker, metrics)
    tenant = await make_tenant(budget_limit_pico_usd=1_000_000)

    await _seed_hold(sessionmaker, tenant, 700_000)
    fits = await gate.reserve(
        tenant_id=tenant, request_id="r1", limit_pico_usd=1_000_000, estimate_pico_usd=300_000
    )
    assert fits.allowed
    over = await gate.reserve(
        tenant_id=tenant, request_id="r2", limit_pico_usd=1_000_000, estimate_pico_usd=300_001
    )
    assert not over.allowed


async def test_redis_down_settle_and_release_are_noops_not_errors(
    sessionmaker: async_sessionmaker[AsyncSession],
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    metrics = Metrics(CollectorRegistry())
    gate = _dead_gate(sessionmaker, metrics)
    tenant = await make_tenant()

    settled = await gate.settle(tenant_id=tenant, request_id="r1", actual_cost_pico_usd=100)
    released = await gate.release(tenant_id=tenant, request_id="r1")
    assert settled.released_estimate_pico_usd == 0
    assert released.released_estimate_pico_usd == 0
