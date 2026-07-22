"""The reconciler against a real Postgres and a real Redis.

`test_single_tick_across_two_instances` is the one ADR 0001 named: two replicas tick at the
same moment and exactly one does the work, because the mutual exclusion is a transactional
advisory lock rather than an instruction in a runbook to start only one scheduler.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable

import pytest
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.redisops import BudgetGate
from llm_meter.redisops.scripts import budget_reserved_key, budget_used_key
from llm_meter.worker import Reconciler

pytestmark = pytest.mark.integration

HOLD = 5_000_000_000


@pytest.fixture(autouse=True)
async def _empty_outbox(sessionmaker: async_sessionmaker[AsyncSession]) -> AsyncIterator[None]:
    async with sessionmaker() as session, session.begin():
        await session.execute(text("DELETE FROM outbox"))
    yield


@pytest.fixture
async def redis(redis_url: str) -> AsyncIterator[Redis]:
    client: Redis = Redis.from_url(redis_url)
    await client.flushall()
    yield client
    await client.aclose()


async def _counters(redis: Redis, tenant_id: str) -> tuple[int, int]:
    used, reserved = await redis.mget(budget_used_key(tenant_id), budget_reserved_key(tenant_id))
    return int(used or 0), int(reserved or 0)


async def _write_hold(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: str,
    request_id: str,
    *,
    age_seconds: int = 0,
) -> None:
    """A hold, optionally back-dated.

    Back-dating rather than sleeping: the abandon cutoff is fifteen minutes, and a test that
    waited it out would be a test nobody runs.
    """
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO ledger (tenant_id, request_id, kind, delta_pico_usd, model,"
                " created_at)"
                " VALUES (:t, :r, 'hold', :d, 'gpt-5.4', now() - make_interval(secs => :age))"
            ),
            {
                "t": uuid.UUID(tenant_id),
                "r": uuid.UUID(request_id),
                "d": HOLD,
                "age": age_seconds,
            },
        )


async def test_a_quiet_tenant_has_no_drift(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """The control case. A tick over a tenant with nothing happening must report zero and
    must not "repair" anything, or every later assertion here means nothing."""
    tenant_id = await make_tenant()
    report = await Reconciler(sessionmaker, BudgetGate(redis)).tick()

    assert report.ran
    mine = [t for t in report.tenants if t.tenant_id == tenant_id]
    assert mine and mine[0].drift_pico_usd == 0
    assert await _counters(redis, tenant_id) == (0, 0)


async def test_a_pending_outbox_row_is_lag_not_drift(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """The mistake that would make this whole module harmful.

    A request that finished but whose outbox row is still pending has money reserved in Redis
    and a commit in the ledger. Naively that looks like drift, and "repairing" it would settle
    the reservation behind the worker's back; the worker would then settle it again and the
    tenant would be charged twice. The truth query counts an unprocessed row as still
    reserved, so this reports zero.
    """
    tenant_id = await make_tenant()
    request_id = str(uuid.uuid4())
    gate = BudgetGate(redis)
    await gate.reserve(
        tenant_id=tenant_id, request_id=request_id, limit_pico_usd=10**15, estimate_pico_usd=HOLD
    )
    await _write_hold(sessionmaker, tenant_id, request_id)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO outbox (kind, request_id, payload)"
                " VALUES ('budget_settle', :r, '{}'::jsonb)"
            ),
            {"r": uuid.UUID(request_id)},
        )

    report = await Reconciler(sessionmaker, gate).tick()

    mine = next(t for t in report.tenants if t.tenant_id == tenant_id)
    assert mine.drift_pico_usd == 0, "a worker that is behind is not a worker that is wrong"
    assert await _counters(redis, tenant_id) == (0, HOLD), "the reservation was left alone"


async def test_an_abandoned_hold_is_returned_to_the_tenant(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """A process died between the hold and the finalize. Without this, the money is reserved
    forever and the tenant slowly loses their budget to crashes."""
    tenant_id = await make_tenant()
    request_id = str(uuid.uuid4())
    gate = BudgetGate(redis)
    await gate.reserve(
        tenant_id=tenant_id, request_id=request_id, limit_pico_usd=10**15, estimate_pico_usd=HOLD
    )
    # Old enough to be abandoned, and with no outbox row: nothing will ever finalize it.
    await _write_hold(sessionmaker, tenant_id, request_id, age_seconds=1000)

    report = await Reconciler(sessionmaker, gate, abandon_after_seconds=900).tick()

    mine = next(t for t in report.tenants if t.tenant_id == tenant_id)
    assert mine.abandoned_holds_released == 1
    assert await _counters(redis, tenant_id) == (0, 0), "the tenant has their money back"
    assert mine.drift_pico_usd == 0


async def test_a_fresh_hold_is_not_mistaken_for_an_abandoned_one(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """The other half of the cutoff. A slow stream still running must keep its reservation, or
    the reconciler becomes a way for long requests to overspend."""
    tenant_id = await make_tenant()
    request_id = str(uuid.uuid4())
    gate = BudgetGate(redis)
    await gate.reserve(
        tenant_id=tenant_id, request_id=request_id, limit_pico_usd=10**15, estimate_pico_usd=HOLD
    )
    await _write_hold(sessionmaker, tenant_id, request_id, age_seconds=60)

    report = await Reconciler(sessionmaker, gate, abandon_after_seconds=900).tick()

    mine = next(t for t in report.tenants if t.tenant_id == tenant_id)
    assert mine.abandoned_holds_released == 0
    assert await _counters(redis, tenant_id) == (0, HOLD)


async def test_counter_mass_with_no_ledger_row_is_corrected(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """The failure no per-request repair can see: the Lua reservation succeeded and the
    process died before writing the hold, so there is nothing in the ledger to find. Only the
    aggregate comparison catches it, and only because the correction is a delta."""
    tenant_id = await make_tenant()
    gate = BudgetGate(redis)
    await gate.reserve(
        tenant_id=tenant_id,
        request_id=str(uuid.uuid4()),
        limit_pico_usd=10**15,
        estimate_pico_usd=HOLD,
    )
    assert await _counters(redis, tenant_id) == (0, HOLD)

    report = await Reconciler(sessionmaker, gate).tick()

    mine = next(t for t in report.tenants if t.tenant_id == tenant_id)
    assert mine.drift_pico_usd == HOLD, "Redis held money the ledger never knew about"
    assert await _counters(redis, tenant_id) == (0, 0)

    # And the next tick is clean: the repair converged rather than oscillating.
    second = await Reconciler(sessionmaker, gate).tick()
    assert next(t for t in second.tenants if t.tenant_id == tenant_id).drift_pico_usd == 0


async def test_single_tick_across_two_instances(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """ADR 0001's named test. Two replicas, one tick.

    Goes red if `pg_try_advisory_xact_lock` leaves `Reconciler.tick`: both instances then run,
    each computes a correction from its own snapshot, and both apply it. The second
    correction is applied to counters the first already fixed, so the repair itself becomes
    the drift.
    """
    await make_tenant()
    gate = BudgetGate(redis)
    one = Reconciler(sessionmaker, gate)
    two = Reconciler(sessionmaker, gate)

    first, second = await asyncio.gather(one.tick(), two.tick())

    assert [first.ran, second.ran].count(True) == 1, "exactly one replica did the work"
    assert [first.ran, second.ran].count(False) == 1


async def test_the_lock_is_released_when_the_tick_ends(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """A transactional advisory lock is released by the transaction ending, with nothing to
    remember to unlock and no TTL to tune. So the tick after a skipped one runs normally."""
    await make_tenant()
    reconciler = Reconciler(sessionmaker, BudgetGate(redis))

    assert (await reconciler.tick()).ran
    assert (await reconciler.tick()).ran


async def test_the_tick_sets_the_backlog_gauge(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """The runbook's "is the worker keeping up" gauge is sampled inside the reconcile tick.
    Two unprocessed rows in, the gauge reads two; a processed row does not count."""
    from prometheus_client import CollectorRegistry

    from llm_meter.observability import Metrics

    await make_tenant()
    async with sessionmaker() as session, session.begin():
        await session.execute(text("DELETE FROM outbox"))
        await session.execute(
            text(
                "INSERT INTO outbox (kind, payload, processed_at) VALUES"
                " ('budget_settle', '{}'::jsonb, NULL),"
                " ('budget_settle', '{}'::jsonb, NULL),"
                " ('budget_settle', '{}'::jsonb, now())"
            )
        )

    registry = CollectorRegistry()
    metrics = Metrics(registry)
    report = await Reconciler(sessionmaker, BudgetGate(redis), metrics=metrics).tick()

    assert report.ran
    assert registry.get_sample_value("llm_meter_outbox_pending_rows", {}) == 2.0
