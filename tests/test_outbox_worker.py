"""The worker against a real Postgres and a real Redis.

The headline is `test_worker_killed_midway_drift_converges_to_zero`, named in ADR 0001 before
any of this existed. It kills the worker in the gap between its two side effects, which is the
only interesting moment in an at-least-once consumer, and checks that the money is right after
the restart rather than merely that nothing crashed.
"""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable

import pytest
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.outbox import OUTBOX_KIND_SETTLE, settlement_payload
from llm_meter.redisops import BudgetGate, SettleResult
from llm_meter.redisops.scripts import budget_reserved_key, budget_used_key
from llm_meter.worker import OutboxWorker

pytestmark = pytest.mark.integration

HOLD = 5_000_000_000
ACTUAL = 2_000_000_000


@pytest.fixture(autouse=True)
async def _empty_outbox(sessionmaker: async_sessionmaker[AsyncSession]) -> AsyncIterator[None]:
    """The one table these tests cannot isolate by identity.

    Everywhere else in this suite isolation is a fresh tenant uuid, because the ledger is
    append-only and a per-tenant query never sees another test's rows. The outbox is
    different: the worker claims whatever is pending regardless of tenant, which is precisely
    its job, so a row left by an earlier test lands in this one's batch. Emptying it is
    allowed here and nowhere else, because the outbox is a queue and rows leaving it is
    exactly what retention does in production.
    """
    async with sessionmaker() as session, session.begin():
        await session.execute(text("DELETE FROM outbox"))
    yield


@pytest.fixture
async def redis(redis_url: str) -> AsyncIterator[Redis]:
    client: Redis = Redis.from_url(redis_url)
    await client.flushall()
    yield client
    await client.aclose()


async def _reserve_and_finalize(
    sessionmaker: async_sessionmaker[AsyncSession],
    gate: BudgetGate,
    tenant_id: str,
    *,
    completed: bool = True,
) -> str:
    """One request's worth of state: a Redis reservation, the ledger rows, an outbox row.

    Written with the same calls the gateway makes rather than by inserting rows directly, so
    a change to the gateway's shape breaks this test instead of quietly diverging from it.
    """
    request_id = str(uuid.uuid4())
    reserve = await gate.reserve(
        tenant_id=tenant_id,
        request_id=request_id,
        limit_pico_usd=10**15,
        estimate_pico_usd=HOLD,
    )
    assert reserve.allowed

    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO ledger (tenant_id, request_id, kind, delta_pico_usd, model)"
                " VALUES (:t, :r, 'hold', :d, 'gpt-5.4')"
            ),
            {"t": uuid.UUID(tenant_id), "r": uuid.UUID(request_id), "d": HOLD},
        )
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO ledger (tenant_id, request_id, kind, delta_pico_usd, model)"
                " VALUES (:t, :r, 'refund', :d, 'gpt-5.4')"
            ),
            {"t": uuid.UUID(tenant_id), "r": uuid.UUID(request_id), "d": -HOLD},
        )
        if completed:
            await session.execute(
                text(
                    "INSERT INTO ledger (tenant_id, request_id, kind, delta_pico_usd, model)"
                    " VALUES (:t, :r, 'commit', :d, 'gpt-5.4')"
                ),
                {"t": uuid.UUID(tenant_id), "r": uuid.UUID(request_id), "d": ACTUAL},
            )
        await session.execute(
            text(
                "INSERT INTO outbox (kind, request_id, payload) VALUES (:k, :r, CAST(:p AS jsonb))"
            ),
            {
                "k": OUTBOX_KIND_SETTLE,
                "r": uuid.UUID(request_id),
                "p": _json(
                    settlement_payload(
                        request_id=request_id,
                        tenant_id=tenant_id,
                        model="gpt-5.4",
                        actual_pico_usd=ACTUAL if completed else 0,
                        prompt_tokens=100,
                        completion_tokens=50,
                        cached_tokens=0,
                        counts_as_request=completed,
                    )
                ),
            },
        )
    return request_id


def _json(payload: dict[str, object]) -> str:
    return json.dumps(payload)


async def _counters(redis: Redis, tenant_id: str) -> tuple[int, int]:
    used, reserved = await redis.mget(budget_used_key(tenant_id), budget_reserved_key(tenant_id))
    return int(used or 0), int(reserved or 0)


async def test_drain_releases_the_reservation_and_records_the_spend(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    tenant_id = await make_tenant()
    gate = BudgetGate(redis)
    await _reserve_and_finalize(sessionmaker, gate, tenant_id)

    assert await _counters(redis, tenant_id) == (0, HOLD)

    handled = await OutboxWorker(sessionmaker, gate).drain_once()

    assert handled == 1
    assert await _counters(redis, tenant_id) == (ACTUAL, 0)


async def test_the_rollup_counts_the_request_once_no_matter_how_often_it_is_drained(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """Draining twice must not double the hourly rollup.

    This is the property that would be quietly wrong with the two side effects in the other
    order, and it is not visible in the counters: the Redis release is idempotent on its own,
    so a doubled rollup would show up months later as a bill nobody can reconcile.
    """
    tenant_id = await make_tenant()
    gate = BudgetGate(redis)
    await _reserve_and_finalize(sessionmaker, gate, tenant_id)
    worker = OutboxWorker(sessionmaker, gate)

    assert await worker.drain_once() == 1
    assert await worker.drain_once() == 0  # processed rows are not claimed again

    async with sessionmaker() as session:
        row = (
            await session.execute(
                text(
                    "SELECT requests, completion_tokens, cost_pico_usd FROM usage_rollup_hourly"
                    " WHERE tenant_id = :t"
                ),
                {"t": uuid.UUID(tenant_id)},
            )
        ).one()
    assert row == (1, 50, ACTUAL)


async def test_a_failed_request_releases_the_hold_and_is_not_counted_as_traffic(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    tenant_id = await make_tenant()
    gate = BudgetGate(redis)
    await _reserve_and_finalize(sessionmaker, gate, tenant_id, completed=False)

    await OutboxWorker(sessionmaker, gate).drain_once()

    assert await _counters(redis, tenant_id) == (0, 0)
    async with sessionmaker() as session:
        requests = await session.scalar(
            text("SELECT requests FROM usage_rollup_hourly WHERE tenant_id = :t"),
            {"t": uuid.UUID(tenant_id)},
        )
    # The row exists (the tokens are zero), but it did not happen as a request.
    assert requests == 0


class _DiesAfterRedis:
    """A budget gate that does the real Redis work and then kills the worker.

    This is the moment that matters: the release has happened, and the worker never gets to
    write `processed_at`. Simulating it by patching Postgres instead would test a different
    crash; the whole question is what a replay does after the Redis half already landed.

    It raises `CancelledError` rather than an ordinary exception on purpose. An ordinary
    exception is a HANDLED failure: the worker catches it, writes `last_error` and a backoff,
    and the row comes back on a timer. That is not a death. A cancellation propagates out of
    the drain with nothing written at all, which is what SIGTERM does here and what a `kill
    -9` leaves behind from the row's point of view.
    """

    def __init__(self, inner: BudgetGate) -> None:
        self._inner = inner
        self.settles = 0

    async def settle(
        self, *, tenant_id: str, request_id: str, actual_cost_pico_usd: int
    ) -> SettleResult:
        result = await self._inner.settle(
            tenant_id=tenant_id, request_id=request_id, actual_cost_pico_usd=actual_cost_pico_usd
        )
        assert result is not None
        self.settles += 1
        raise asyncio.CancelledError("killed between the two side effects")

    async def release(self, *, tenant_id: str, request_id: str) -> SettleResult:
        return await self._inner.release(tenant_id=tenant_id, request_id=request_id)


async def test_worker_killed_midway_drift_converges_to_zero(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """ADR 0001's named test. The worker dies after Redis and before Postgres; a fresh worker
    finishes the job, and the money is neither lost nor released twice.

    Goes red if the release stops being idempotent: replace `settle.lua`'s compare-and-delete
    with a naked DECRBY and the second attempt subtracts the hold a second time, leaving
    `reserved` negative and the tenant with budget they never paid for.
    """
    tenant_id = await make_tenant()
    gate = BudgetGate(redis)
    await _reserve_and_finalize(sessionmaker, gate, tenant_id)

    dying = _DiesAfterRedis(gate)
    # lease_seconds=0 so the row is immediately visible again, which is what makes this a test
    # of the replay and not of the lease timer.
    with pytest.raises(asyncio.CancelledError):
        await OutboxWorker(sessionmaker, dying, lease_seconds=0).drain_once()

    assert dying.settles == 1
    # The Redis half landed even though the worker died.
    assert await _counters(redis, tenant_id) == (ACTUAL, 0)
    async with sessionmaker() as session:
        processed = await session.scalar(
            text("SELECT processed_at FROM outbox WHERE request_id = :r LIMIT 1"),
            {"r": uuid.UUID(await _one_request_id(sessionmaker, tenant_id))},
        )
    assert processed is None, "the row must still be pending: the worker never stamped it"

    # A fresh worker picks the row back up.
    assert await OutboxWorker(sessionmaker, gate).drain_once() == 1

    used, reserved = await _counters(redis, tenant_id)
    assert (used, reserved) == (ACTUAL, 0), "the replay released nothing a second time"

    async with sessionmaker() as session:
        rollup = (
            await session.execute(
                text(
                    "SELECT requests, cost_pico_usd FROM usage_rollup_hourly WHERE tenant_id = :t"
                ),
                {"t": uuid.UUID(tenant_id)},
            )
        ).one()
    assert rollup == (1, ACTUAL), "the rollup counted the request exactly once"


async def _one_request_id(sessionmaker: async_sessionmaker[AsyncSession], tenant_id: str) -> str:
    async with sessionmaker() as session:
        value = await session.scalar(
            text("SELECT request_id FROM ledger WHERE tenant_id = :t AND kind = 'hold' LIMIT 1"),
            {"t": uuid.UUID(tenant_id)},
        )
    return str(value)


async def test_a_payload_this_worker_cannot_read_dies_instead_of_retrying_forever(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """One poison row must not be able to hold up the queue behind it."""
    await make_tenant()
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text("INSERT INTO outbox (kind, payload) VALUES (:k, CAST(:p AS jsonb))"),
            {"k": OUTBOX_KIND_SETTLE, "p": '{"v": 999, "request_id": "nope"}'},
        )

    await OutboxWorker(sessionmaker, BudgetGate(redis)).drain_once()

    async with sessionmaker() as session:
        dead, error = (
            await session.execute(
                text("SELECT dead, last_error FROM outbox WHERE payload->>'v' = '999'")
            )
        ).one()
    assert dead is True
    assert "999" in error


async def test_two_workers_never_take_the_same_row(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis: Redis,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    """SKIP LOCKED plus the lease. Two workers draining at once split the batch; neither
    processes a row the other has."""
    tenant_id = await make_tenant()
    gate = BudgetGate(redis)
    for _ in range(6):
        await _reserve_and_finalize(sessionmaker, gate, tenant_id)

    one = OutboxWorker(sessionmaker, gate, batch_size=3)
    two = OutboxWorker(sessionmaker, gate, batch_size=3)
    handled = await asyncio.gather(one.drain_once(), two.drain_once())

    assert sum(handled) == 6
    async with sessionmaker() as session:
        pending = await session.scalar(
            text("SELECT count(*) FROM outbox WHERE processed_at IS NULL")
        )
    assert pending == 0
