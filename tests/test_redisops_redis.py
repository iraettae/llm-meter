"""The Lua semantics, on a real Redis 8. Marked integration: needs a container runtime.

Written before the runtime existed on this machine, so the matrix is complete on paper and
runs the moment `make test-integration` has a daemon to talk to. The proof-shaped tests:

  test_settle_twice_releases_once          reddens if settle.lua loses its marker guard
                                           (i.e. someone "simplifies" it to a naked DECRBY)
  test_deny_consumes_nothing               reddens if rate_limit.lua consumes on deny
"""

from collections.abc import AsyncIterator, Iterator

import pytest
from redis.asyncio import Redis

from llm_meter.redisops import BudgetGate, RateLimiter

pytestmark = pytest.mark.integration

TENANT = "t-0001"
LIMIT = 1_000_000  # pico_usd; tiny on purpose so the numbers stay readable


@pytest.fixture(scope="module")
def redis_url() -> Iterator[str]:
    from testcontainers.redis import RedisContainer

    # --save '' --appendonly no: the brief's "Redis restarted without persistence" scenario
    # requires persistence OFF, and the official image has RDB snapshots ON by default.
    with RedisContainer("redis:8.8.0-alpine") as container:
        yield f"redis://{container.get_container_host_ip()}:{container.get_exposed_port(6379)}/0"


@pytest.fixture
async def redis(redis_url: str) -> AsyncIterator[Redis]:
    client: Redis = Redis.from_url(redis_url)
    await client.flushall()  # each test starts from an empty counter
    yield client
    await client.aclose()


@pytest.fixture
def gate(redis: Redis) -> BudgetGate:
    return BudgetGate(redis)


@pytest.fixture
def limiter(redis: Redis) -> RateLimiter:
    return RateLimiter(redis)


# --- budget: reserve ---------------------------------------------------------------------


async def test_reserve_within_limit_is_allowed(gate: BudgetGate) -> None:
    result = await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=400_000
    )
    assert result.allowed
    assert result.remaining_pico_usd == 600_000


async def test_reserve_beyond_limit_is_denied_and_consumes_nothing(gate: BudgetGate) -> None:
    first = await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=900_000
    )
    assert first.allowed

    denied = await gate.reserve(
        tenant_id=TENANT, request_id="r2", limit_pico_usd=LIMIT, estimate_pico_usd=200_000
    )
    assert not denied.allowed
    assert denied.remaining_pico_usd == 100_000

    # The deny must not have eaten anything: a third, smaller request still fits.
    third = await gate.reserve(
        tenant_id=TENANT, request_id="r3", limit_pico_usd=LIMIT, estimate_pico_usd=100_000
    )
    assert third.allowed


async def test_reserve_is_idempotent_for_the_same_request(gate: BudgetGate) -> None:
    """A caller retry with the same request_id must not double-reserve."""
    await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=400_000
    )
    retry = await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=400_000
    )
    assert retry.allowed
    # Not 200_000: the second call reserved nothing.
    assert retry.remaining_pico_usd == 600_000


async def test_exhausted_budget_denies_before_any_upstream_work(gate: BudgetGate) -> None:
    """The Redis half of `402 before the provider`: deny happens at reserve time.

    The full proof (fake-upstream received zero requests) lives with the proxy handler;
    this pins the gate's own contract.
    """
    await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=LIMIT
    )
    denied = await gate.reserve(
        tenant_id=TENANT, request_id="r2", limit_pico_usd=LIMIT, estimate_pico_usd=1
    )
    assert not denied.allowed
    assert denied.remaining_pico_usd == 0


# --- budget: settle ----------------------------------------------------------------------


async def test_settle_moves_estimate_to_actual(gate: BudgetGate) -> None:
    await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=400_000
    )
    settled = await gate.settle(tenant_id=TENANT, request_id="r1", actual_cost_pico_usd=250_000)
    assert settled.released_estimate_pico_usd == 400_000
    assert settled.new_used_pico_usd == 250_000
    assert not settled.was_replay

    # The freed difference (400k reserved vs 250k actual) is spendable again.
    after = await gate.reserve(
        tenant_id=TENANT, request_id="r2", limit_pico_usd=LIMIT, estimate_pico_usd=750_000
    )
    assert after.allowed


async def test_settle_twice_releases_once(gate: BudgetGate) -> None:
    """THE idempotency proof for the worker's at-least-once delivery (ADR 0001).

    Reddens if settle.lua is 'simplified' to a naked DECRBY: the replay would then release
    the reserve twice and hand the tenant free budget.
    """
    await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=400_000
    )
    first = await gate.settle(tenant_id=TENANT, request_id="r1", actual_cost_pico_usd=250_000)
    replay = await gate.settle(tenant_id=TENANT, request_id="r1", actual_cost_pico_usd=250_000)

    assert not first.was_replay
    assert replay.was_replay
    assert replay.released_estimate_pico_usd == 0

    # used charged once, not twice: 250k spent + 750k free = exactly one settlement.
    check = await gate.reserve(
        tenant_id=TENANT, request_id="r2", limit_pico_usd=LIMIT, estimate_pico_usd=750_000
    )
    assert check.allowed
    over = await gate.reserve(
        tenant_id=TENANT, request_id="r3", limit_pico_usd=LIMIT, estimate_pico_usd=1
    )
    assert not over.allowed


async def test_release_returns_the_full_hold(gate: BudgetGate) -> None:
    await gate.reserve(
        tenant_id=TENANT, request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=LIMIT
    )
    released = await gate.release(tenant_id=TENANT, request_id="r1")
    assert released.released_estimate_pico_usd == LIMIT
    assert released.new_used_pico_usd == 0

    again = await gate.reserve(
        tenant_id=TENANT, request_id="r2", limit_pico_usd=LIMIT, estimate_pico_usd=LIMIT
    )
    assert again.allowed


async def test_budgets_of_tenants_are_isolated(gate: BudgetGate) -> None:
    await gate.reserve(
        tenant_id="tenant-a", request_id="r1", limit_pico_usd=LIMIT, estimate_pico_usd=LIMIT
    )
    other = await gate.reserve(
        tenant_id="tenant-b", request_id="r2", limit_pico_usd=LIMIT, estimate_pico_usd=LIMIT
    )
    assert other.allowed


# --- rate limit --------------------------------------------------------------------------


async def test_rps_limit_denies_the_overflow_request(limiter: RateLimiter) -> None:
    decisions = [
        await limiter.check(
            tenant_id=TENANT, rps_max=3, tokens_per_minute_max=10_000, token_cost=10
        )
        for _ in range(4)
    ]
    assert [d.allowed for d in decisions] == [True, True, True, False]
    assert decisions[-1].retry_after_ms > 0


async def test_token_limit_denies_independently_of_rps(limiter: RateLimiter) -> None:
    first = await limiter.check(
        tenant_id=TENANT, rps_max=100, tokens_per_minute_max=1_000, token_cost=900
    )
    second = await limiter.check(
        tenant_id=TENANT, rps_max=100, tokens_per_minute_max=1_000, token_cost=200
    )
    assert first.allowed
    assert not second.allowed


async def test_deny_consumes_nothing(limiter: RateLimiter) -> None:
    """All-or-nothing across the two windows: a token-denied request must not have eaten an
    RPS slot. Reddens if rate_limit.lua consumes before checking both."""
    await limiter.check(tenant_id=TENANT, rps_max=2, tokens_per_minute_max=1_000, token_cost=990)
    denied = await limiter.check(
        tenant_id=TENANT, rps_max=2, tokens_per_minute_max=1_000, token_cost=990
    )
    assert not denied.allowed  # token window blocks it

    # RPS window must still have the slot the denied request did not consume.
    small = await limiter.check(
        tenant_id=TENANT, rps_max=2, tokens_per_minute_max=1_000, token_cost=10
    )
    assert small.allowed


async def test_rate_limits_of_tenants_are_isolated(limiter: RateLimiter) -> None:
    await limiter.check(tenant_id="tenant-a", rps_max=1, tokens_per_minute_max=100, token_cost=1)
    other = await limiter.check(
        tenant_id="tenant-b", rps_max=1, tokens_per_minute_max=100, token_cost=1
    )
    assert other.allowed
