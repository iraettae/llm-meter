"""The circuit breaker against a real Redis, including the two-instance probe.

`test_only_one_of_many_instances_sends_the_probe` is the reason the state lives in Redis at
all. Everything else here (thresholds, windows, cooldowns) is behaviour a single-process
breaker would also have; that one is the property that only a shared breaker can have.
"""

import asyncio
from collections.abc import AsyncIterator

import pytest
from redis.asyncio import Redis

from llm_meter.breaker import BreakerConfig, CircuitBreaker, CircuitState

pytestmark = pytest.mark.integration

MODEL = "gpt-5.4"
FAST = BreakerConfig(
    failure_threshold=3, window_seconds=10, cooldown_seconds=1, probe_ttl_seconds=5
)


@pytest.fixture
async def redis(redis_url: str) -> AsyncIterator[Redis]:
    client: Redis = Redis.from_url(redis_url)
    await client.flushall()
    yield client
    await client.aclose()


async def test_a_closed_circuit_lets_everything_through(redis: Redis) -> None:
    breaker = CircuitBreaker(redis, config=FAST)
    decision = await breaker.check(model=MODEL)
    assert decision.allowed
    assert decision.state is CircuitState.closed


async def test_failures_below_the_threshold_do_not_trip_it(redis: Redis) -> None:
    """A flaky request is not an outage. Tripping on one would take a healthy provider away
    from everybody because a single call timed out."""
    breaker = CircuitBreaker(redis, config=FAST)
    for _ in range(FAST.failure_threshold - 1):
        await breaker.record_failure(model=MODEL)
    assert (await breaker.check(model=MODEL)).allowed


async def test_the_threshold_opens_the_circuit(redis: Redis) -> None:
    breaker = CircuitBreaker(redis, config=FAST)
    for _ in range(FAST.failure_threshold):
        await breaker.record_failure(model=MODEL)

    decision = await breaker.check(model=MODEL)
    assert not decision.allowed
    assert decision.state is CircuitState.open


async def test_a_success_resets_the_count_towards_the_threshold(redis: Redis) -> None:
    """Otherwise a provider that fails one request in a thousand trips eventually, given
    enough traffic, having never actually been unhealthy."""
    breaker = CircuitBreaker(redis, config=FAST)
    await breaker.record_failure(model=MODEL)
    await breaker.record_failure(model=MODEL)
    await breaker.record_success(model=MODEL)
    await breaker.record_failure(model=MODEL)
    await breaker.record_failure(model=MODEL)

    assert (await breaker.check(model=MODEL)).allowed


async def test_models_have_their_own_circuits(redis: Redis) -> None:
    """One model being deprecated out from under us must not take the rest offline."""
    breaker = CircuitBreaker(redis, config=FAST)
    for _ in range(FAST.failure_threshold):
        await breaker.record_failure(model=MODEL)

    assert not (await breaker.check(model=MODEL)).allowed
    assert (await breaker.check(model="gpt-5.5")).allowed


async def test_after_the_cooldown_exactly_one_caller_gets_the_probe(redis: Redis) -> None:
    breaker = CircuitBreaker(redis, config=FAST)
    for _ in range(FAST.failure_threshold):
        await breaker.record_failure(model=MODEL)
    await asyncio.sleep(FAST.cooldown_seconds + 0.2)

    first = await breaker.check(model=MODEL)
    second = await breaker.check(model=MODEL)

    assert first.is_probe, "somebody has to find out whether the provider came back"
    assert not second.allowed, "and only somebody: the rest keep waiting"


async def test_only_one_of_many_instances_sends_the_probe(redis_url: str) -> None:
    """The multi-instance property, and the reason this breaker lives in Redis.

    Twenty instances reach the end of the cooldown at the same moment. If each decides for
    itself, the provider that just came back on one leg is hit by twenty simultaneous
    requests and the recovery attempt knocks it over again.

    Every instance gets its OWN Redis client, the way twenty replicas would, rather than
    sharing one: the point is twenty connections racing, not tidiness.

    What this reliably proves, and what it does not, stated because the distinction is the
    whole design. It goes red, deterministically, if the probe claim is removed from
    breaker.lua (every caller returns half_open, and the assertion below sees twenty probes),
    which is the failure that matters: the exclusion has to exist. It does NOT reliably catch
    an exclusion that is CORRECT inside the script but expressed as EXISTS-then-SET rather than
    SET NX, because a Lua script runs atomically in Redis, one at a time, so a read-then-write
    is safe there in a way it never is in the client. The load-bearing fact is therefore that
    the claim lives inside the script at all; which primitive it uses inside is a detail. An
    earlier draft of this docstring claimed it caught a client-side race, and it does not: that
    race is timing-dependent and passed under this test as often as not, so the claim is gone.
    """
    clients: list[Redis] = [Redis.from_url(redis_url) for _ in range(20)]
    try:
        instances = [CircuitBreaker(c, config=FAST) for c in clients]
        for _ in range(FAST.failure_threshold):
            await instances[0].record_failure(model=MODEL)
        await asyncio.sleep(FAST.cooldown_seconds + 0.2)

        decisions = await asyncio.gather(*(i.check(model=MODEL) for i in instances))
    finally:
        for client in clients:
            await client.aclose()

    probes = [d for d in decisions if d.is_probe]
    assert len(probes) == 1, f"exactly one probe, got {len(probes)}"
    assert all(not d.allowed for d in decisions if not d.is_probe)


async def test_a_successful_probe_closes_the_circuit_for_everyone(redis: Redis) -> None:
    one = CircuitBreaker(redis, config=FAST)
    two = CircuitBreaker(redis, config=FAST)
    for _ in range(FAST.failure_threshold):
        await one.record_failure(model=MODEL)
    await asyncio.sleep(FAST.cooldown_seconds + 0.2)

    assert (await one.check(model=MODEL)).is_probe
    await one.record_success(model=MODEL)

    # The instance that never sent the probe is let through immediately: the recovery is
    # shared, exactly as the outage was.
    decision = await two.check(model=MODEL)
    assert decision.allowed
    assert decision.state is CircuitState.closed


async def test_a_failed_probe_reopens_the_circuit_without_counting_to_the_threshold(
    redis: Redis,
) -> None:
    """The probe is the evidence. One failure of it is enough, and it must not need another
    two failures to re-open a circuit that was already open."""
    breaker = CircuitBreaker(redis, config=FAST)
    for _ in range(FAST.failure_threshold):
        await breaker.record_failure(model=MODEL)
    await asyncio.sleep(FAST.cooldown_seconds + 0.2)

    assert (await breaker.check(model=MODEL)).is_probe
    await breaker.record_failure(model=MODEL)

    assert not (await breaker.check(model=MODEL)).allowed


async def test_a_probe_holder_that_dies_does_not_wedge_the_circuit(redis: Redis) -> None:
    """The TTL on the probe claim is a correctness requirement, not a tuning knob.

    An instance wins the probe and is killed before reporting back. Without the TTL its claim
    is permanent, nobody else may probe, and the circuit stays open forever: an outage that
    started with the provider ends with us.
    """
    config = BreakerConfig(
        failure_threshold=3, window_seconds=10, cooldown_seconds=1, probe_ttl_seconds=1
    )
    breaker = CircuitBreaker(redis, config=config)
    for _ in range(config.failure_threshold):
        await breaker.record_failure(model=MODEL)
    await asyncio.sleep(config.cooldown_seconds + 0.2)

    assert (await breaker.check(model=MODEL)).is_probe  # claimed, and then "the instance dies"
    assert not (await breaker.check(model=MODEL)).allowed  # nobody else may probe yet

    await asyncio.sleep(config.probe_ttl_seconds + 0.2)
    assert (await breaker.check(model=MODEL)).is_probe, "the claim expired and someone retried"


async def test_a_dead_redis_fails_open(redis_url: str) -> None:
    """Redis is the soft dependency (ADR 0002). A breaker that cannot be consulted must not
    refuse traffic: that turns a Redis blip into a total outage of a gateway whose provider is
    perfectly healthy. The cost is stated in the module docstring rather than hidden."""
    dead: Redis = Redis.from_url("redis://127.0.0.1:1")  # nothing listens there
    breaker = CircuitBreaker(dead, config=FAST)

    decision = await breaker.check(model=MODEL)

    assert decision.allowed
    await dead.aclose()
