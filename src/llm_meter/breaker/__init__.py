"""The circuit breaker: stop calling a provider that is already down.

Two things make this different from the breaker in most tutorials.

**The state is shared.** It lives in Redis, keyed by provider and model, so N gateway
instances form one breaker rather than N private ones that each have to discover the outage
separately. The tutorial version, an object with a counter in the process, scales its damage
with the number of replicas.

**The probe is claimed, not raced.** When the cooldown ends someone has to try the provider
again, and if everyone does, the recovery attempt is itself a thundering herd against a
provider that just came back on one leg. `SET NX` with a TTL hands the probe to exactly one
instance. The TTL is not a tuning knob but a correctness requirement: without it, an instance
that wins the probe and dies keeps the claim forever and the circuit never closes.

What is deliberately NOT here: half-open request quotas, per-tenant breakers, and a state
machine class. The state machine is four lines of Lua because the states are three and the
transitions are atomic; wrapping that in Python objects would move the decision out of the one
place where it can be taken without a race.
"""

from dataclasses import dataclass
from enum import StrEnum

from redis.asyncio import Redis
from redis.exceptions import RedisError

from llm_meter.observability import Metrics, get_logger

__all__ = [
    "BreakerConfig",
    "BreakerDecision",
    "CircuitBreaker",
    "CircuitState",
    "breaker_keys",
]

_log = get_logger("llm_meter.breaker")


class CircuitState(StrEnum):
    closed = "closed"
    open = "open"
    half_open = "half_open"


@dataclass(frozen=True, slots=True)
class BreakerConfig:
    """Defaults chosen against this project's own numbers, not copied from a blog post.

    `failure_threshold` at 5 over a 10 second window: a provider returning 503 to everything
    trips in well under a second of real traffic, while a single flaky request among a few
    dozen good ones does not. `cooldown` at 15 seconds is the wait before anyone probes;
    provider incidents are measured in minutes, so this costs one probe every 15 seconds and
    recovers within 15 seconds of the provider coming back. `probe_ttl` at 5 seconds is above
    a provider call's own timeout budget, so a slow probe is not stolen while it is still in
    flight.
    """

    failure_threshold: int = 5
    window_seconds: int = 10
    cooldown_seconds: int = 15
    probe_ttl_seconds: int = 5


@dataclass(frozen=True, slots=True)
class BreakerDecision:
    allowed: bool
    state: CircuitState

    @property
    def is_probe(self) -> bool:
        """This caller holds the half-open claim, so its result decides for everyone."""
        return self.allowed and self.state is CircuitState.half_open


def breaker_keys(provider: str, model: str) -> tuple[str, str, str, str]:
    """One hash tag over all four keys, so the script's keys share a cluster slot."""
    tag = f"{{cb:{provider}:{model}}}"
    return f"{tag}:cooldown", f"{tag}:failures", f"{tag}:probe", f"{tag}:tripped"


class CircuitBreaker:
    """Fails OPEN on a Redis outage: if the breaker cannot be consulted, traffic goes to the
    provider.

    The alternative, refusing every request because the thing that decides is unreachable,
    turns a Redis blip into a total outage of a gateway whose provider is perfectly healthy.
    Redis is the soft dependency here (ADR 0002), and this is what treating it as soft means
    in practice. The cost is stated rather than hidden: while Redis is down, a dead provider
    is hammered exactly as it would be with no breaker at all.
    """

    def __init__(
        self,
        redis: Redis,
        *,
        config: BreakerConfig | None = None,
        provider: str = "upstream",
        metrics: Metrics | None = None,
    ) -> None:
        from llm_meter.redisops.scripts import _load_script

        self._script = redis.register_script(_load_script("breaker.lua"))
        self._config = config or BreakerConfig()
        self._provider = provider
        self._metrics = metrics

    async def check(self, *, model: str) -> BreakerDecision:
        return await self._call("check", model)

    async def record_success(self, *, model: str) -> None:
        await self._call("success", model)

    async def record_failure(self, *, model: str) -> None:
        await self._call("failure", model)

    async def _call(self, command: str, model: str) -> BreakerDecision:
        cooldown_key, failures_key, probe_key, tripped_key = breaker_keys(self._provider, model)
        try:
            allowed, state = await self._script(
                keys=[cooldown_key, failures_key, probe_key, tripped_key],
                args=[
                    command,
                    self._config.failure_threshold,
                    self._config.window_seconds,
                    self._config.cooldown_seconds,
                    self._config.probe_ttl_seconds,
                ],
            )
        except RedisError as exc:
            _log.warning("breaker_unavailable_failing_open", command=command, error=str(exc))
            return BreakerDecision(allowed=True, state=CircuitState.closed)

        decision = BreakerDecision(
            allowed=bool(allowed),
            state=CircuitState(state.decode() if isinstance(state, bytes) else state),
        )
        if self._metrics is not None:
            self._metrics.set_circuit_state(model=model, state=str(decision.state))
        return decision
