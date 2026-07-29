"""Typed wrappers around the Lua scripts. All Redis-side atomicity lives in the .lua files.

Loading and retries are redis-py's job, verified against its source rather than assumed:
`register_script` returns an object whose call does EVALSHA and, on NOSCRIPT (an empty
script cache after a Redis restart), reloads via SCRIPT LOAD and retries the EVALSHA once.
So there is no hand-rolled NOSCRIPT handling here, and none is needed. The one caveat from
that reading: inside a pipeline redis-py preloads instead of retrying, leaving a race with
a concurrent restart, so these scripts are always invoked as single calls, never pipelined.

Key naming: every key carries a `{...}` hash tag with the tenant id, so all keys one script
touches hash to one cluster slot. This project runs a single Redis, but the tag costs
nothing now and unbreaks any future cluster migration; retrofitting tags means renaming
every key in production.
"""

from dataclasses import dataclass
from importlib import resources

from redis.asyncio import Redis

__all__ = [
    "BudgetGate",
    "BudgetSnapshot",
    "RateDecision",
    "RateLimiter",
    "ReserveResult",
    "SettleResult",
]


def _load_script(name: str) -> str:
    return (resources.files("llm_meter.redisops") / "lua" / name).read_text(encoding="utf-8")


def budget_used_key(tenant_id: str) -> str:
    return f"{{b:{tenant_id}}}:used"


def budget_reserved_key(tenant_id: str) -> str:
    return f"{{b:{tenant_id}}}:reserved"


def reservation_key(tenant_id: str, request_id: str) -> str:
    return f"{{b:{tenant_id}}}:resv:{request_id}"


def rate_rps_key(tenant_id: str) -> str:
    return f"{{rl:{tenant_id}}}:rps"


def rate_tpm_key(tenant_id: str) -> str:
    return f"{{rl:{tenant_id}}}:tpm"


@dataclass(frozen=True, slots=True)
class ReserveResult:
    allowed: bool
    #: Remaining budget after this decision, pico_usd. On deny: what was available.
    remaining_pico_usd: int
    #: True when this reservation was decided on the Postgres degraded path because Redis was
    #: unavailable (ADR 0003). The fast Redis path leaves it False. Carried onto the
    #: budget.reserve span so a trace shows whether a request was served while degraded.
    degraded: bool = False


@dataclass(frozen=True, slots=True)
class SettleResult:
    #: The estimate that was released. 0 means the marker was gone: an idempotent replay,
    #: which the worker treats as success.
    released_estimate_pico_usd: int
    new_used_pico_usd: int

    @property
    def was_replay(self) -> bool:
        return self.released_estimate_pico_usd == 0


@dataclass(frozen=True, slots=True)
class BudgetSnapshot:
    """Both counters as Redis has them right now, for the reconciler to compare."""

    used_pico_usd: int
    reserved_pico_usd: int


@dataclass(frozen=True, slots=True)
class RateDecision:
    allowed: bool
    #: Advisory, not a guarantee: when the weighted window is estimated to admit the
    #: request. Feeds the Retry-After header.
    retry_after_ms: int


class BudgetGate:
    """reserve() on the request path, settle() from the outbox worker.

    The 402-before-the-provider guarantee is exactly `reserve` returning allowed=False:
    the caller never opens an upstream connection after a deny.
    """

    def __init__(self, redis: Redis) -> None:
        self._redis = redis
        self._reserve = redis.register_script(_load_script("reserve.lua"))
        self._settle = redis.register_script(_load_script("settle.lua"))
        self._reconcile = redis.register_script(_load_script("reconcile.lua"))

    async def reserve(
        self,
        *,
        tenant_id: str,
        request_id: str,
        limit_pico_usd: int,
        estimate_pico_usd: int,
        marker_ttl_seconds: int = 3600,
    ) -> ReserveResult:
        allowed, remaining = await self._reserve(
            keys=[
                budget_used_key(tenant_id),
                budget_reserved_key(tenant_id),
                reservation_key(tenant_id, request_id),
            ],
            args=[limit_pico_usd, estimate_pico_usd, marker_ttl_seconds],
        )
        return ReserveResult(allowed=bool(allowed), remaining_pico_usd=int(remaining))

    async def settle(
        self, *, tenant_id: str, request_id: str, actual_cost_pico_usd: int
    ) -> SettleResult:
        released, used = await self._settle(
            keys=[
                budget_used_key(tenant_id),
                budget_reserved_key(tenant_id),
                reservation_key(tenant_id, request_id),
            ],
            args=[actual_cost_pico_usd],
        )
        return SettleResult(released_estimate_pico_usd=int(released), new_used_pico_usd=int(used))

    async def release(self, *, tenant_id: str, request_id: str) -> SettleResult:
        """A failed request: the hold comes back, nothing was spent."""
        return await self.settle(tenant_id=tenant_id, request_id=request_id, actual_cost_pico_usd=0)

    async def snapshot(self, *, tenant_id: str) -> BudgetSnapshot:
        """Both counters in one round trip. MGET and not two GETs: the pair is compared
        against a single Postgres snapshot, so reading them a millisecond apart would build
        the comparison out of two different moments."""
        used, reserved = await self._redis.mget(
            budget_used_key(tenant_id), budget_reserved_key(tenant_id)
        )
        return BudgetSnapshot(used_pico_usd=int(used or 0), reserved_pico_usd=int(reserved or 0))

    async def apply_correction(
        self, *, tenant_id: str, used_delta_pico_usd: int, reserved_delta_pico_usd: int
    ) -> None:
        """The reconciler's repair. See `reconcile.lua` for why this is a delta."""
        await self._reconcile(
            keys=[budget_used_key(tenant_id), budget_reserved_key(tenant_id)],
            args=[used_delta_pico_usd, reserved_delta_pico_usd],
        )


class RateLimiter:
    """One atomic decision across both windows: RPS and tokens-per-minute.

    All-or-nothing on purpose: consuming an RPS slot for a request the token window then
    rejects would let a tenant starve itself with denied requests.
    """

    def __init__(self, redis: Redis) -> None:
        self._check = redis.register_script(_load_script("rate_limit.lua"))

    async def check(
        self,
        *,
        tenant_id: str,
        rps_max: int,
        tokens_per_minute_max: int,
        token_cost: int,
    ) -> RateDecision:
        allowed, retry_ms = await self._check(
            keys=[rate_rps_key(tenant_id), rate_tpm_key(tenant_id)],
            args=[1_000, rps_max, 60_000, tokens_per_minute_max, token_cost],
        )
        return RateDecision(allowed=bool(allowed), retry_after_ms=int(retry_ms))
