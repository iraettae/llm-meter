"""What the worker needs from Redis, as Protocols.

Same reason as the gateway's ports: the interesting properties here are about ORDER and about
what happens when a step is skipped, and both are only testable with a double that can be
asked "were you called, and when". A worker wired directly to a `Redis` object can only be
tested by standing one up.
"""

from typing import Protocol

from llm_meter.redisops import SettleResult

__all__ = ["BudgetReconcilePort", "BudgetSettlePort", "RedisBudgetSnapshot"]


class BudgetSettlePort(Protocol):
    """The idempotent release. `SettleResult.was_replay` is how the worker knows a row was
    already carried out by an earlier attempt that died before it could say so."""

    async def settle(
        self, *, tenant_id: str, request_id: str, actual_cost_pico_usd: int
    ) -> SettleResult: ...

    async def release(self, *, tenant_id: str, request_id: str) -> SettleResult: ...


class RedisBudgetSnapshot(Protocol):
    """Read-only properties, not attributes. A Protocol with a bare `x: int` demands a
    SETTABLE attribute, which a frozen dataclass is not, so the real snapshot would fail to
    satisfy it for a reason that has nothing to do with the contract."""

    @property
    def used_pico_usd(self) -> int: ...

    @property
    def reserved_pico_usd(self) -> int: ...


class BudgetReconcilePort(BudgetSettlePort, Protocol):
    """Reading both counters and correcting them by a delta.

    A delta and not an absolute value, deliberately. The correction is computed from a
    Postgres snapshot taken after the Redis read, so traffic between the two reads is already
    counted by Redis and must not be overwritten. `INCRBY` preserves it; `SET` would lose it.
    """

    async def snapshot(self, *, tenant_id: str) -> RedisBudgetSnapshot: ...

    async def apply_correction(
        self, *, tenant_id: str, used_delta_pico_usd: int, reserved_delta_pico_usd: int
    ) -> None: ...
