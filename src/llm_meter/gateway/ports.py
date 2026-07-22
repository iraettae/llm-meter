"""The seams the pipeline depends on, as Protocols.

The pipeline is pure orchestration: it decides the ORDER of auth, rate limit, reserve, hold,
call, commit. That order is the product, so it is tested in isolation with spies that record
what was called and when. Depending on Protocols rather than the concrete Redis and Postgres
adapters is what makes those tests possible without a container runtime; the real adapters
(BudgetGate, RateLimiter, the ledger repository, the httpx client) satisfy these structurally.
"""

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Protocol

from llm_meter.redisops import RateDecision, ReserveResult, SettleResult
from llm_meter.tokens import EstimateSource

__all__ = [
    "BudgetPort",
    "LedgerPort",
    "RateLimiterPort",
    "StreamingUpstream",
    "UpstreamPort",
    "UpstreamResult",
    "UpstreamStreamLike",
]


class BreakerDecisionLike(Protocol):
    @property
    def allowed(self) -> bool: ...


class BreakerPort(Protocol):
    """The circuit breaker as the pipeline needs it: one question and two answers.

    Narrower than the real breaker on purpose. The pipeline has no business knowing about
    half-open states or probe claims, and a test double that had to model them would be
    modelling the implementation instead of the contract.
    """

    async def check(self, *, model: str) -> BreakerDecisionLike: ...

    async def record_success(self, *, model: str) -> None: ...

    async def record_failure(self, *, model: str) -> None: ...


class RateLimiterPort(Protocol):
    async def check(
        self, *, tenant_id: str, rps_max: int, tokens_per_minute_max: int, token_cost: int
    ) -> RateDecision: ...


class BudgetPort(Protocol):
    async def reserve(
        self, *, tenant_id: str, request_id: str, limit_pico_usd: int, estimate_pico_usd: int
    ) -> ReserveResult: ...

    async def settle(
        self, *, tenant_id: str, request_id: str, actual_cost_pico_usd: int
    ) -> SettleResult: ...

    async def release(self, *, tenant_id: str, request_id: str) -> SettleResult: ...


class LedgerPort(Protocol):
    """Postgres, the source of truth.

    `write_hold` records the reservation as evidence, so the reconciler can later find a
    Redis reserve that never made it to Postgres.

    `finalize` writes, in ONE transaction, the refund that releases the hold, the commit
    with the actual cost (only when the request completed), AND the outbox row. That single
    transaction is why Postgres stays authoritative even while the worker is dead (ADR 0001).
    It is one method, not three, precisely so a caller cannot split the atomicity: a refund
    without its outbox row, or a commit the outbox never learns about, would be the bug the
    whole design exists to prevent.

    The ledger math per request: hold(+estimate), refund(-estimate), and for a completed
    request commit(+actual). Net is `actual` for a completed request and 0 for a failed one.
    """

    async def write_hold(
        self,
        *,
        request_id: str,
        tenant_id: str,
        estimate_pico_usd: int,
        model: str,
        estimate_source: EstimateSource,
    ) -> None: ...

    async def finalize(
        self,
        *,
        request_id: str,
        tenant_id: str,
        hold_pico_usd: int,
        actual_pico_usd: int,
        model: str,
        completed: bool,
        outbox_payload: dict[str, object],
    ) -> None: ...


@dataclass(frozen=True, slots=True)
class UpstreamResult:
    """What the provider returned. `usage` is None when the provider omitted it, in which
    case the pipeline falls back to its own token count and marks the ledger row heuristic.
    """

    status_code: int
    body: dict[str, object]
    prompt_tokens: int | None
    completion_tokens: int | None
    cached_tokens: int

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300

    @property
    def reported_usage(self) -> bool:
        return self.prompt_tokens is not None and self.completion_tokens is not None


class UpstreamPort(Protocol):
    async def complete(
        self, *, model: str, messages: list[dict[str, object]], max_tokens: int
    ) -> UpstreamResult: ...


class StreamingUpstream(Protocol):
    """The streaming half, kept separate from UpstreamPort on purpose.

    A test double for the non-streaming path has no business implementing an SSE stream, and
    the pipeline only needs this when a request actually asks for `stream: true`. Splitting
    the protocols keeps the simple fakes simple.
    """

    def stream(
        self, *, model: str, messages: list[dict[str, object]], max_tokens: int
    ) -> AbstractAsyncContextManager[UpstreamStreamLike]: ...


class UpstreamStreamLike(Protocol):
    """What an open provider stream must offer: a status, its bytes, and an error body."""

    @property
    def status_code(self) -> int: ...

    @property
    def ok(self) -> bool: ...

    def aiter_bytes(self) -> AsyncIterator[bytes]: ...

    async def read_error_body(self) -> dict[str, object]: ...
