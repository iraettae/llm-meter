"""The non-stream request path. This module's real product is the ORDER of its steps.

The order encodes the guarantees the whole project is about, and each is checked in
test_pipeline_ordering.py with a spy that records whether it was called:

  - 402 before the provider: budget is reserved before the upstream client is touched, so
    an exhausted tenant never causes a provider call (or a charge).
  - 400 before reserving: an unknown model or an oversized max_tokens is rejected before any
    budget is reserved, so a doomed request never moves money.
  - refund on failure: a provider error releases the reservation and settles zero, so a
    failed call costs the tenant nothing.

Settlement timing, stated because it changes at v0.3.0. The design has the worker release the
Redis reservation from the outbox (ADR 0001). Until that worker exists, there is nothing to
drain the outbox, so `reserved` would grow forever and the budget would wedge after a few
requests. So for v0.1.0 the API settles Redis synchronously here, right after writing the
authoritative Postgres finalize. When the worker lands, this synchronous settle moves to it
and the API stops doing it; the outbox row written here is already what the worker will read.
Postgres-first, then Redis: a crash in between leaves the truth in Postgres and a stale Redis
counter, which is the declared drift the reconciler fixes.
"""

import time
import uuid
from contextlib import AsyncExitStack
from dataclasses import dataclass

from llm_meter.gateway.errors import (
    BudgetExceededError,
    MaxTokensTooLargeError,
    MissingScopeError,
    ModelNotPricedError,
    RateLimitError,
)
from llm_meter.gateway.ports import (
    BudgetPort,
    LedgerPort,
    RateLimiterPort,
    StreamingUpstream,
    UpstreamPort,
    UpstreamResult,
)
from llm_meter.money import PicoUsd
from llm_meter.observability import Metrics
from llm_meter.pricing import Catalog, Usage
from llm_meter.streaming import StreamRelay, StreamUsage
from llm_meter.tokens import ChatMessage, EstimateSource, TokenEstimate, TokenEstimator

__all__ = [
    "CompletionOutcome",
    "CompletionRequest",
    "GatewayPipeline",
    "StreamOpen",
    "TenantContext",
]

_INVOKE_SCOPE = "llm:invoke"


@dataclass(frozen=True, slots=True)
class TenantContext:
    tenant_id: str
    budget_limit_pico_usd: int
    #: Both the default when the client sends no max_tokens AND the per-request ceiling.
    #: A client asking for more than this is a 400 before any reservation.
    default_max_tokens: int
    rate_limit_rps: int
    rate_limit_tokens_per_minute: int
    scopes: frozenset[str]


@dataclass(frozen=True, slots=True)
class CompletionRequest:
    request_id: str
    model: str
    messages: list[ChatMessage]
    requested_max_tokens: int | None
    stream: bool = False


@dataclass(frozen=True, slots=True)
class StreamOpen:
    """Either an open relay, or the provider's refusal before any tokens were generated."""

    relay: StreamRelay | None
    error_status: int | None
    error_body: dict[str, object] | None


@dataclass(frozen=True, slots=True)
class CompletionOutcome:
    status_code: int
    body: dict[str, object]
    #: What was actually charged, pico_usd. Zero for a provider failure.
    actual_pico_usd: int
    #: What was reserved up front, pico_usd. The gap to actual is reservation efficiency.
    estimate_pico_usd: int
    estimate_source: EstimateSource
    provider_reported_usage: bool


class GatewayPipeline:
    def __init__(
        self,
        *,
        catalog: Catalog,
        estimator: TokenEstimator,
        rate_limiter: RateLimiterPort,
        budget: BudgetPort,
        ledger: LedgerPort,
        upstream: UpstreamPort,
        metrics: Metrics | None = None,
        streaming_upstream: StreamingUpstream | None = None,
    ) -> None:
        self._catalog = catalog
        self._estimator = estimator
        self._rate = rate_limiter
        self._budget = budget
        self._ledger = ledger
        self._upstream = upstream
        self._metrics = metrics
        #: Optional so a test double for the non-streaming path need not implement SSE.
        self._streaming_upstream = streaming_upstream

    async def _preflight(
        self, *, tenant: TenantContext, request: CompletionRequest
    ) -> tuple[int, TokenEstimate, PicoUsd]:
        """Everything that can reject WITHOUT reserving budget or calling the provider.

        Shared by the streaming and non-streaming paths so both reject in the same order for
        the same reasons; a stream that skipped one of these would be a hole in the gate.
        Returns the resolved output budget, the prompt estimate, and the cost to reserve.
        """
        if _INVOKE_SCOPE not in tenant.scopes:
            raise MissingScopeError(f"this key lacks the {_INVOKE_SCOPE!r} scope")

        if request.model not in self._catalog:
            # No price means no honest pre-flight cost. Reject rather than guess.
            raise ModelNotPricedError(f"no price for model {request.model!r}")

        max_out = self._resolve_max_tokens(tenant, request)

        estimate = self._estimator.estimate_prompt(request.model, request.messages)
        # Pessimistic reserve: prompt at input price plus the full output budget at output
        # price, no cache assumed. The refund at finalize returns whatever was not used.
        estimate_cost = self._catalog.cost_of(
            request.model,
            Usage(input_tokens=estimate.tokens, output_tokens=max_out, cached_input_tokens=0),
        )

        decision = await self._rate.check(
            tenant_id=tenant.tenant_id,
            rps_max=tenant.rate_limit_rps,
            tokens_per_minute_max=tenant.rate_limit_tokens_per_minute,
            token_cost=estimate.tokens + max_out,
        )
        if not decision.allowed:
            raise RateLimitError("rate limit exceeded", retry_after_ms=decision.retry_after_ms)

        reservation = await self._budget.reserve(
            tenant_id=tenant.tenant_id,
            request_id=request.request_id,
            limit_pico_usd=tenant.budget_limit_pico_usd,
            estimate_pico_usd=estimate_cost,
        )
        if not reservation.allowed:
            # 402 BEFORE the provider is called, on the streaming path too.
            raise BudgetExceededError(
                "insufficient budget", remaining_pico_usd=reservation.remaining_pico_usd
            )

        await self._ledger.write_hold(
            request_id=request.request_id,
            tenant_id=tenant.tenant_id,
            estimate_pico_usd=estimate_cost,
            model=request.model,
            estimate_source=estimate.source,
        )
        return max_out, estimate, estimate_cost

    async def complete(
        self, *, tenant: TenantContext, request: CompletionRequest
    ) -> CompletionOutcome:
        # --- everything up to here can reject WITHOUT reserving budget or calling upstream ---
        if _INVOKE_SCOPE not in tenant.scopes:
            raise MissingScopeError(f"this key lacks the {_INVOKE_SCOPE!r} scope")

        if request.model not in self._catalog:
            # No price means no honest pre-flight cost. Reject rather than guess.
            raise ModelNotPricedError(f"no price for model {request.model!r}")

        max_out = self._resolve_max_tokens(tenant, request)

        estimate = self._estimator.estimate_prompt(request.model, request.messages)
        # Pessimistic reserve: prompt at input price plus the full output budget at output
        # price, no cache assumed. The refund at finalize returns whatever was not used.
        estimate_cost = self._catalog.cost_of(
            request.model,
            Usage(input_tokens=estimate.tokens, output_tokens=max_out, cached_input_tokens=0),
        )

        decision = await self._rate.check(
            tenant_id=tenant.tenant_id,
            rps_max=tenant.rate_limit_rps,
            tokens_per_minute_max=tenant.rate_limit_tokens_per_minute,
            token_cost=estimate.tokens + max_out,
        )
        if not decision.allowed:
            raise RateLimitError("rate limit exceeded", retry_after_ms=decision.retry_after_ms)

        reservation = await self._budget.reserve(
            tenant_id=tenant.tenant_id,
            request_id=request.request_id,
            limit_pico_usd=tenant.budget_limit_pico_usd,
            estimate_pico_usd=estimate_cost,
        )
        if not reservation.allowed:
            # 402 BEFORE the provider is called. The upstream client is not touched below
            # unless this passed.
            raise BudgetExceededError(
                "insufficient budget", remaining_pico_usd=reservation.remaining_pico_usd
            )

        # --- money is now committed to; from here every path must finalize the ledger ---
        await self._ledger.write_hold(
            request_id=request.request_id,
            tenant_id=tenant.tenant_id,
            estimate_pico_usd=estimate_cost,
            model=request.model,
            estimate_source=estimate.source,
        )

        started = time.perf_counter()
        result = await self._upstream.complete(
            model=request.model,
            messages=[_message_dict(m) for m in request.messages],
            max_tokens=max_out,
        )
        if self._metrics is not None:
            self._metrics.observe_provider_latency(
                model=request.model, seconds=time.perf_counter() - started
            )

        actual_cost, reported = self._actual_cost(request.model, result, estimate_cost)
        completed = result.ok

        await self._ledger.finalize(
            request_id=request.request_id,
            tenant_id=tenant.tenant_id,
            hold_pico_usd=estimate_cost,
            actual_pico_usd=actual_cost if completed else 0,
            model=request.model,
            completed=completed,
            outbox_payload={
                "request_id": request.request_id,
                "tenant_id": tenant.tenant_id,
                "actual_pico_usd": actual_cost if completed else 0,
                "model": request.model,
            },
        )

        # Redis settle AFTER the authoritative Postgres write (see module docstring). Moves to
        # the worker at v0.3.0.
        if completed:
            await self._budget.settle(
                tenant_id=tenant.tenant_id,
                request_id=request.request_id,
                actual_cost_pico_usd=actual_cost,
            )
        else:
            await self._budget.release(tenant_id=tenant.tenant_id, request_id=request.request_id)

        if self._metrics is not None:
            self._metrics.record_outcome("allowed" if completed else "provider_error")
            self._metrics.record_cost(
                model=request.model,
                estimated_pico_usd=estimate_cost,
                reported_pico_usd=actual_cost if completed else 0,
            )

        return CompletionOutcome(
            status_code=result.status_code,
            body=result.body,
            actual_pico_usd=actual_cost if completed else 0,
            estimate_pico_usd=estimate_cost,
            estimate_source=estimate.source,
            provider_reported_usage=reported,
        )

    async def open_stream(self, *, tenant: TenantContext, request: CompletionRequest) -> StreamOpen:
        """Pre-flight, then open the provider's stream.

        Split in two on purpose. The pre-flight (and the provider's response status, which
        httpx gives us before the body) happens here, while a proper status code can still be
        returned. Only after that does the caller start a 200 body it cannot take back.

        The returned relay owns the upstream connection: closing it releases the connection
        and stops the generation, and that close runs inside the relay's shield.
        """
        if self._streaming_upstream is None:
            raise RuntimeError("this pipeline was built without a streaming upstream")

        max_out, _estimate, estimate_cost = await self._preflight(tenant=tenant, request=request)

        stack = AsyncExitStack()
        upstream = await stack.enter_async_context(
            self._streaming_upstream.stream(
                model=request.model,
                messages=[_message_dict(m) for m in request.messages],
                max_tokens=max_out,
            )
        )

        if not upstream.ok:
            # The provider refused before a single token. Charge nothing, release everything,
            # and hand the caller a normal error response rather than an empty 200 stream.
            body = await upstream.read_error_body()
            await stack.aclose()
            await self._finalize_stream(
                tenant=tenant, request=request, hold_pico_usd=estimate_cost, usage=None
            )
            if self._metrics is not None:
                self._metrics.record_outcome("provider_error")
            return StreamOpen(relay=None, error_status=upstream.status_code, error_body=body)

        async def finalize(usage: StreamUsage) -> None:
            await self._finalize_stream(
                tenant=tenant, request=request, hold_pico_usd=estimate_cost, usage=usage
            )

        relay = StreamRelay(chunks=upstream.aiter_bytes(), finalizer=finalize, closer=stack.aclose)
        return StreamOpen(relay=relay, error_status=None, error_body=None)

    async def _finalize_stream(
        self,
        *,
        tenant: TenantContext,
        request: CompletionRequest,
        hold_pico_usd: PicoUsd,
        usage: StreamUsage | None,
    ) -> None:
        """Settle a stream: what it actually cost, whether it finished or was cut.

        `usage=None` means the provider never started, so nothing is charged. Otherwise the
        cost comes from whatever the accounting has, which for a cut stream is our own count
        of the tokens that went past. A stream is charged even when nobody read the end of it,
        because the provider generated (and will bill for) those tokens either way.
        """
        actual = PicoUsd(0)
        if usage is not None:
            actual = self._catalog.cost_of(
                request.model,
                Usage(
                    input_tokens=usage.prompt_tokens or 0,
                    output_tokens=usage.completion_tokens,
                    cached_input_tokens=usage.cached_tokens,
                ),
            )
        charged = usage is not None

        await self._ledger.finalize(
            request_id=request.request_id,
            tenant_id=tenant.tenant_id,
            hold_pico_usd=hold_pico_usd,
            actual_pico_usd=actual,
            model=request.model,
            completed=charged,
            outbox_payload={
                "request_id": request.request_id,
                "tenant_id": tenant.tenant_id,
                "actual_pico_usd": actual,
                "model": request.model,
                "stream": True,
            },
        )
        if charged:
            await self._budget.settle(
                tenant_id=tenant.tenant_id,
                request_id=request.request_id,
                actual_cost_pico_usd=actual,
            )
        else:
            await self._budget.release(tenant_id=tenant.tenant_id, request_id=request.request_id)

        if self._metrics is not None and usage is not None:
            self._metrics.record_outcome("allowed" if usage.completed else "client_disconnect")
            self._metrics.record_cost(
                model=request.model,
                estimated_pico_usd=hold_pico_usd,
                reported_pico_usd=actual,
            )

    def _resolve_max_tokens(self, tenant: TenantContext, request: CompletionRequest) -> int:
        if request.requested_max_tokens is None:
            return tenant.default_max_tokens
        if request.requested_max_tokens > tenant.default_max_tokens:
            raise MaxTokensTooLargeError(
                f"requested max_tokens {request.requested_max_tokens} exceeds the tenant "
                f"limit {tenant.default_max_tokens}"
            )
        return request.requested_max_tokens

    def _actual_cost(
        self, model: str, result: UpstreamResult, estimate_cost: PicoUsd
    ) -> tuple[PicoUsd, bool]:
        if not result.ok:
            return PicoUsd(0), False
        if result.reported_usage:
            usage = Usage(
                input_tokens=result.prompt_tokens or 0,
                output_tokens=result.completion_tokens or 0,
                cached_input_tokens=result.cached_tokens,
            )
            return self._catalog.cost_of(model, usage), True
        # Provider completed but reported no usage. We do not know the true cost, so we charge
        # the reservation we made and record that it was not provider-reported. Refining this
        # by counting the returned text ourselves is a later improvement; over-charging our own
        # estimate is safer than under-charging a blind zero.
        return estimate_cost, False


def _message_dict(message: ChatMessage) -> dict[str, object]:
    out: dict[str, object] = {"role": message.role, "content": message.content}
    if message.name is not None:
        out["name"] = message.name
    return out


def new_request_id() -> str:
    return str(uuid.uuid4())
