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
    UpstreamPort,
    UpstreamResult,
)
from llm_meter.money import PicoUsd
from llm_meter.observability import Metrics
from llm_meter.pricing import Catalog, Usage
from llm_meter.tokens import ChatMessage, EstimateSource, TokenEstimator

__all__ = ["CompletionOutcome", "CompletionRequest", "GatewayPipeline", "TenantContext"]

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
    ) -> None:
        self._catalog = catalog
        self._estimator = estimator
        self._rate = rate_limiter
        self._budget = budget
        self._ledger = ledger
        self._upstream = upstream
        self._metrics = metrics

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
