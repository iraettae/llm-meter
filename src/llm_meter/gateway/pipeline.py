"""The non-stream request path. This module's real product is the ORDER of its steps.

The order encodes the guarantees the whole project is about, and each is checked in
test_pipeline_ordering.py with a spy that records whether it was called:

  - 402 before the provider: budget is reserved before the upstream client is touched, so
    an exhausted tenant never causes a provider call (or a charge).
  - 400 before reserving: an unknown model or an oversized max_tokens is rejected before any
    budget is reserved, so a doomed request never moves money.
  - refund on failure: a provider error releases the reservation and settles zero, so a
    failed call costs the tenant nothing.

  - the provider is never called when the breaker says it is down, and the breaker is
    consulted before any money moves, so shedding load costs one Redis call rather than a
    reservation and a hold that both have to be undone.

Settlement timing. The API does NOT touch the Redis counter after the call. It writes the
ledger rows and the outbox row in one transaction and stops there; the worker reads that row
and releases the reservation (ADR 0001). The alternative, settling inline, is faster and loses
the release whenever the process dies in the gap between the two calls, which is the exact
hole the outbox exists to close. The cost is that `reserved` is briefly high while the worker
catches up, and the reconciler knows the difference between "the worker is behind" and "the
money is lost": see `llm_meter.worker.reconciler`.
"""

import time
import uuid
from contextlib import AsyncExitStack
from dataclasses import dataclass

from llm_meter.gateway.errors import (
    BudgetExceededError,
    CircuitOpenError,
    MaxTokensTooLargeError,
    MissingScopeError,
    ModelNotPricedError,
    RateLimitError,
)
from llm_meter.gateway.ports import (
    BreakerPort,
    BudgetPort,
    LedgerPort,
    RateLimiterPort,
    StreamingUpstream,
    UpstreamPort,
    UpstreamResult,
)
from llm_meter.money import PicoUsd
from llm_meter.observability import (
    Metrics,
    current_trace_id_hex,
    get_tracer,
    inject_traceparent,
)
from llm_meter.outbox import settlement_payload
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

#: The gateway's manual money spans hang off this tracer. Module-scoped, so with no tracer
#: provider configured (offline tests) it is a cheap no-op rather than a per-call lookup.
_TRACER = get_tracer("llm_meter.gateway")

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
        breaker: BreakerPort | None = None,
        breaker_cooldown_hint_seconds: int = 15,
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
        #: Optional so the offline ordering tests can run a pipeline with no breaker at all
        #: and prove that nothing else depends on it.
        self._breaker = breaker
        #: Advisory only: what the client is told to wait. The breaker's real cooldown lives
        #: in Redis and this is a hint for a Retry-After header, so a wrong value delays a
        #: client rather than corrupting a decision.
        self._breaker_cooldown_hint = breaker_cooldown_hint_seconds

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

        # The breaker sits HERE, and the position is a trade-off with two wrong answers.
        #
        # Later (right before the provider call, which is where the original plan put it) is
        # tempting because a claimed half-open probe would then always turn into a real call.
        # But during a provider outage every rejected request would first reserve budget in
        # Redis and write a hold in Postgres, only to refund it: three storage round trips to
        # say "the provider is down", multiplied by the traffic of an incident. The breaker
        # exists to shed load, and that version amplifies it.
        #
        # Earlier (before the rate limit) would let a tenant over their limit consume the one
        # half-open probe.
        #
        # Here, the cost is that a probe claimed by a request which then fails the budget
        # check is wasted. That costs one probe, the claim expires on its TTL, and the next
        # cooldown tries again. Bounded and self-healing, unlike the load amplification.
        if self._breaker is not None:
            breaker = await self._breaker.check(model=request.model)
            if not breaker.allowed:
                raise CircuitOpenError(
                    f"provider circuit is open for {request.model!r}",
                    retry_after_seconds=self._breaker_cooldown_hint,
                )

        # budget.reserve: the money span that says what was reserved and whether Redis was up.
        # A manual span, because auto-instrumentation sees a Redis EVALSHA but cannot know it
        # is a budget reservation rather than any other Lua call.
        with _TRACER.start_as_current_span(
            "budget.reserve",
            attributes={
                "llm_meter.tenant_id": tenant.tenant_id,
                "llm_meter.model": request.model,
                "llm_meter.cost.estimated_pico_usd": int(estimate_cost),
            },
        ) as span:
            reservation = await self._budget.reserve(
                tenant_id=tenant.tenant_id,
                request_id=request.request_id,
                limit_pico_usd=tenant.budget_limit_pico_usd,
                estimate_pico_usd=estimate_cost,
            )
            span.set_attribute("llm_meter.degraded", reservation.degraded)
            span.set_attribute("llm_meter.reservation.allowed", reservation.allowed)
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
        max_out, estimate, estimate_cost = await self._preflight(tenant=tenant, request=request)

        # provider.call: the span that owns the time we do not control. Its trace id becomes
        # the exemplar on the latency histogram, so a p99 spike on the dashboard hands you the
        # exact slow request. Recorded inside the span so current_trace_id_hex() sees it.
        started = time.perf_counter()
        with _TRACER.start_as_current_span(
            "provider.call",
            attributes={"llm_meter.tenant_id": tenant.tenant_id, "llm_meter.model": request.model},
        ):
            result = await self._upstream.complete(
                model=request.model,
                messages=[_message_dict(m) for m in request.messages],
                max_tokens=max_out,
            )
            if self._metrics is not None:
                self._metrics.observe_provider_latency(
                    model=request.model,
                    seconds=time.perf_counter() - started,
                    trace_id=current_trace_id_hex(),
                )
        await self._report_to_breaker(model=request.model, ok=result.ok)

        actual_cost, reported = self._actual_cost(request.model, result, estimate_cost)
        completed = result.ok

        # The Redis counter is NOT touched here. The outbox row written inside this
        # transaction is the instruction to release the reservation, and the worker carries
        # it out. Doing it inline would be faster and would lose the release whenever the
        # process died between the two calls, which is the exact hole the outbox closes.
        await self._ledger.finalize(
            request_id=request.request_id,
            tenant_id=tenant.tenant_id,
            hold_pico_usd=estimate_cost,
            actual_pico_usd=actual_cost if completed else 0,
            model=request.model,
            completed=completed,
            outbox_payload=settlement_payload(
                request_id=request.request_id,
                tenant_id=tenant.tenant_id,
                model=request.model,
                actual_pico_usd=actual_cost if completed else 0,
                prompt_tokens=result.prompt_tokens if completed else 0,
                completion_tokens=result.completion_tokens if completed else 0,
                cached_tokens=result.cached_tokens if completed else 0,
                counts_as_request=completed,
                # The request's traceparent, so the worker's budget.commit span links back to
                # THIS trace. Without it the settlement is a trace orphan and "where did the
                # money go for this request" has no answer.
                traceparent=inject_traceparent(),
            ),
        )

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

        # Capture the request's traceparent NOW, while the request context is live. The
        # settlement runs later in the relay's shielded finalize, after the request span may be
        # gone, so it cannot inject its own; it links back to what we serialise here.
        stack = AsyncExitStack()
        with _TRACER.start_as_current_span(
            "provider.call",
            attributes={
                "llm_meter.tenant_id": tenant.tenant_id,
                "llm_meter.model": request.model,
                "llm_meter.stream": True,
            },
        ):
            traceparent = inject_traceparent()
            upstream = await stack.enter_async_context(
                self._streaming_upstream.stream(
                    model=request.model,
                    messages=[_message_dict(m) for m in request.messages],
                    max_tokens=max_out,
                )
            )

        # The breaker learns from the response STATUS, which httpx gives us before the body.
        # Not from whether the stream later completed: a stream cut half way through is a
        # client or a network event as often as a provider one, and tripping the circuit on it
        # would take a healthy provider offline every time somebody closed a tab.
        await self._report_to_breaker(model=request.model, ok=upstream.ok)

        if not upstream.ok:
            # The provider refused before a single token. Charge nothing, release everything,
            # and hand the caller a normal error response rather than an empty 200 stream.
            body = await upstream.read_error_body()
            await stack.aclose()
            await self._finalize_stream(
                tenant=tenant,
                request=request,
                hold_pico_usd=estimate_cost,
                usage=None,
                traceparent=traceparent,
            )
            if self._metrics is not None:
                self._metrics.record_outcome("provider_error")
            return StreamOpen(relay=None, error_status=upstream.status_code, error_body=body)

        async def finalize(usage: StreamUsage) -> None:
            await self._finalize_stream(
                tenant=tenant,
                request=request,
                hold_pico_usd=estimate_cost,
                usage=usage,
                traceparent=traceparent,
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
        traceparent: str | None = None,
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
            outbox_payload=settlement_payload(
                request_id=request.request_id,
                tenant_id=tenant.tenant_id,
                model=request.model,
                actual_pico_usd=actual,
                prompt_tokens=usage.prompt_tokens if usage is not None else 0,
                completion_tokens=usage.completion_tokens if usage is not None else 0,
                cached_tokens=usage.cached_tokens if usage is not None else 0,
                counts_as_request=charged,
                stream=True,
                traceparent=traceparent,
            ),
        )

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

    async def _report_to_breaker(self, *, model: str, ok: bool) -> None:
        """Tell the breaker how the provider behaved.

        Only the provider's own health counts. A 402 or a 429 from us never reaches here, and
        neither does a 400 from the provider: a breaker that trips on the caller's bad
        requests would take the provider away from everyone else because one tenant sent
        malformed JSON.
        """
        if self._breaker is None:
            return
        if ok:
            await self._breaker.record_success(model=model)
        else:
            await self._breaker.record_failure(model=model)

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
