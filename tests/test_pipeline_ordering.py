"""The request path's ORDER, proved with spies that record what ran.

No Postgres, no Redis, no HTTP: the pipeline depends on Protocols, so the ordering guarantees
are checked in isolation. The load-bearing one is test_budget_exhausted_never_calls_upstream,
the offline half of "402 before the provider" (the other half, fake-upstream received zero
requests, lives in the integration test once a runtime exists).
"""

import pytest

from llm_meter.breaker import BreakerDecision, CircuitState
from llm_meter.gateway import (
    BudgetExceededError,
    CircuitOpenError,
    CompletionRequest,
    GatewayPipeline,
    MaxTokensTooLargeError,
    MissingScopeError,
    ModelNotPricedError,
    RateLimitError,
    TenantContext,
    UpstreamResult,
)
from llm_meter.outbox import parse_settlement
from llm_meter.pricing import DEFAULT_CATALOG
from llm_meter.redisops import RateDecision, ReserveResult, SettleResult
from llm_meter.tokens import ChatMessage, EstimateSource, TokenEstimator
from llm_meter.tokens.estimator import Encoder


class WordEncoder:
    def encode(self, text: str) -> list[int]:
        return [0] * len(text.split())


class FixedTokenizer:
    def for_model(self, model: str) -> tuple[Encoder | None, bool]:
        return WordEncoder(), False


class SpyRate:
    def __init__(self, *, allowed: bool = True) -> None:
        self.allowed = allowed
        self.calls = 0

    async def check(
        self, *, tenant_id: str, rps_max: int, tokens_per_minute_max: int, token_cost: int
    ) -> RateDecision:
        self.calls += 1
        return RateDecision(allowed=self.allowed, retry_after_ms=0 if self.allowed else 1500)


class SpyBudget:
    def __init__(self, *, allowed: bool = True, order: list[str] | None = None) -> None:
        self.allowed = allowed
        self.reserve_calls = 0
        self.settle_calls = 0
        self.release_calls = 0
        self._order = order

    async def reserve(
        self, *, tenant_id: str, request_id: str, limit_pico_usd: int, estimate_pico_usd: int
    ) -> ReserveResult:
        self.reserve_calls += 1
        if self._order is not None:
            self._order.append("budget.reserve")
        remaining = limit_pico_usd - estimate_pico_usd if self.allowed else 0
        return ReserveResult(allowed=self.allowed, remaining_pico_usd=remaining)

    async def settle(
        self, *, tenant_id: str, request_id: str, actual_cost_pico_usd: int
    ) -> SettleResult:
        self.settle_calls += 1
        if self._order is not None:
            self._order.append("budget.settle")
        return SettleResult(released_estimate_pico_usd=1, new_used_pico_usd=actual_cost_pico_usd)

    async def release(self, *, tenant_id: str, request_id: str) -> SettleResult:
        self.release_calls += 1
        return SettleResult(released_estimate_pico_usd=1, new_used_pico_usd=0)


class SpyLedger:
    def __init__(self, *, order: list[str] | None = None) -> None:
        self.holds: list[int] = []
        self.finalizations: list[dict[str, object]] = []
        #: What the worker will actually be handed. Checked rather than assumed: the settle
        #: no longer happens on this path, so this payload IS the settlement.
        self.payloads: list[dict[str, object]] = []
        self._order = order

    async def write_hold(
        self,
        *,
        request_id: str,
        tenant_id: str,
        estimate_pico_usd: int,
        model: str,
        estimate_source: EstimateSource,
    ) -> None:
        self.holds.append(estimate_pico_usd)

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
    ) -> None:
        if self._order is not None:
            self._order.append("ledger.finalize")
        self.finalizations.append(
            {"hold": hold_pico_usd, "actual": actual_pico_usd, "completed": completed}
        )
        self.payloads.append(outbox_payload)


class SpyUpstream:
    def __init__(self, result: UpstreamResult) -> None:
        self.result = result
        self.calls = 0

    async def complete(
        self, *, model: str, messages: list[dict[str, object]], max_tokens: int
    ) -> UpstreamResult:
        self.calls += 1
        return self.result


def _ok_result() -> UpstreamResult:
    return UpstreamResult(
        status_code=200,
        body={"choices": [{"message": {"content": "hi"}}]},
        prompt_tokens=100,
        completion_tokens=50,
        cached_tokens=0,
    )


def _tenant(**over: object) -> TenantContext:
    defaults: dict[str, object] = {
        "tenant_id": "t-1",
        "budget_limit_pico_usd": 9_000_000_000_000,  # generous
        "default_max_tokens": 1024,
        "rate_limit_rps": 100,
        "rate_limit_tokens_per_minute": 1_000_000,
        "scopes": frozenset({"llm:invoke"}),
    }
    defaults.update(over)
    return TenantContext(**defaults)  # type: ignore[arg-type]


def _request(**over: object) -> CompletionRequest:
    defaults: dict[str, object] = {
        "request_id": "r-1",
        "model": "gpt-5.4",
        "messages": [ChatMessage(role="user", content="one two three")],
        "requested_max_tokens": None,
    }
    defaults.update(over)
    return CompletionRequest(**defaults)  # type: ignore[arg-type]


def _pipeline(
    *,
    rate: SpyRate | None = None,
    budget: SpyBudget | None = None,
    ledger: SpyLedger | None = None,
    upstream: SpyUpstream | None = None,
    breaker: SpyBreaker | None = None,
) -> tuple[GatewayPipeline, SpyRate, SpyBudget, SpyLedger, SpyUpstream]:
    rate = rate or SpyRate()
    budget = budget or SpyBudget()
    ledger = ledger or SpyLedger()
    upstream = upstream or SpyUpstream(_ok_result())
    pipeline = GatewayPipeline(
        catalog=DEFAULT_CATALOG,
        estimator=TokenEstimator(FixedTokenizer()),
        rate_limiter=rate,
        budget=budget,
        ledger=ledger,
        upstream=upstream,
        breaker=breaker,
    )
    return pipeline, rate, budget, ledger, upstream


async def test_happy_path_charges_reported_usage() -> None:
    pipeline, _, budget, ledger, upstream = _pipeline()
    outcome = await pipeline.complete(tenant=_tenant(), request=_request())

    assert outcome.status_code == 200
    assert upstream.calls == 1
    assert budget.reserve_calls == 1
    # The request path reserves and then leaves Redis alone. The release is the worker's job
    # now, carried by the outbox row below.
    assert budget.settle_calls == 0
    assert budget.release_calls == 0
    instruction = parse_settlement(ledger.payloads[0])
    assert instruction.actual_pico_usd == outcome.actual_pico_usd
    assert instruction.counts_as_request is True
    # actual from reported usage (100 in, 50 out on gpt-5.4), not the estimate.
    assert outcome.provider_reported_usage is True
    assert outcome.actual_pico_usd > 0
    assert len(ledger.holds) == 1
    assert ledger.finalizations[0]["completed"] is True


async def test_budget_exhausted_never_calls_upstream() -> None:
    """The offline half of 402-before-the-provider. THE test.

    A denied reservation must raise before the upstream client is touched, and before any
    hold is written. If the reserve step ever moved after the upstream call, this reddens.
    """
    pipeline, _, budget, ledger, upstream = _pipeline(budget=SpyBudget(allowed=False))

    with pytest.raises(BudgetExceededError):
        await pipeline.complete(tenant=_tenant(), request=_request())

    assert budget.reserve_calls == 1
    assert upstream.calls == 0  # the provider was never called
    assert ledger.holds == []  # nothing was held
    assert budget.settle_calls == 0
    assert budget.release_calls == 0


async def test_unknown_model_rejected_before_reserving() -> None:
    """400 before any money moves."""
    pipeline, rate, budget, ledger, upstream = _pipeline()

    with pytest.raises(ModelNotPricedError):
        await pipeline.complete(tenant=_tenant(), request=_request(model="gpt-9-imaginary"))

    assert budget.reserve_calls == 0
    assert rate.calls == 0
    assert upstream.calls == 0
    assert ledger.holds == []


async def test_oversized_max_tokens_rejected_before_reserving() -> None:
    pipeline, _, budget, _, upstream = _pipeline()

    with pytest.raises(MaxTokensTooLargeError):
        await pipeline.complete(
            tenant=_tenant(default_max_tokens=100),
            request=_request(requested_max_tokens=5000),
        )

    assert budget.reserve_calls == 0
    assert upstream.calls == 0


async def test_missing_scope_rejected_first() -> None:
    pipeline, rate, budget, _, upstream = _pipeline()

    with pytest.raises(MissingScopeError):
        await pipeline.complete(
            tenant=_tenant(scopes=frozenset({"usage:read"})), request=_request()
        )

    assert rate.calls == 0
    assert budget.reserve_calls == 0
    assert upstream.calls == 0


async def test_rate_limited_before_reserving() -> None:
    pipeline, _, budget, _, upstream = _pipeline(rate=SpyRate(allowed=False))

    with pytest.raises(RateLimitError) as exc:
        await pipeline.complete(tenant=_tenant(), request=_request())

    assert exc.value.retry_after_ms == 1500
    assert budget.reserve_calls == 0
    assert upstream.calls == 0


async def test_provider_failure_refunds_and_charges_zero() -> None:
    """A provider 503: the reservation is released and the ledger finalizes at zero cost."""
    failure = UpstreamResult(
        status_code=503,
        body={"error": "upstream down"},
        prompt_tokens=None,
        completion_tokens=None,
        cached_tokens=0,
    )
    pipeline, _, budget, ledger, upstream = _pipeline(upstream=SpyUpstream(failure))

    outcome = await pipeline.complete(tenant=_tenant(), request=_request())

    assert outcome.status_code == 503
    assert outcome.actual_pico_usd == 0
    assert upstream.calls == 1
    assert budget.settle_calls == 0
    assert budget.release_calls == 0
    assert ledger.finalizations[0]["completed"] is False
    assert ledger.finalizations[0]["actual"] == 0
    # The hold comes back through the outbox, and the row says this request never happened,
    # so it must not appear in the hourly rollup as one that did.
    instruction = parse_settlement(ledger.payloads[0])
    assert instruction.actual_pico_usd == 0
    assert instruction.counts_as_request is False


async def test_completed_without_reported_usage_charges_estimate_marked_heuristic() -> None:
    """Provider omitted usage: we charge our reservation and record it as not provider-reported."""
    no_usage = UpstreamResult(
        status_code=200,
        body={"choices": [{"message": {"content": "hi"}}]},
        prompt_tokens=None,
        completion_tokens=None,
        cached_tokens=0,
    )
    pipeline, _, budget, _, _ = _pipeline(upstream=SpyUpstream(no_usage))

    outcome = await pipeline.complete(tenant=_tenant(), request=_request())

    assert outcome.status_code == 200
    assert outcome.provider_reported_usage is False
    assert outcome.actual_pico_usd == outcome.estimate_pico_usd
    assert budget.settle_calls == 0


async def test_redis_is_not_touched_after_the_provider_call() -> None:
    """The v0.3.0 guarantee: the request path stops at the ledger.

    Before the worker existed, this path settled Redis itself right after the Postgres write,
    and a process that died in between lost the release with nothing left to say it should
    have happened. Now the outbox row written INSIDE the finalize transaction is the whole
    record of the settlement, and the only Redis call on this path is the reservation.

    Both spies append to one shared order log, so the assertion sees the true sequence.
    """
    order: list[str] = []
    pipeline, _, _, _, _ = _pipeline(budget=SpyBudget(order=order), ledger=SpyLedger(order=order))
    await pipeline.complete(tenant=_tenant(), request=_request())

    assert order == ["budget.reserve", "ledger.finalize"]


class SpyBreaker:
    """Records what the pipeline told it, and answers what the test told it to answer."""

    def __init__(self, *, allowed: bool = True) -> None:
        self.allowed = allowed
        self.checks = 0
        self.successes = 0
        self.failures = 0

    async def check(self, *, model: str) -> BreakerDecision:
        self.checks += 1
        return BreakerDecision(
            allowed=self.allowed,
            state=CircuitState.closed if self.allowed else CircuitState.open,
        )

    async def record_success(self, *, model: str) -> None:
        self.successes += 1

    async def record_failure(self, *, model: str) -> None:
        self.failures += 1


async def test_open_circuit_refuses_before_reserving_anything() -> None:
    """An open breaker sheds load, and shedding load means spending nothing to do it.

    The point is not just the 503. It is that a provider outage does not turn into a flood of
    Redis reservations and Postgres holds that all have to be undone: during an incident that
    amplification is exactly what the breaker exists to prevent.
    """
    breaker = SpyBreaker(allowed=False)
    pipeline, _, budget, ledger, upstream = _pipeline(breaker=breaker)

    with pytest.raises(CircuitOpenError) as exc:
        await pipeline.complete(tenant=_tenant(), request=_request())

    assert exc.value.status_code == 503
    assert breaker.checks == 1
    assert upstream.calls == 0
    assert budget.reserve_calls == 0  # nothing reserved
    assert ledger.holds == []  # nothing written
    assert ledger.finalizations == []  # and so nothing to undo


async def test_the_breaker_hears_about_the_provider_and_only_the_provider() -> None:
    breaker = SpyBreaker()
    pipeline, _, _, _, _ = _pipeline(breaker=breaker)
    await pipeline.complete(tenant=_tenant(), request=_request())
    assert (breaker.successes, breaker.failures) == (1, 0)

    failure = UpstreamResult(
        status_code=503,
        body={"error": "upstream down"},
        prompt_tokens=None,
        completion_tokens=None,
        cached_tokens=0,
    )
    breaker = SpyBreaker()
    pipeline, _, _, _, _ = _pipeline(upstream=SpyUpstream(failure), breaker=breaker)
    await pipeline.complete(tenant=_tenant(), request=_request())
    assert (breaker.successes, breaker.failures) == (0, 1)

    # A rejection of OURS never reaches the breaker: a tenant out of budget says nothing
    # about the provider's health, and a breaker that learned from it would take the provider
    # away from every other tenant.
    breaker = SpyBreaker()
    pipeline, _, _, _, _ = _pipeline(budget=SpyBudget(allowed=False), breaker=breaker)
    with pytest.raises(BudgetExceededError):
        await pipeline.complete(tenant=_tenant(), request=_request())
    assert (breaker.successes, breaker.failures) == (0, 0)
