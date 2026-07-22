"""The stage-4 proof: the worker's settlement span links back to the request that caused it.

The money question this whole tag exists for is "where did the money settle for THIS request".
The settlement runs in the worker, in another process, after the request has returned, so its
span is not a child of the request; a child would claim to live inside the request's lifetime.
It is a LINK: the worker's `budget.commit` span gets its own trace and points back at the
request's trace through a span link. The thread that carries the pointer across the process
boundary is the `traceparent` serialised into the outbox row.

`test_worker_span_linked_to_request_trace` is the named test. It drives the real pipeline (which
serialises the traceparent) and the real worker (which links from it) and asserts the emitted
span links to the request trace. It goes RED when the pipeline stops putting the traceparent in
the outbox row: the row then carries no traceparent, the worker builds no link, and the
settlement is a trace orphan. Demonstrated by deleting `traceparent=inject_traceparent()` from
the pipeline and watching the link count go to zero.
"""

import uuid
from collections.abc import Awaitable, Callable, Iterator

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.gateway import GatewayPipeline, UpstreamResult
from llm_meter.gateway.pipeline import CompletionRequest, TenantContext
from llm_meter.ledger import PostgresLedger
from llm_meter.observability import inject_traceparent, link_from_traceparent
from llm_meter.pricing import DEFAULT_CATALOG
from llm_meter.redisops import BudgetGate, RateLimiter
from llm_meter.tokens import ChatMessage, TiktokenProvider, TokenEstimator
from llm_meter.worker import OutboxWorker


@pytest.fixture
def spans() -> Iterator[InMemorySpanExporter]:
    """Capture every span the global tracers emit, into memory.

    Works whether or not a provider is already installed: if one is (another test, or the app),
    a second processor is added to it; if not, one is installed. Either way the module-level
    tracers in the pipeline and the worker, which bind late to the global provider, feed here.
    """
    exporter = InMemorySpanExporter()
    provider = trace.get_tracer_provider()
    if isinstance(provider, TracerProvider):
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
    exporter.clear()
    yield exporter
    exporter.clear()


def _find(exporter: InMemorySpanExporter, name: str) -> ReadableSpan:
    matches = [s for s in exporter.get_finished_spans() if s.name == name]
    assert len(matches) == 1, f"expected one {name!r} span, got {len(matches)}"
    return matches[0]


# --- the fast offline unit: the link is a sibling, not a child --------------------------------


def test_a_link_points_back_without_claiming_to_be_a_child(spans: InMemorySpanExporter) -> None:
    """The mechanism in isolation, no storage. A span built from a traceparent link shares the
    linked trace id but has its OWN, which is the difference between a link and a parent.

    Requests the `spans` fixture only to install a real tracer provider: without one, every
    span is a non-recording no-op and there is no traceparent to inject.
    """
    tracer = trace.get_tracer("test")
    with tracer.start_as_current_span("request") as request_span:
        request_trace_id = request_span.get_span_context().trace_id
        traceparent = inject_traceparent()

    assert traceparent is not None
    link = link_from_traceparent(traceparent)
    assert link is not None
    assert link.context.trace_id == request_trace_id

    worker_span = tracer.start_span("budget.commit", context=None, links=[link])
    try:
        ctx = worker_span.get_span_context()
        assert ctx.trace_id != request_trace_id, "a link must not share the request's trace id"
    finally:
        worker_span.end()


def test_no_traceparent_means_no_link_not_a_crash() -> None:
    """A row written outside a trace, or by an api from before this field existed, carries no
    traceparent. The worker must draw an honest unlinked span, not raise."""
    assert link_from_traceparent(None) is None
    assert link_from_traceparent("") is None
    assert link_from_traceparent("not-a-valid-traceparent") is None


# --- the named integration test: real pipeline, real worker -----------------------------------

pytestmark: list[pytest.MarkDecorator] = []


class _OkUpstream:
    """A provider that always succeeds, so the test is about the trace and not about HTTP."""

    async def complete(
        self, *, model: str, messages: list[dict[str, object]], max_tokens: int
    ) -> UpstreamResult:
        return UpstreamResult(
            status_code=200,
            body={"choices": [{"message": {"content": "hi"}}]},
            prompt_tokens=10,
            completion_tokens=5,
            cached_tokens=0,
        )


@pytest.mark.integration
async def test_worker_span_linked_to_request_trace(
    spans: InMemorySpanExporter,
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_url: str,
    make_tenant: Callable[..., Awaitable[str]],
) -> None:
    redis: Redis = Redis.from_url(redis_url)
    await redis.flushall()
    async with sessionmaker() as session, session.begin():
        await session.execute(text("DELETE FROM outbox"))

    tenant_id = await make_tenant()
    pipeline = GatewayPipeline(
        catalog=DEFAULT_CATALOG,
        estimator=TokenEstimator(TiktokenProvider()),
        rate_limiter=RateLimiter(redis),
        budget=BudgetGate(redis),
        ledger=PostgresLedger(sessionmaker),
        upstream=_OkUpstream(),
    )
    tenant = TenantContext(
        tenant_id=tenant_id,
        budget_limit_pico_usd=10**15,
        default_max_tokens=1024,
        rate_limit_rps=1000,
        rate_limit_tokens_per_minute=10**9,
        scopes=frozenset({"llm:invoke"}),
    )
    request = CompletionRequest(
        request_id=str(uuid.uuid4()),
        model="gpt-5.4",
        messages=[ChatMessage(role="user", content="count for me")],
        requested_max_tokens=16,
    )

    # The request runs inside a request span, exactly as the FastAPI instrumentation would put
    # it. The pipeline serialises this span's traceparent into the outbox row it writes.
    tracer = trace.get_tracer("test")
    with tracer.start_as_current_span("request") as request_span:
        request_trace_id = request_span.get_span_context().trace_id
        await pipeline.complete(tenant=tenant, request=request)

    # The worker settles the row and emits the linked budget.commit span.
    handled = await OutboxWorker(sessionmaker, BudgetGate(redis)).drain_once()
    assert handled == 1

    commit = _find(spans, "budget.commit")
    assert commit.links, "the settlement span has no link: the finalize is a trace orphan"
    assert commit.links[0].context.trace_id == request_trace_id, (
        "the settlement links to the wrong trace"
    )
    # A link, not a parent: the worker span has its own trace.
    assert commit.context is not None
    assert commit.context.trace_id != request_trace_id
    assert commit.attributes is not None
    assert commit.attributes.get("llm_meter.linked") is True

    await redis.aclose()
