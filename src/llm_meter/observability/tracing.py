"""OpenTelemetry tracing: the manual money spans, and the trace context that crosses processes.

Two things here are the point, and both are things auto-instrumentation cannot do for us.

**The manual money spans.** `budget.reserve`, `provider.call` and `budget.commit` carry the
attributes that answer "where did the money go for this request" (tenant, model, estimated and
reported cost, degraded). Auto-instrumentation traces the HTTP request and the SQL and the Redis
calls, but it has no idea which of those is a reservation and which is a settlement, so the money
story is ours to draw.

**The link across the api/worker boundary.** The settlement runs in the worker, in a different
process, after the request that caused it has already returned. Its span must attach to the
request's trace or the finalize is an orphan and the money question has no answer. But it must
attach as a LINK, not as a child: a child span claims to live inside its parent's lifetime, and
this one outlives the request by design. So the api serialises the request's `traceparent` into
the outbox row, and the worker builds a `Link` from it (`link_from_traceparent`) and starts its
span with `context=None, links=[link]` so the span gets its own trace and merely points back.

Configuration is deliberately tolerant of "no collector": `configure_tracing` still installs a
real `TracerProvider` when no OTLP endpoint is set, so spans get real trace ids (the exemplar
needs one) even with nowhere to export them. Tests pass their own in-memory exporter.
"""

import os

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter
from opentelemetry.trace import Link, format_trace_id
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from llm_meter.observability.logging import get_logger

__all__ = [
    "configure_tracing",
    "current_trace_id_hex",
    "get_tracer",
    "inject_traceparent",
    "link_from_traceparent",
]

_log = get_logger("llm_meter.tracing")
_propagator = TraceContextTextMapPropagator()
_configured = False


def configure_tracing(service_name: str, *, span_exporter: SpanExporter | None = None) -> None:
    """Install the global tracer provider once, at process start.

    An explicit `span_exporter` wins (tests pass an in-memory one). Otherwise, if
    `OTEL_EXPORTER_OTLP_ENDPOINT` is set, spans are batched to that collector over OTLP/HTTP.
    With neither, a provider is still installed so spans exist and carry real trace ids; they
    simply go nowhere. Idempotent: OTel refuses to replace an installed provider, and calling
    this twice is a no-op rather than an error.
    """
    global _configured
    if _configured:
        return
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    exporter = span_exporter or _otlp_exporter_from_env()
    if exporter is not None:
        provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    _configured = True
    _log.info("tracing_configured", service=service_name, exporting=exporter is not None)


def _otlp_exporter_from_env() -> SpanExporter | None:
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return None
    # Imported lazily so a deployment without a collector (and without the exporter's transitive
    # requests/protobuf on the path at import time) still starts.
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

    return OTLPSpanExporter()


def get_tracer(name: str) -> trace.Tracer:
    return trace.get_tracer(name)


def inject_traceparent() -> str | None:
    """Serialise the current span's context to a W3C `traceparent` string, for the outbox row.

    Returns None when there is no recording span (nothing to link to), so a settlement written
    outside a request simply carries no traceparent rather than a malformed one.
    """
    if not trace.get_current_span().get_span_context().is_valid:
        return None
    carrier: dict[str, str] = {}
    _propagator.inject(carrier)
    return carrier.get("traceparent")


def link_from_traceparent(traceparent: str | None) -> Link | None:
    """Build a span `Link` back to the request trace from a serialised `traceparent`.

    A Link, not a parent: the caller passes `context=None` to `start_span` so its span gets a
    fresh trace and only points back. Returns None for a missing or unparseable traceparent, so
    the worker degrades to an unlinked (honest) span rather than crashing on a bad row.
    """
    if not traceparent:
        return None
    ctx = _propagator.extract({"traceparent": traceparent})
    span_context = trace.get_current_span(ctx).get_span_context()
    if not span_context.is_valid:
        return None
    return Link(span_context, attributes={"llm_meter.link": "original_request"})


def current_trace_id_hex() -> str | None:
    """The current trace id as 32 lowercase hex chars, for a metric exemplar. None if no span.

    32 hex plus the label key `trace_id` is 40 of the 128 runes prometheus-client sums over an
    exemplar, so this is always well under the limit that would raise inside the request path.
    """
    span_context = trace.get_current_span().get_span_context()
    if not span_context.is_valid:
        return None
    return format_trace_id(span_context.trace_id)
