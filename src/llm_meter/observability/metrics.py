"""Prometheus metrics, defined against an injected registry so they are testable.

Naming follows a few rules that are easy to get wrong and expensive to change once scraped:

  - No tenant_id label. Per-tenant money lives in the Postgres rollups; a tenant label on a
    metric is an unbounded-cardinality bomb. The `model` label is bounded (the catalog), so
    it is allowed.
  - Two counters instead of a ratio. reservation efficiency is estimated-vs-reported, and a
    gauge holding a ratio loses the counts and cannot be re-aggregated. So cost_estimated and
    cost_reported are separate counters and the ratio is computed at query time.
  - The unit is in the name (`_pico_usd_total`, `_seconds`), so a dashboard never has to guess.

The full runbook-driven metric set is the observability release; this is the v0.1.0 core.
"""

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

__all__ = ["Metrics"]

# Provider latency in seconds. Buckets span a fast local call to a provider crawling at a
# second per token: the tail is where the interesting incidents live.
_LATENCY_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0)


class Metrics:
    def __init__(self, registry: CollectorRegistry) -> None:
        self.requests = Counter(
            "llm_meter_requests_total",
            "Gateway requests by outcome.",
            ["outcome"],
            registry=registry,
        )
        self.cost_estimated_pico_usd = Counter(
            "llm_meter_cost_estimated_pico_usd_total",
            "Sum of pre-flight cost estimates, pico_usd. Pair with the reported counter.",
            ["model"],
            registry=registry,
        )
        self.cost_reported_pico_usd = Counter(
            "llm_meter_cost_reported_pico_usd_total",
            "Sum of costs actually charged, pico_usd. reported/estimated is efficiency.",
            ["model"],
            registry=registry,
        )
        self.provider_latency_seconds = Histogram(
            "llm_meter_provider_request_duration_seconds",
            "Wall-clock time of the upstream provider call.",
            ["model"],
            buckets=_LATENCY_BUCKETS,
            registry=registry,
        )
        self.degraded_mode = Gauge(
            "llm_meter_gateway_degraded_mode",
            "1 while a soft dependency (Redis) is unavailable and the gateway is degraded.",
            registry=registry,
        )

    def record_outcome(self, outcome: str) -> None:
        self.requests.labels(outcome=outcome).inc()

    def record_cost(self, *, model: str, estimated_pico_usd: int, reported_pico_usd: int) -> None:
        self.cost_estimated_pico_usd.labels(model=model).inc(estimated_pico_usd)
        self.cost_reported_pico_usd.labels(model=model).inc(reported_pico_usd)

    def observe_provider_latency(self, *, model: str, seconds: float) -> None:
        self.provider_latency_seconds.labels(model=model).observe(seconds)

    def set_degraded(self, *, degraded: bool) -> None:
        self.degraded_mode.set(1 if degraded else 0)
