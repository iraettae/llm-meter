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

from prometheus_client import CollectorRegistry, Counter, Enum, Gauge, Histogram

__all__ = ["CIRCUIT_STATES", "OUTBOX_OUTCOMES", "REQUEST_OUTCOMES", "Metrics"]

#: Every value the `outcome` label on `requests_total` can take: the three the pipeline returns
#: plus the stable `error_code` of every GatewayError the HTTP layer counts. Declared here, next
#: to the metric that carries them, because this list IS the label's cardinality: it is what
#: `make series` counts and what the README publishes. A test asserts it covers every
#: GatewayError, so adding an error without landing here fails the build rather than quietly
#: making the published number wrong.
REQUEST_OUTCOMES = (
    "allowed",
    "provider_error",
    "client_disconnect",
    "unauthorized",
    "scope_missing",
    "model_unknown",
    "max_tokens_too_large",
    "rate_limited",
    "budget_exceeded",
    "circuit_open",
)

#: What can happen to an outbox row on its way out of the queue.
OUTBOX_OUTCOMES = ("processed", "replayed", "dead", "retried")

CIRCUIT_STATES = ("closed", "open", "half_open")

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
        self.outbox_rows = Counter(
            "llm_meter_outbox_rows_total",
            "Outbox rows leaving the queue, by what happened to them.",
            ["outcome"],
            registry=registry,
        )
        # Signed on purpose. The sign is the whole diagnosis: positive means Redis believes
        # more is spent than the ledger does, so tenants are being denied money they have;
        # negative means they are being allowed money they do not. An absolute value would
        # merge two opposite incidents into one indistinguishable number.
        self.budget_drift_pico_usd = Gauge(
            "llm_meter_budget_drift_pico_usd",
            "Redis counters minus the ledger, pico_usd, worst tenant of the last tick.",
            registry=registry,
        )
        self.reconcile_repairs = Counter(
            "llm_meter_reconcile_repairs_total",
            "Corrections the reconciler had to apply. Should be flat; a slope is an incident.",
            registry=registry,
        )
        # A stateset, not 0/1/2. A number would need a legend to read, would invite averaging
        # (the mean of "closed" and "open" is nothing), and would break the moment a state was
        # inserted in the middle.
        self.circuit_state = Enum(
            "llm_meter_circuit_state",
            "Circuit breaker state per provider and model.",
            ["model"],
            states=list(CIRCUIT_STATES),
            registry=registry,
        )
        # The unprocessed tail of the outbox right now: the runbook's "is the worker keeping
        # up" gauge. Set by the reconciler, which already holds an advisory lock once a minute,
        # so exactly one replica reports it; dashboards aggregate with max() across replicas.
        # A rising value with a flat processed rate is a stuck worker, not a busy one.
        self.outbox_pending_rows = Gauge(
            "llm_meter_outbox_pending_rows",
            "Outbox rows not yet processed and not dead. Worker backlog depth.",
            registry=registry,
        )

    def record_outcome(self, outcome: str) -> None:
        self.requests.labels(outcome=outcome).inc()

    def record_cost(self, *, model: str, estimated_pico_usd: int, reported_pico_usd: int) -> None:
        self.cost_estimated_pico_usd.labels(model=model).inc(estimated_pico_usd)
        self.cost_reported_pico_usd.labels(model=model).inc(reported_pico_usd)

    def observe_provider_latency(
        self, *, model: str, seconds: float, trace_id: str | None = None
    ) -> None:
        """Record the provider call, optionally with an exemplar linking this bucket to the
        trace of the exact request behind it.

        The exemplar rides only on a histogram bucket (a gauge or an Enum cannot carry one),
        which is why the p99-to-trace jump lives on THIS metric and not on any of the gauges.
        `{"trace_id": <32 hex>}` is 40 of the 128 runes prometheus-client sums over an
        exemplar, so it never trips the limit that would raise inside the request path. A None
        trace_id (no active span) records the observation without an exemplar.
        """
        bucket = self.provider_latency_seconds.labels(model=model)
        if trace_id is None:
            bucket.observe(seconds)
        else:
            bucket.observe(seconds, exemplar={"trace_id": trace_id})

    def set_degraded(self, *, degraded: bool) -> None:
        self.degraded_mode.set(1 if degraded else 0)

    def record_outbox_processed(self, *, replayed: bool) -> None:
        """`replayed` means an earlier attempt had already done the Redis half and died before
        it could say so. A steady trickle is healthy at-least-once; a flood means the worker is
        dying between its two side effects."""
        self.outbox_rows.labels(outcome="replayed" if replayed else "processed").inc()

    def record_outbox_failed(self, *, dead: bool) -> None:
        self.outbox_rows.labels(outcome="dead" if dead else "retried").inc()

    def set_budget_drift(self, drift_pico_usd: int) -> None:
        self.budget_drift_pico_usd.set(drift_pico_usd)

    def set_outbox_pending(self, rows: int) -> None:
        self.outbox_pending_rows.set(rows)

    def record_reconcile_repair(self) -> None:
        self.reconcile_repairs.inc()

    def set_circuit_state(self, *, model: str, state: str) -> None:
        self.circuit_state.labels(model=model).state(state)
