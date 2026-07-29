"""Count the Prometheus time series this project's metric set produces.

The README carries this number. A number in a README that nobody can reproduce is a number
nobody should believe, so it is computed here instead of asserted there: `make series`.

The count is what a Prometheus TSDB would store, which is one series per exposed sample. Every
label combination the application can actually produce is exercised: the outcomes the code
raises or records, the models in the priced catalog, and the states of the circuit breaker. The
`_created` lines that OpenMetrics adds are excluded, because Prometheus consumes them as a
creation timestamp rather than storing them as series.

Run it after adding a metric or a model, and update the README with what it prints.
"""

from prometheus_client import CollectorRegistry

from llm_meter.observability import Metrics
from llm_meter.observability.metrics import CIRCUIT_STATES, OUTBOX_OUTCOMES, REQUEST_OUTCOMES
from llm_meter.pricing import DEFAULT_CATALOG


def series_by_metric() -> dict[str, int]:
    """Exercise every producible label combination and count the resulting samples."""
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    models = sorted(DEFAULT_CATALOG.model_names())

    for outcome in REQUEST_OUTCOMES:
        metrics.record_outcome(outcome)
    for outcome in OUTBOX_OUTCOMES:
        metrics.outbox_rows.labels(outcome=outcome).inc(0)
    for model in models:
        metrics.record_cost(model=model, estimated_pico_usd=0, reported_pico_usd=0)
        metrics.observe_provider_latency(model=model, seconds=0.0)
        # An Enum exposes one series per state regardless of which is active, so setting one
        # state is enough to materialise all of them.
        metrics.set_circuit_state(model=model, state=CIRCUIT_STATES[0])
    metrics.set_degraded(degraded=False)
    metrics.set_budget_drift(0)
    metrics.record_reconcile_repair()
    metrics.set_outbox_pending(0)

    counts: dict[str, int] = {}
    for family in registry.collect():
        counts[family.name] = sum(
            1 for sample in family.samples if not sample.name.endswith("_created")
        )
    return counts


def main() -> None:
    counts = series_by_metric()
    width = max(len(name) for name in counts)
    for name, count in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
        print(f"{name:<{width}}  {count:>4}")
    total = sum(counts.values())
    print(f"{'TOTAL':<{width}}  {total:>4}")
    print()
    print(
        f"{total} series. Growth: +{_per_model()} per model added to the catalog, "
        "+1 per new request outcome."
    )
    print("tenant_id is deliberately not a label: see the README and metrics.py.")


def _per_model() -> int:
    """How many series one more priced model would add, computed rather than remembered."""
    counts = series_by_metric()
    model_labelled = [
        "llm_meter_cost_estimated_pico_usd",
        "llm_meter_cost_reported_pico_usd",
        "llm_meter_provider_request_duration_seconds",
        "llm_meter_circuit_state",
    ]
    models = len(DEFAULT_CATALOG.model_names())
    return sum(counts[name] for name in model_labelled) // models


if __name__ == "__main__":
    main()
