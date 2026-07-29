"""Metrics and logging, exercised against a fresh registry and a captured stream.

Offline: a private CollectorRegistry per test avoids the duplicate-timeseries error that a
shared default registry causes, and lets a test read exact values back.
"""

import json

import pytest
from prometheus_client import CollectorRegistry, generate_latest

from llm_meter.observability import Metrics, configure_logging, get_logger


def _value(registry: CollectorRegistry, name: str, labels: dict[str, str]) -> float | None:
    return registry.get_sample_value(name, labels)


def test_two_cost_counters_not_a_ratio() -> None:
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.record_cost(model="gpt-5.4", estimated_pico_usd=1000, reported_pico_usd=600)
    metrics.record_cost(model="gpt-5.4", estimated_pico_usd=500, reported_pico_usd=500)

    est = _value(registry, "llm_meter_cost_estimated_pico_usd_total", {"model": "gpt-5.4"})
    rep = _value(registry, "llm_meter_cost_reported_pico_usd_total", {"model": "gpt-5.4"})
    assert est == 1500
    assert rep == 1100
    # The ratio is recoverable at query time; neither counter lost its count.
    assert rep / est == 1100 / 1500


def test_outcome_counter_labels_by_outcome_not_tenant() -> None:
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.record_outcome("allowed")
    metrics.record_outcome("allowed")
    metrics.record_outcome("budget_denied")

    assert _value(registry, "llm_meter_requests_total", {"outcome": "allowed"}) == 2
    assert _value(registry, "llm_meter_requests_total", {"outcome": "budget_denied"}) == 1


def test_no_metric_carries_a_tenant_label() -> None:
    """The cardinality guarantee, as a test: `tenant` must not be a label on anything."""
    registry = CollectorRegistry()
    Metrics(registry)
    label_names = {
        label
        for family in registry.collect()
        for sample in family.samples
        for label in sample.labels
    }
    # On the labels, not on the exposition text. Grepping the whole exposition for the word
    # also matches HELP strings, so a metric whose description merely mentions tenants failed
    # a test about cardinality. The thing that costs money is a label.
    assert "tenant" not in label_names
    assert "tenant_id" not in label_names


def test_degraded_gauge_flips() -> None:
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    assert _value(registry, "llm_meter_gateway_degraded_mode", {}) == 0
    metrics.set_degraded(degraded=True)
    assert _value(registry, "llm_meter_gateway_degraded_mode", {}) == 1
    metrics.set_degraded(degraded=False)
    assert _value(registry, "llm_meter_gateway_degraded_mode", {}) == 0


def test_provider_latency_is_a_histogram_with_a_unit_in_the_name() -> None:
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.observe_provider_latency(model="gpt-5.4", seconds=0.3)
    count = _value(
        registry, "llm_meter_provider_request_duration_seconds_count", {"model": "gpt-5.4"}
    )
    assert count == 1
    exposition = generate_latest(registry).decode()
    assert "llm_meter_provider_request_duration_seconds" in exposition


def test_logging_emits_one_json_object_per_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(level="INFO", json_output=True)
    get_logger("test").info("budget_reserved", tenant="t-1", estimate_pico_usd=1000)

    line = capsys.readouterr().out.strip().splitlines()[-1]
    payload = json.loads(line)
    assert payload["event"] == "budget_reserved"
    assert payload["tenant"] == "t-1"
    assert payload["estimate_pico_usd"] == 1000
    assert payload["level"] == "info"
    assert "timestamp" in payload


def test_logging_respects_level(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(level="WARNING", json_output=True)
    log = get_logger("test")
    log.info("suppressed_info_line")
    log.warning("kept_warning_line")

    out = capsys.readouterr().out
    assert "kept_warning_line" in out
    assert "suppressed_info_line" not in out
    # No manual restore: it never worked. Setting the level back left the cached logger, and
    # its pinned stdout, in place for the next test. The autouse fixture in conftest does it.


def test_circuit_state_is_a_stateset_not_a_number() -> None:
    """A number (0/1/2) needs a legend to read and invites averaging, and the mean of "closed"
    and "open" is nothing. A stateset exposes one series per state with a 0/1 flag."""
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.set_circuit_state(model="gpt-5.4", state="open")

    assert (
        _value(
            registry,
            "llm_meter_circuit_state",
            {"model": "gpt-5.4", "llm_meter_circuit_state": "open"},
        )
        == 1.0
    )
    assert (
        _value(
            registry,
            "llm_meter_circuit_state",
            {"model": "gpt-5.4", "llm_meter_circuit_state": "closed"},
        )
        == 0.0
    )


def test_budget_drift_keeps_its_sign() -> None:
    """The sign is the diagnosis: which way the counters are wrong. An unsigned gauge would
    merge denying-a-tenant-their-money with letting-one-overspend into one number."""
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.set_budget_drift(-4200)
    assert _value(registry, "llm_meter_budget_drift_pico_usd", {}) == -4200.0


def test_outbox_outcomes_are_separate_series() -> None:
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.record_outbox_processed(replayed=False)
    metrics.record_outbox_processed(replayed=True)
    metrics.record_outbox_failed(dead=True)

    assert _value(registry, "llm_meter_outbox_rows_total", {"outcome": "processed"}) == 1.0
    assert _value(registry, "llm_meter_outbox_rows_total", {"outcome": "replayed"}) == 1.0
    assert _value(registry, "llm_meter_outbox_rows_total", {"outcome": "dead"}) == 1.0


def test_outbox_pending_is_a_plain_gauge() -> None:
    """Backlog depth, set to an absolute value, not incremented. It answers "how deep is the
    tail right now", so the last write wins rather than accumulating."""
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.set_outbox_pending(7)
    metrics.set_outbox_pending(3)
    assert _value(registry, "llm_meter_outbox_pending_rows", {}) == 3.0


def test_request_outcomes_covers_every_error_the_code_can_raise() -> None:
    """Guards the README's series number against drift.

    `REQUEST_OUTCOMES` is the declared domain of the `outcome` label, and `make series` counts
    the cardinality the README publishes from it. It is only right if it lists every outcome the
    code can actually produce. Add a GatewayError subclass with a fresh error_code and this
    fails until the list (and the published number) catch up, instead of the README quietly
    becoming wrong.
    """

    from llm_meter.gateway import errors as error_module
    from llm_meter.observability.metrics import REQUEST_OUTCOMES

    raised_codes = {
        cls.error_code
        for cls in vars(error_module).values()
        if isinstance(cls, type)
        and issubclass(cls, error_module.GatewayError)
        and cls is not error_module.GatewayError
    }
    missing = raised_codes - set(REQUEST_OUTCOMES)
    assert not missing, f"REQUEST_OUTCOMES is missing error outcomes: {sorted(missing)}"

    # The pipeline's own three, which are returned rather than raised.
    for returned in ("allowed", "provider_error", "client_disconnect"):
        assert returned in REQUEST_OUTCOMES
