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
    exposition = generate_latest(registry).decode()
    assert "tenant" not in exposition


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
