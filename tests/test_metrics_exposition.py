"""The `/metrics` endpoint negotiates OpenMetrics, and that is what lets exemplars reach the wire.

An exemplar attached in code is a silent no-op unless the exposition format is OpenMetrics, and
the endpoint only serves OpenMetrics when the caller asks for it (as Prometheus does on scrape).
These tests pin both halves: a plain caller gets plain text with no exemplar, and an
OpenMetrics caller gets the exemplar line that carries the trace id.
"""

from collections.abc import AsyncIterator

import httpx
import pytest
from prometheus_client import CollectorRegistry

from llm_meter.app import ReadinessResult, create_app
from llm_meter.observability import Metrics

TRACE_ID = "abcdef01234567890abcdef012345678"  # 32 hex, a plausible W3C trace id


async def _ready() -> ReadinessResult:
    return ReadinessResult(ready=True, degraded=False)


@pytest.fixture
async def metrics_client() -> AsyncIterator[httpx.AsyncClient]:
    """An app whose registry already holds one latency observation with an exemplar.

    pipeline and authenticator are never exercised (only /metrics is hit), so a bare object
    stands in for each: the point is the exposition, not the request path.
    """
    registry = CollectorRegistry()
    metrics = Metrics(registry)
    metrics.observe_provider_latency(model="gpt-5.4", seconds=0.42, trace_id=TRACE_ID)

    app = create_app(
        pipeline=object(),  # type: ignore[arg-type]
        authenticator=object(),  # type: ignore[arg-type]
        readiness=_ready,
        registry=registry,
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        yield client


async def test_openmetrics_caller_gets_the_exemplar(metrics_client: httpx.AsyncClient) -> None:
    resp = await metrics_client.get("/metrics", headers={"Accept": "application/openmetrics-text"})
    assert resp.status_code == 200
    assert "openmetrics-text" in resp.headers["content-type"]
    # The exemplar rides on the histogram bucket, as `# {trace_id="..."} <value> <timestamp>`.
    assert f'trace_id="{TRACE_ID}"' in resp.text
    assert "llm_meter_provider_request_duration_seconds_bucket" in resp.text


async def test_plain_caller_gets_plain_text_and_no_exemplar(
    metrics_client: httpx.AsyncClient,
) -> None:
    """A bare curl (no Accept) must still get readable, valid plain text. The plain format
    cannot express exemplars at all, so the trace id is simply absent, not an error."""
    resp = await metrics_client.get("/metrics")
    assert resp.status_code == 200
    assert "text/plain" in resp.headers["content-type"]
    assert "openmetrics" not in resp.headers["content-type"]
    assert TRACE_ID not in resp.text
    assert "llm_meter_provider_request_duration_seconds_bucket" in resp.text
