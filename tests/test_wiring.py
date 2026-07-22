"""The production assembly is wired for everything the HTTP surface can be asked to do.

This exists because of a real bug: `app.wiring` shipped without a `streaming_upstream`, so
every `stream: true` request returned a 500 in a real deployment, while the entire test suite
stayed green because each test built its own pipeline with streaming wired. The offline suite
was testing a pipeline that production did not run.

These are cheap structural checks against the actual module uvicorn serves. They do not need a
database or a Redis: importing `app.wiring` builds lazy pools that connect only on first use,
so the wiring can be inspected without touching either. What they guard is that a capability
present in the HTTP routes is also present in the object those routes call.
"""

import pytest


@pytest.fixture(scope="module")
def wiring() -> object:
    # Imported inside the test, not at module top, so a failure to construct the production
    # assembly is this test failing rather than the whole file erroring at collection.
    from llm_meter.app import wiring as module

    return module


def test_the_served_pipeline_can_stream(wiring: object) -> None:
    """The bug, as a test. A streaming route with no streaming upstream is a 500 generator."""
    pipeline = wiring._pipeline  # type: ignore[attr-defined]
    assert pipeline._streaming_upstream is not None, (
        "app.wiring served a pipeline that raises on every stream: true request"
    )


def test_the_served_pipeline_has_a_breaker(wiring: object) -> None:
    """A gateway with no breaker hammers a downed provider. The routes cannot tell; only the
    pipeline can carry one, so it has to be wired here."""
    pipeline = wiring._pipeline  # type: ignore[attr-defined]
    assert pipeline._breaker is not None


def test_the_streaming_and_non_streaming_upstreams_share_one_client(wiring: object) -> None:
    """One httpx client, one connection pool. Passing two would double the pool for no reason
    and split the breaker's view of the provider's health across two sets of connections."""
    pipeline = wiring._pipeline  # type: ignore[attr-defined]
    assert pipeline._upstream is pipeline._streaming_upstream
