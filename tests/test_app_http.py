"""The HTTP surface, offline through an ASGI transport.

A real GatewayPipeline and a real Authenticator run behind the routes; only the ports at the
edges (Redis, Postgres, the provider) are fakes. So these tests exercise the actual routing,
error mapping, auth, and scope logic end to end, without a container.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import pytest
from argon2 import PasswordHasher
from prometheus_client import CollectorRegistry

from llm_meter.app import ReadinessResult, create_app
from llm_meter.auth import Authenticator, generate_api_key
from llm_meter.auth.resolver import ApiKeyRecord
from llm_meter.gateway import GatewayPipeline, UpstreamResult
from llm_meter.pricing import DEFAULT_CATALOG
from llm_meter.redisops import RateDecision, ReserveResult, SettleResult
from llm_meter.tokens import TokenEstimator
from llm_meter.tokens.estimator import Encoder

FAST_HASHER = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


class _WordEncoder:
    def encode(self, text: str) -> list[int]:
        return [0] * len(text.split())


class _Tokenizer:
    def for_model(self, model: str) -> tuple[Encoder | None, bool]:
        return _WordEncoder(), False


class _Rate:
    def __init__(self, allowed: bool = True) -> None:
        self.allowed = allowed

    async def check(self, **_: object) -> RateDecision:
        return RateDecision(allowed=self.allowed, retry_after_ms=0 if self.allowed else 2000)


class _Budget:
    def __init__(self, allowed: bool = True) -> None:
        self.allowed = allowed

    async def reserve(self, *, limit_pico_usd: int, **_: object) -> ReserveResult:
        return ReserveResult(
            allowed=self.allowed, remaining_pico_usd=limit_pico_usd if self.allowed else 0
        )

    async def settle(self, **_: object) -> SettleResult:
        return SettleResult(released_estimate_pico_usd=1, new_used_pico_usd=1)

    async def release(self, **_: object) -> SettleResult:
        return SettleResult(released_estimate_pico_usd=1, new_used_pico_usd=0)


class _Ledger:
    async def write_hold(self, **_: object) -> None:
        return None

    async def finalize(self, **_: object) -> None:
        return None


class _Upstream:
    def __init__(self, result: UpstreamResult) -> None:
        self.result = result

    async def complete(self, **_: object) -> UpstreamResult:
        return self.result


def _ok_upstream() -> UpstreamResult:
    return UpstreamResult(
        status_code=200,
        body={"id": "cmpl-1", "choices": [{"message": {"content": "hi"}}]},
        prompt_tokens=10,
        completion_tokens=5,
        cached_tokens=0,
    )


class _FakeStream:
    """An already-open provider stream that just replays a list of chunks."""

    def __init__(self, chunks: list[bytes], status_code: int = 200) -> None:
        self._chunks = chunks
        self.status_code = status_code

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300

    async def aiter_bytes(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk

    async def read_error_body(self) -> dict[str, object]:
        return {"error": {"message": "fake upstream refused"}}


class _StreamingUpstream:
    def __init__(self, chunks: list[bytes], status_code: int = 200) -> None:
        self._chunks = chunks
        self._status = status_code

    @asynccontextmanager
    async def stream(self, **_: object) -> AsyncIterator[_FakeStream]:
        yield _FakeStream(self._chunks, self._status)


def _pipeline(
    *,
    rate: _Rate | None = None,
    budget: _Budget | None = None,
    upstream: _Upstream | None = None,
    metrics: object = None,
    streaming: object = None,
) -> GatewayPipeline:
    return GatewayPipeline(
        catalog=DEFAULT_CATALOG,
        estimator=TokenEstimator(_Tokenizer()),
        rate_limiter=rate or _Rate(),
        budget=budget or _Budget(),
        ledger=_Ledger(),
        upstream=upstream or _Upstream(_ok_upstream()),
        metrics=metrics,  # type: ignore[arg-type]
        streaming_upstream=streaming,  # type: ignore[arg-type]
    )


def _authenticator() -> tuple[Authenticator, str]:
    key = generate_api_key(FAST_HASHER)
    record = ApiKeyRecord(
        api_key_id="key-1",
        key_hash=key.hash,
        revoked=False,
        scopes=frozenset({"llm:invoke"}),
        tenant_id="00000000-0000-0000-0000-000000000001",
        budget_limit_pico_usd=9_000_000_000_000,
        default_max_tokens=1024,
        rate_limit_rps=100,
        rate_limit_tokens_per_minute=1_000_000,
    )

    class _Lookup:
        async def by_prefix(self, prefix: str) -> ApiKeyRecord | None:
            return record if prefix == key.prefix else None

    return Authenticator(hasher=FAST_HASHER, lookup=_Lookup()), key.plaintext


async def _ready() -> ReadinessResult:
    return ReadinessResult(ready=True, degraded=False)


def _make_app(
    *,
    pipeline: GatewayPipeline | None = None,
    readiness: object = _ready,
) -> tuple[object, str]:
    auth, token = _authenticator()
    app = create_app(
        pipeline=pipeline or _pipeline(),
        authenticator=auth,
        readiness=readiness,  # type: ignore[arg-type]
        registry=CollectorRegistry(),
    )
    return app, token


@pytest.fixture
async def client_and_token() -> AsyncIterator[tuple[httpx.AsyncClient, str]]:
    app, token = _make_app()
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as c:
        yield c, token


def _body(**over: object) -> dict[str, object]:
    base: dict[str, object] = {
        "model": "gpt-5.4",
        "messages": [{"role": "user", "content": "one two three"}],
    }
    base.update(over)
    return base


async def test_healthz_is_always_ok(client_and_token: tuple[httpx.AsyncClient, str]) -> None:
    client, _ = client_and_token
    resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


async def test_metrics_exposes_the_registry(
    client_and_token: tuple[httpx.AsyncClient, str],
) -> None:
    client, _ = client_and_token
    resp = await client.get("/metrics")
    assert resp.status_code == 200
    assert "text/plain" in resp.headers["content-type"]


async def test_missing_auth_is_401(client_and_token: tuple[httpx.AsyncClient, str]) -> None:
    client, _ = client_and_token
    resp = await client.post("/v1/chat/completions", json=_body())
    assert resp.status_code == 401
    assert resp.json()["error"]["code"] == "unauthorized"


async def test_happy_path_returns_the_provider_body(
    client_and_token: tuple[httpx.AsyncClient, str],
) -> None:
    client, token = client_and_token
    resp = await client.post(
        "/v1/chat/completions", json=_body(), headers={"Authorization": f"Bearer {token}"}
    )
    assert resp.status_code == 200
    assert resp.json()["choices"][0]["message"]["content"] == "hi"


async def test_stream_true_returns_an_sse_response() -> None:
    """The streaming route end to end through HTTP, with a fake provider stream.

    Cancellation is not what this checks (that needs a real server: see
    tests/test_stream_cancel.py). This pins the route: SSE headers, bytes relayed verbatim.
    """
    chunks = [
        b'data: {"choices":[{"delta":{"content":"one "}}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":1}}\n\n',
        b"data: [DONE]\n\n",
    ]
    auth, token = _authenticator()
    app = create_app(
        pipeline=_pipeline(streaming=_StreamingUpstream(chunks)),
        authenticator=auth,
        readiness=_ready,
        registry=CollectorRegistry(),
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        resp = await client.post(
            "/v1/chat/completions",
            json=_body(stream=True),
            headers={"Authorization": f"Bearer {token}"},
        )

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    assert resp.headers["cache-control"] == "no-store"
    assert resp.content == b"".join(chunks)  # verbatim, not re-encoded


async def test_unknown_model_is_400() -> None:
    app, token = _make_app()
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        resp = await client.post(
            "/v1/chat/completions",
            json=_body(model="gpt-does-not-exist"),
            headers={"Authorization": f"Bearer {token}"},
        )
    assert resp.status_code == 400
    assert resp.json()["error"]["code"] == "model_unknown"


async def test_budget_exhausted_is_402() -> None:
    app, token = _make_app(pipeline=_pipeline(budget=_Budget(allowed=False)))
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        resp = await client.post(
            "/v1/chat/completions",
            json=_body(),
            headers={"Authorization": f"Bearer {token}"},
        )
    assert resp.status_code == 402
    assert resp.json()["error"]["code"] == "budget_exceeded"


async def test_rate_limited_is_429_with_retry_after() -> None:
    app, token = _make_app(pipeline=_pipeline(rate=_Rate(allowed=False)))
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        resp = await client.post(
            "/v1/chat/completions",
            json=_body(),
            headers={"Authorization": f"Bearer {token}"},
        )
    assert resp.status_code == 429
    assert resp.headers["retry-after"] == "2"  # 2000ms rounded up to seconds


async def test_readyz_degraded_sets_header() -> None:
    async def degraded() -> ReadinessResult:
        return ReadinessResult(ready=True, degraded=True)

    app, _ = _make_app(readiness=degraded)
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        resp = await client.get("/readyz")
    assert resp.status_code == 200  # soft Redis: still ready
    assert resp.headers["x-gateway-degraded"] == "redis"


async def test_readyz_not_ready_is_503() -> None:
    async def down() -> ReadinessResult:
        return ReadinessResult(ready=False, degraded=False)

    app, _ = _make_app(readiness=down)
    transport = httpx.ASGITransport(app=app)  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        resp = await client.get("/readyz")
    assert resp.status_code == 503


async def test_outcomes_are_recorded_in_the_registry() -> None:
    """A success and a reject each land in exactly one outcome bucket, and the reject path
    goes through the exception handler's metrics call. This also guards the closure bug where
    the /metrics route once shadowed the metrics parameter."""
    from prometheus_client import Counter
    from prometheus_client.registry import CollectorRegistry as _Registry

    from llm_meter.observability import Metrics

    registry = _Registry()
    metrics = Metrics(registry)
    auth, token = _authenticator()
    app = create_app(
        pipeline=_pipeline(metrics=metrics),  # pipeline records the success outcome
        authenticator=auth,
        readiness=_ready,
        registry=registry,
        metrics=metrics,  # the handler records the reject outcome
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        ok = await client.post(
            "/v1/chat/completions", json=_body(), headers={"Authorization": f"Bearer {token}"}
        )
        rejected = await client.post("/v1/chat/completions", json=_body())  # no auth -> 401

    assert ok.status_code == 200
    assert rejected.status_code == 401
    assert isinstance(metrics.requests, Counter)
    assert registry.get_sample_value("llm_meter_requests_total", {"outcome": "allowed"}) == 1
    assert registry.get_sample_value("llm_meter_requests_total", {"outcome": "unauthorized"}) == 1
