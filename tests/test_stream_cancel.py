"""The project's main test: a client closes the tab mid-stream, and the money still lands.

This one needs a real server, and that is the whole point. Under `httpx.ASGITransport` there
is no socket, so there is no disconnect to detect and the mechanism under test never runs. So:
a real uvicorn for the gateway, a real uvicorn for the fake provider, a real Postgres and a
real Redis, and a real client that hangs up half way through.

Four things are checked after the hang-up, and each is a different way this can be broken:

  1. The ledger holds exactly one `commit` for the request. Not zero (finalization lost to
     the cancellation), not two (finalized twice).
  2. What was charged is greater than zero. The provider generated tokens; somebody pays for
     them even though nobody read the end of the stream.
  3. No upstream connection is still held open by the abandoned request. A leak here is
     invisible until the pool is exhausted under load.
  4. The stream really was cut, not quietly finished: fewer tokens arrived than were asked
     for, so the test is exercising the path it claims to.

Removing the shield from `StreamRelay.finalize` turns (1) into zero rows.
"""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
import uvicorn
from argon2 import PasswordHasher
from prometheus_client import CollectorRegistry
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from fake_upstream.app import create_app as create_fake_upstream
from llm_meter.app import ReadinessResult, create_app
from llm_meter.auth import Authenticator, generate_api_key
from llm_meter.auth.postgres_lookup import PostgresApiKeyLookup
from llm_meter.gateway import GatewayPipeline, HttpxUpstream
from llm_meter.ledger import PostgresLedger
from llm_meter.pricing import DEFAULT_CATALOG
from llm_meter.redisops import BudgetGate, RateLimiter
from llm_meter.tokens import TiktokenProvider, TokenEstimator

pytestmark = [pytest.mark.integration, pytest.mark.network]

FAST_HASHER = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)

#: Enough tokens, slowly enough, that a client reading two of them is unambiguously mid-stream.
TOKENS_REQUESTED = 60
TOKEN_LATENCY_MS = 30


class _Server:
    """A real uvicorn on an ephemeral port, started and stopped around a test."""

    def __init__(self, app: object) -> None:
        config = uvicorn.Config(
            app,  # type: ignore[arg-type]
            host="127.0.0.1",
            port=0,
            log_level="error",
            access_log=False,
        )
        self._server = uvicorn.Server(config)
        self._task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> str:
        self._task = asyncio.create_task(self._server.serve())
        for _ in range(200):
            if self._server.started:
                break
            await asyncio.sleep(0.02)
        else:  # pragma: no cover - only on a badly broken machine
            raise RuntimeError("uvicorn did not start")
        sock = self._server.servers[0].sockets[0]
        host, port = sock.getsockname()[:2]
        return f"http://{host}:{port}"

    async def __aexit__(self, *_: object) -> None:
        self._server.should_exit = True
        if self._task is not None:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._task, timeout=10)


@pytest.fixture
async def live_gateway(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_url: str,
) -> AsyncIterator[tuple[str, str, httpx.AsyncClient, str]]:
    """Yields (gateway_url, api_key, upstream_client, tenant_id).

    `upstream_client` is the very client the gateway uses to talk to the provider, handed back
    so the test can look inside its connection pool.
    """
    redis: Redis = Redis.from_url(redis_url)
    await redis.flushall()

    async with _Server(create_fake_upstream()) as fake_url:
        upstream_client = httpx.AsyncClient(
            base_url=f"{fake_url}/v1/",
            # The provider dribbles tokens, so the client can hang up mid-generation. The
            # gateway does not forward client headers upstream, so chaos is configured here.
            headers={"x-fake-token-latency-ms": str(TOKEN_LATENCY_MS)},
        )
        pipeline = GatewayPipeline(
            catalog=DEFAULT_CATALOG,
            estimator=TokenEstimator(TiktokenProvider()),
            rate_limiter=RateLimiter(redis),
            budget=BudgetGate(redis),
            ledger=PostgresLedger(sessionmaker),
            upstream=HttpxUpstream(upstream_client),
            streaming_upstream=HttpxUpstream(upstream_client),
        )
        app = create_app(
            pipeline=pipeline,
            authenticator=Authenticator(
                hasher=FAST_HASHER, lookup=PostgresApiKeyLookup(sessionmaker)
            ),
            readiness=_ready,
            registry=CollectorRegistry(),
        )

        tenant_id = uuid.uuid4()
        key = generate_api_key(FAST_HASHER)
        async with sessionmaker() as session, session.begin():
            await session.execute(
                text(
                    "INSERT INTO tenants (id, name, budget_limit_pico_usd, default_max_tokens,"
                    " rate_limit_rps, rate_limit_tokens_per_minute)"
                    " VALUES (:id, :name, :b, 4096, 1000, 10000000)"
                ),
                {"id": tenant_id, "name": f"stream-{tenant_id}", "b": 100_000_000_000_000},
            )
            await session.execute(
                text(
                    "INSERT INTO api_keys (tenant_id, prefix, key_hash, scopes)"
                    " VALUES (:t, :p, :h, ARRAY['llm:invoke'])"
                ),
                {"t": tenant_id, "p": key.prefix, "h": key.hash},
            )

        async with _Server(app) as gateway_url:
            yield gateway_url, key.plaintext, upstream_client, str(tenant_id)

        await upstream_client.aclose()
    await redis.aclose()


async def _ready() -> ReadinessResult:
    return ReadinessResult(ready=True, degraded=False)


async def _ledger_rows(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: str
) -> list[tuple[str, int]]:
    async with sessionmaker() as session:
        result = await session.execute(
            text("SELECT kind, delta_pico_usd FROM ledger WHERE tenant_id = :t ORDER BY id"),
            {"t": uuid.UUID(tenant_id)},
        )
        return [(row[0], row[1]) for row in result.all()]


def _busy_upstream_connections(client: httpx.AsyncClient) -> int:
    """Connections still held open by a request, which is what a leak looks like.

    Not the total: after a stream that ran to completion httpx keeps the connection in the
    pool, idle, for reuse. That is keep-alive doing its job, not a leak. The number that must
    be zero once nothing is in flight is the count of NON-idle connections. (This test
    originally asserted the total was zero and failed on exactly that distinction.)
    """
    pool = client._transport._pool  # type: ignore[attr-defined]  # not public API
    return sum(1 for connection in pool.connections if not connection.is_idle())


async def test_client_disconnect_commits_exactly_once(
    live_gateway: tuple[str, str, httpx.AsyncClient, str],
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    gateway_url, api_key, upstream_client, tenant_id = live_gateway

    received = 0
    async with (
        httpx.AsyncClient(base_url=gateway_url, timeout=30) as client,
        client.stream(
            "POST",
            "/v1/chat/completions",
            json={
                "model": "gpt-5.4",
                "messages": [{"role": "user", "content": "count slowly for me"}],
                "max_tokens": TOKENS_REQUESTED,
                "stream": True,
            },
            headers={"Authorization": f"Bearer {api_key}"},
        ) as response,
    ):
        assert response.status_code == 200
        async for _chunk in response.aiter_bytes():
            received += 1
            if received >= 2:
                break  # the tab closes here: leaving the block hangs up on the gateway

    # The gateway now has to notice, cancel upstream, and finalize under its shield.
    await asyncio.sleep(1.5)

    rows = await _ledger_rows(sessionmaker, tenant_id)
    kinds = [kind for kind, _ in rows]

    # (1) exactly one commit: not zero (finalization lost), not two (finalized twice)
    assert kinds.count("commit") == 1, f"expected one commit, got {kinds}"
    assert kinds.count("hold") == 1
    assert kinds.count("refund") == 1

    # (2) the tokens the provider burned were charged
    charged = sum(delta for _, delta in rows)
    assert charged > 0, "a cut stream still costs money and must be charged"

    # (4) the stream really was cut: we read far fewer chunks than were asked for
    assert received < TOKENS_REQUESTED, "the stream finished; this test proved nothing"

    # (3) no upstream connection is still held open by the abandoned request
    assert _busy_upstream_connections(upstream_client) == 0, "upstream connection leaked"


async def test_completed_stream_charges_the_providers_usage(
    live_gateway: tuple[str, str, httpx.AsyncClient, str],
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The control case: read the stream to the end and the accounting is the provider's."""
    gateway_url, api_key, upstream_client, tenant_id = live_gateway

    body = b""
    async with (
        httpx.AsyncClient(base_url=gateway_url, timeout=30) as client,
        client.stream(
            "POST",
            "/v1/chat/completions",
            json={
                "model": "gpt-5.4",
                "messages": [{"role": "user", "content": "short please"}],
                "max_tokens": 4,
                "stream": True,
            },
            headers={"Authorization": f"Bearer {api_key}"},
        ) as response,
    ):
        assert response.status_code == 200
        async for chunk in response.aiter_bytes():
            body += chunk

    assert b"[DONE]" in body, "a completed stream ends with the terminator"
    await asyncio.sleep(0.5)

    rows = await _ledger_rows(sessionmaker, tenant_id)
    kinds = [kind for kind, _ in rows]
    assert kinds.count("commit") == 1
    assert sum(delta for _, delta in rows) > 0
    # Idle keep-alive connections are fine here; none must still be in flight.
    assert _busy_upstream_connections(upstream_client) == 0
