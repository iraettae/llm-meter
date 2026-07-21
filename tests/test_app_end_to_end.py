"""The whole gateway on real infrastructure: Postgres, Redis, and fake-upstream in-process.

This is the test the offline suite cannot be: a request that touches every real component at
once. It assembles the app with the production adapters (PostgresLedger, BudgetGate,
PostgresApiKeyLookup) pointed at the testcontainers, mounts fake-upstream as the provider via
an ASGI transport, creates a real tenant and API key in the database, and drives an HTTP
request end to end. Then it reads the ledger back and checks the money actually moved.
"""

import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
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
from llm_meter.gateway.upstream import HttpxUpstream as _Upstream
from llm_meter.ledger import PostgresLedger
from llm_meter.pricing import DEFAULT_CATALOG
from llm_meter.redisops import BudgetGate, RateLimiter
from llm_meter.tokens import TiktokenProvider, TokenEstimator

pytestmark = [pytest.mark.integration, pytest.mark.network]

FAST_HASHER = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


async def _redis_url_to_client(url: str) -> Redis:
    client: Redis = Redis.from_url(url)
    await client.flushall()
    return client


@pytest.fixture
async def gateway(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_url: str,
) -> AsyncIterator[tuple[httpx.AsyncClient, str]]:
    redis = await _redis_url_to_client(redis_url)

    # fake-upstream mounted in-process; the gateway's httpx client speaks to it via ASGI.
    fake_client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_fake_upstream()), base_url="http://fake/v1/"
    )
    upstream: HttpxUpstream = _Upstream(fake_client)

    pipeline = GatewayPipeline(
        catalog=DEFAULT_CATALOG,
        estimator=TokenEstimator(TiktokenProvider()),
        rate_limiter=RateLimiter(redis),
        budget=BudgetGate(redis),
        ledger=PostgresLedger(sessionmaker),
        upstream=upstream,
    )
    authenticator = Authenticator(hasher=FAST_HASHER, lookup=PostgresApiKeyLookup(sessionmaker))
    app = create_app(
        pipeline=pipeline,
        authenticator=authenticator,
        readiness=_never_called,
        registry=CollectorRegistry(),
    )

    # A real tenant and a real API key, in the database.
    tenant_id = uuid.uuid4()
    key = generate_api_key(FAST_HASHER)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO tenants (id, name, budget_limit_pico_usd, default_max_tokens,"
                " rate_limit_rps, rate_limit_tokens_per_minute)"
                " VALUES (:id, :name, :b, :dmt, :rps, :tpm)"
            ),
            {
                "id": tenant_id,
                "name": f"e2e-{tenant_id}",
                "b": 1_000_000_000_000,
                "dmt": 1024,
                "rps": 100,
                "tpm": 1_000_000,
            },
        )
        await session.execute(
            text(
                "INSERT INTO api_keys (tenant_id, prefix, key_hash, scopes)"
                " VALUES (:t, :p, :h, ARRAY['llm:invoke'])"
            ),
            {"t": tenant_id, "p": key.prefix, "h": key.hash},
        )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        yield client, key.plaintext
    await fake_client.aclose()
    await redis.aclose()


async def _never_called() -> ReadinessResult:  # readiness is not exercised here
    raise AssertionError("readiness should not be called by these tests")


async def test_full_request_moves_money_through_the_real_ledger(
    gateway: tuple[httpx.AsyncClient, str],
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    client, token = gateway
    resp = await client.post(
        "/v1/chat/completions",
        json={
            "model": "gpt-5.4",
            "messages": [{"role": "user", "content": "one two three four five"}],
            "max_tokens": 20,
        },
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    assert resp.json()["choices"][0]["message"]["role"] == "assistant"

    # The ledger recorded the lifecycle: a hold, a refund, and a commit for this one request.
    async with sessionmaker() as session:
        kinds = (await session.execute(text("SELECT kind FROM ledger ORDER BY id"))).scalars().all()
    assert "hold" in kinds
    assert "refund" in kinds
    assert "commit" in kinds


async def test_exhausted_budget_is_402_and_writes_no_hold(
    sessionmaker: async_sessionmaker[AsyncSession],
    redis_url: str,
) -> None:
    """402 before the provider, proved on real infra: a tenant with a tiny budget is denied,
    and no hold row is written because the reservation failed before the ledger was touched."""
    redis = await _redis_url_to_client(redis_url)
    fake_client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_fake_upstream()), base_url="http://fake/v1/"
    )
    pipeline = GatewayPipeline(
        catalog=DEFAULT_CATALOG,
        estimator=TokenEstimator(TiktokenProvider()),
        rate_limiter=RateLimiter(redis),
        budget=BudgetGate(redis),
        ledger=PostgresLedger(sessionmaker),
        upstream=_Upstream(fake_client),
    )
    authenticator = Authenticator(hasher=FAST_HASHER, lookup=PostgresApiKeyLookup(sessionmaker))
    app = create_app(
        pipeline=pipeline,
        authenticator=authenticator,
        readiness=_never_called,
        registry=CollectorRegistry(),
    )

    tenant_id = uuid.uuid4()
    key = generate_api_key(FAST_HASHER)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO tenants (id, name, budget_limit_pico_usd, default_max_tokens,"
                " rate_limit_rps, rate_limit_tokens_per_minute)"
                " VALUES (:id, :name, 1, 1024, 100, 1000000)"  # 1 pico_usd: nothing fits
            ),
            {"id": tenant_id, "name": f"broke-{tenant_id}"},
        )
        await session.execute(
            text(
                "INSERT INTO api_keys (tenant_id, prefix, key_hash, scopes)"
                " VALUES (:t, :p, :h, ARRAY['llm:invoke'])"
            ),
            {"t": tenant_id, "p": key.prefix, "h": key.hash},
        )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gw") as client:
        resp = await client.post(
            "/v1/chat/completions",
            json={"model": "gpt-5.4", "messages": [{"role": "user", "content": "hi"}]},
            headers={"Authorization": f"Bearer {key.plaintext}"},
        )
    assert resp.status_code == 402

    async with sessionmaker() as session:
        holds = (
            await session.execute(
                text("SELECT count(*) FROM ledger WHERE tenant_id = :t"), {"t": tenant_id}
            )
        ).scalar_one()
    assert holds == 0

    await fake_client.aclose()
    await redis.aclose()
