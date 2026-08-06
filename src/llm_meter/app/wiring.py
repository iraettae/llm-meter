"""Production assembly: build the real pools and adapters, hand them to create_app.

The pools (SQLAlchemy async engine, the Redis client, the httpx client) are constructed at
import time, which is safe because none of them connects until first use: the engine and the
Redis client are lazy, and httpx connects on the first request. The lifespan is therefore
only responsible for an orderly shutdown, disposing each pool when the process stops.

`app` at the bottom is what uvicorn serves (see the Dockerfile and compose).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from argon2 import PasswordHasher
from fastapi import FastAPI
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from llm_meter.app.http import ReadinessResult, create_app
from llm_meter.auth import Authenticator
from llm_meter.auth.postgres_lookup import PostgresApiKeyLookup
from llm_meter.breaker import BreakerConfig, CircuitBreaker
from llm_meter.budget import DegradingBudgetGate
from llm_meter.config import get_settings
from llm_meter.gateway import GatewayPipeline, HttpxUpstream, build_upstream_client
from llm_meter.ledger import PostgresLedger
from llm_meter.observability import Metrics, configure_logging, configure_tracing, get_logger
from llm_meter.observability.instrument import instrument_api
from llm_meter.pricing import DEFAULT_CATALOG
from llm_meter.redisops import BudgetGate, RateLimiter
from llm_meter.tokens import TiktokenProvider, TokenEstimator

__all__ = ["app"]

_settings = get_settings()
configure_logging(level=_settings.log_level, json_output=_settings.log_json)
_log = get_logger("llm_meter")

# pool_pre_ping so a connection killed by a Postgres restart is detected and replaced rather
# than handed to a request as a dead socket.
_engine = create_async_engine(_settings.database_url, pool_pre_ping=True)
_sessionmaker = async_sessionmaker(_engine, expire_on_commit=False)
_redis: Redis = Redis.from_url(_settings.redis_url)
_http = build_upstream_client(_settings)

_metrics = Metrics(REGISTRY)

_budget = DegradingBudgetGate(
    redis_gate=BudgetGate(_redis),
    sessionmaker=_sessionmaker,
    metrics=_metrics,
    max_concurrency=_settings.degraded_budget_max_concurrency,
)

_upstream = HttpxUpstream(_http)

_pipeline = GatewayPipeline(
    catalog=DEFAULT_CATALOG,
    estimator=TokenEstimator(TiktokenProvider()),
    rate_limiter=RateLimiter(_redis),
    budget=_budget,
    ledger=PostgresLedger(_sessionmaker),
    upstream=_upstream,
    # The same adapter for both, because it is the same client and the same connection pool.
    # Passing it twice rather than defaulting the streaming one is deliberate: the pipeline
    # refuses to stream without it, and a v0.2.0 build shipped with this argument missing.
    # Every stream returned a 500 in production while the whole test suite stayed green,
    # because the tests assembled their own pipeline. `tests/test_wiring.py` now inspects the
    # pipeline THIS module builds, so the omission cannot come back.
    streaming_upstream=_upstream,
    breaker=CircuitBreaker(
        _redis,
        config=BreakerConfig(
            failure_threshold=_settings.breaker_failure_threshold,
            window_seconds=_settings.breaker_window_seconds,
            cooldown_seconds=_settings.breaker_cooldown_seconds,
            probe_ttl_seconds=_settings.breaker_probe_ttl_seconds,
        ),
        metrics=_metrics,
    )
    if _settings.breaker_enabled
    else None,
    breaker_cooldown_hint_seconds=_settings.breaker_cooldown_seconds,
    metrics=_metrics,
)
_authenticator = Authenticator(hasher=PasswordHasher(), lookup=PostgresApiKeyLookup(_sessionmaker))


async def _readiness() -> ReadinessResult:
    """Postgres hard, Redis soft (ADR 0002).

    A SELECT 1, not just acquiring a pooled connection: a live pool over a dead server is a
    real and confusing state, and only a query catches it. Redis failing leaves the service
    ready and flips the degraded gauge, so a Redis blip never drains the load balancer.
    """
    pg_ok = await _ping_postgres()
    redis_ok = await _ping_redis()
    _metrics.set_degraded(degraded=not redis_ok)
    return ReadinessResult(ready=pg_ok, degraded=(pg_ok and not redis_ok))


async def _ping_postgres() -> bool:
    try:
        async with _sessionmaker() as session:
            await session.execute(text("SELECT 1"))
    except Exception as exc:  # readiness must classify any failure as not-ready
        _log.warning("postgres_unreachable", error=str(exc))
        return False
    else:
        return True


async def _ping_redis() -> bool:
    try:
        await _redis.ping()
    except Exception as exc:  # a soft dependency; any failure means degraded, not down
        _log.warning("redis_unreachable", error=str(exc))
        return False
    else:
        return True


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    _log.info("gateway_starting", upstream=_settings.upstream_base_url)
    yield
    await _http.aclose()
    await _redis.aclose()
    await _engine.dispose()
    _log.info("gateway_stopped")


app = create_app(
    pipeline=_pipeline,
    authenticator=_authenticator,
    readiness=_readiness,
    registry=REGISTRY,
    metrics=_metrics,
    lifespan=_lifespan,
)

# Tracing last, after the app and pools exist. configure_tracing installs the provider (and the
# OTLP exporter if OTEL_EXPORTER_OTLP_ENDPOINT is set); instrument_api adds the auto-spans. This
# is the one module where instrumentation runs, and it runs because uvicorn imports this module
# to serve `app`, not as an accident of importing something else.
configure_tracing("llm-meter-api")
instrument_api(app, _engine)
