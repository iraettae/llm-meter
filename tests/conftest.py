"""Shared integration harness: a real PostgreSQL, migrated, with an async sessionmaker.

Everything here is lazy: the container starts only when a test actually requests one of these
fixtures, so the offline suite (which deselects `integration`) never touches Docker and
collection stays fast. The container image is pinned to the same version the compose file
uses, so "passes in CI" and "runs locally" mean the same Postgres.

The ledger is append-only, so tests cannot clean it between runs (UPDATE, DELETE and TRUNCATE
all raise). Isolation is by identity instead: each test that needs a tenant makes one with a
fresh UUID via the `make_tenant` factory, and a per-tenant SUM never sees another test's rows.
"""

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator

import pytest
import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

_PG_IMAGE = "postgres:18.4-alpine"
_REDIS_IMAGE = "redis:8.8.0-alpine"


@pytest.fixture(autouse=True)
def _structlog_config_does_not_leak() -> Iterator[None]:
    """Throw away any structlog configuration a test leaves behind.

    `configure_logging` sets `cache_logger_on_first_use`, and the cached logger pins the
    `sys.stdout` object that existed when it was built. Under pytest that object is the
    capture buffer of whichever test happened to build it, and pytest closes it at the end of
    that test. Every later log line then goes to a closed file and raises. The symptom is a
    test that passes alone and fails in the suite, blaming a module that never touched
    logging: `test_a_hanging_finalizer_cannot_hang_the_worker_forever` died this way, inside
    the `_log.error` that reports the timeout it was asserting on.

    Resetting after each test keeps the leak inside the test that caused it.
    """
    yield
    structlog.reset_defaults()


@pytest.fixture(scope="session")
def _postgres_url() -> Iterator[str]:
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer(_PG_IMAGE, driver="asyncpg") as container:
        yield container.get_connection_url()


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    """A real Redis for the integration tests. Shared session-wide; each test flushes it, so
    isolation is by an empty keyspace rather than a fresh container per test."""
    from testcontainers.redis import RedisContainer

    with RedisContainer(_REDIS_IMAGE) as container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture(scope="session")
def migrated_postgres_url(_postgres_url: str) -> str:
    """Run the Alembic migration once against the container, return the URL."""
    import os

    from alembic import command
    from alembic.config import Config

    # env.py reads the URL from Settings (LLM_METER_DATABASE_URL), the same as the service.
    os.environ["LLM_METER_DATABASE_URL"] = _postgres_url
    from llm_meter.config import get_settings

    get_settings.cache_clear()
    cfg = Config(toml_file="pyproject.toml")
    command.upgrade(cfg, "head")
    return _postgres_url


@pytest.fixture
async def sessionmaker(
    migrated_postgres_url: str,
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(migrated_postgres_url)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


@pytest.fixture
def make_tenant(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> Callable[..., Awaitable[str]]:
    """Insert a tenant with a fresh id and return that id as a string.

    A factory, not a single fixture, so a test can make several isolated tenants.
    """

    async def _make(
        *,
        budget_limit_pico_usd: int = 1_000_000_000_000,
        default_max_tokens: int = 1024,
        rate_limit_rps: int = 100,
        rate_limit_tokens_per_minute: int = 1_000_000,
    ) -> str:
        tenant_id = uuid.uuid4()
        async with sessionmaker() as session, session.begin():
            await session.execute(
                text(
                    "INSERT INTO tenants (id, name, budget_limit_pico_usd, default_max_tokens,"
                    " rate_limit_rps, rate_limit_tokens_per_minute)"
                    " VALUES (:id, :name, :budget, :dmt, :rps, :tpm)"
                ),
                {
                    "id": tenant_id,
                    "name": f"tenant-{tenant_id}",
                    "budget": budget_limit_pico_usd,
                    "dmt": default_max_tokens,
                    "rps": rate_limit_rps,
                    "tpm": rate_limit_tokens_per_minute,
                },
            )
        return str(tenant_id)

    return _make
