"""Retention against a real Postgres: processed rows leave, unprocessed rows never do.

ADR 0001 wrote retention down as mandatory and deferred it here. The one property that makes
it safe rather than dangerous is that its predicate is `processed_at`, not age: an old
UNprocessed row is not garbage, it is a settlement that never happened, and deleting it would
destroy exactly the evidence the reconciler needs.
"""

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.worker import OutboxRetention

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
async def _empty_outbox(sessionmaker: async_sessionmaker[AsyncSession]) -> AsyncIterator[None]:
    async with sessionmaker() as session, session.begin():
        await session.execute(text("DELETE FROM outbox"))
    yield


async def _insert(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    processed_age_days: float | None,
) -> None:
    """A row, optionally processed and back-dated. `None` means still pending."""
    # processed_at as a bound parameter, computed here rather than interpolated into SQL:
    # `now() - interval` would need string-building, and a test that models a queue has no
    # business teaching anyone to concatenate SQL.
    processed_at = (
        None
        if processed_age_days is None
        else datetime.now(UTC) - timedelta(days=processed_age_days)
    )
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO outbox (kind, request_id, payload, processed_at)"
                " VALUES ('budget_settle', :r, '{}'::jsonb, :processed_at)"
            ),
            {"r": uuid.uuid4(), "processed_at": processed_at},
        )


async def _count(sessionmaker: async_sessionmaker[AsyncSession]) -> int:
    async with sessionmaker() as session:
        value = await session.scalar(text("SELECT count(*) FROM outbox"))
    return int(value or 0)


async def test_old_processed_rows_are_deleted(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    await _insert(sessionmaker, processed_age_days=30)
    await _insert(sessionmaker, processed_age_days=30)

    deleted = await OutboxRetention(sessionmaker, retention_days=14).run_once()

    assert deleted == 2
    assert await _count(sessionmaker) == 0


async def test_recent_processed_rows_are_kept(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Retention is for audit and replay, so a row younger than the window stays."""
    await _insert(sessionmaker, processed_age_days=1)

    deleted = await OutboxRetention(sessionmaker, retention_days=14).run_once()

    assert deleted == 0
    assert await _count(sessionmaker) == 1


async def test_an_unprocessed_row_is_never_deleted_however_old(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The dangerous case. An ancient pending row is a settlement that never happened; deleting
    it by age would lose the money silently. The predicate is processed_at, not created_at."""
    await _insert(sessionmaker, processed_age_days=None)

    deleted = await OutboxRetention(sessionmaker, retention_days=1).run_once()

    assert deleted == 0
    assert await _count(sessionmaker) == 1


async def test_a_run_is_bounded_and_the_next_one_continues(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A first run against a large backlog must not hold the database for an hour: it deletes
    up to its ceiling and leaves the rest for the next run, rather than one giant statement."""
    for _ in range(5):
        await _insert(sessionmaker, processed_age_days=30)

    retention = OutboxRetention(sessionmaker, retention_days=14, chunk_size=2, max_chunks_per_run=1)
    first = await retention.run_once()

    assert first == 2, "one run stops at chunk_size * max_chunks_per_run"
    assert await _count(sessionmaker) == 3

    # The next run continues where this one stopped.
    while await retention.run_once():
        pass
    assert await _count(sessionmaker) == 0
