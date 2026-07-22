"""Deleting processed outbox rows, because otherwise the table grows forever.

ADR 0001 wrote this down as a consequence rather than pretending `processed_at` solved it:
marking a row processed leaves it in the table, and the honest reasons to keep it (replay,
audit, telling "never happened" apart from "already handled") all have a shelf life.

Two properties this deliberately has:

**It deletes in bounded chunks.** One `DELETE` over a month of rows takes a long lock and
writes one enormous WAL record. A loop of small deletes leaves gaps for the request path
between statements, and the outbox is on that path.

**It never deletes an unprocessed row.** The predicate is `processed_at IS NOT NULL`, not an
age test on `created_at`. A row that is old AND unprocessed is not garbage; it is a settlement
that never happened, and deleting it would destroy the evidence the reconciler needs.
"""

import asyncio
import time
from typing import Any, cast

from sqlalchemy import CursorResult, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.observability import get_logger

__all__ = ["DEFAULT_RETENTION_DAYS", "OutboxRetention"]

_log = get_logger("llm_meter.retention")

#: Long enough that a settlement can still be traced back through a working week plus a
#: weekend, short enough that the table stays a queue rather than an archive. The rollups keep
#: the money history; this table only keeps the instructions.
DEFAULT_RETENTION_DAYS = 14

_DELETE_CHUNK_SQL = text(
    """
    DELETE FROM outbox
    WHERE id IN (
        SELECT id FROM outbox
        WHERE processed_at IS NOT NULL
          AND processed_at < now() - make_interval(days => :days)
        ORDER BY id
        LIMIT :chunk
    )
    """
)


class OutboxRetention:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        retention_days: int = DEFAULT_RETENTION_DAYS,
        chunk_size: int = 1000,
        max_chunks_per_run: int = 100,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._retention_days = retention_days
        self._chunk_size = chunk_size
        #: A ceiling on one run, so a first run against a year of backlog cannot hold the
        #: database's attention for an hour. What it does not finish, the next run continues.
        self._max_chunks = max_chunks_per_run

    async def run_once(self) -> int:
        """Delete up to `chunk_size * max_chunks_per_run` rows. Returns how many went."""
        deleted = 0
        for _ in range(self._max_chunks):
            async with self._sessionmaker() as session, session.begin():
                result = await session.execute(
                    _DELETE_CHUNK_SQL, {"days": self._retention_days, "chunk": self._chunk_size}
                )
                # CursorResult, not Result: only the former reports rowcount, and the typed
                # execute() signature returns the wider one.
                count = cast("CursorResult[Any]", result).rowcount
            deleted += count
            if count < self._chunk_size:
                break
            # Yield between chunks: this is housekeeping and must never be the reason a
            # settlement waited.
            await asyncio.sleep(0)
        if deleted:
            _log.info(
                "outbox_retention_deleted", rows=deleted, older_than_days=self._retention_days
            )
        return deleted

    async def run(self, *, interval_seconds: float = 3600.0) -> None:
        """Hourly, on absolute deadlines for the same reason the reconciler uses them."""
        deadline = time.monotonic()
        while True:
            deadline += interval_seconds
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                _log.exception("outbox_retention_failed")
            await asyncio.sleep(max(0.0, deadline - time.monotonic()))
