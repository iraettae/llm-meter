"""The ledger as it lives in PostgreSQL: the concrete LedgerPort.

Two transactions per request, and the split is deliberate. `write_hold` commits on its own,
before the provider is called, so the reservation is durable evidence a reconciler can find
even if the process dies mid-call. `finalize` is a separate transaction after the call that
writes the refund, the commit (when completed), AND the outbox row together, because that
atomicity is the reason Postgres stays authoritative while the worker is dead (ADR 0001).

The ledger math, enforced half here and half by CHECK constraints in the schema:
  hold    +estimate   (write_hold)
  refund  -estimate   (finalize, always)
  commit  +actual     (finalize, only when the request completed)
Net per request is `actual` for a completed request and 0 for a failed one, and it is a plain
SUM because the signs are constrained, not a CASE expression.
"""

import uuid

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.db import LedgerEntry, Outbox
from llm_meter.outbox import OUTBOX_KIND_SETTLE
from llm_meter.tokens import EstimateSource

__all__ = ["PostgresLedger"]


class PostgresLedger:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession]) -> None:
        self._sessionmaker = sessionmaker

    async def write_hold(
        self,
        *,
        request_id: str,
        tenant_id: str,
        estimate_pico_usd: int,
        model: str,
        estimate_source: EstimateSource,
    ) -> None:
        async with self._sessionmaker() as session, session.begin():
            session.add(
                LedgerEntry(
                    tenant_id=uuid.UUID(tenant_id),
                    request_id=uuid.UUID(request_id),
                    kind="hold",
                    delta_pico_usd=estimate_pico_usd,
                    model=model,
                    estimate_source=estimate_source.value,
                )
            )

    async def finalize(
        self,
        *,
        request_id: str,
        tenant_id: str,
        hold_pico_usd: int,
        actual_pico_usd: int,
        model: str,
        completed: bool,
        outbox_payload: dict[str, object],
    ) -> None:
        tenant_uuid = uuid.UUID(tenant_id)
        request_uuid = uuid.UUID(request_id)
        async with self._sessionmaker() as session, session.begin():
            # Refund releases the hold. Always written, even on failure: the hold must not
            # linger as reserved money for a request that is over.
            session.add(
                LedgerEntry(
                    tenant_id=tenant_uuid,
                    request_id=request_uuid,
                    kind="refund",
                    delta_pico_usd=-hold_pico_usd,
                    model=model,
                )
            )
            if completed:
                session.add(
                    LedgerEntry(
                        tenant_id=tenant_uuid,
                        request_id=request_uuid,
                        kind="commit",
                        delta_pico_usd=actual_pico_usd,
                        model=model,
                    )
                )
            # Same transaction as the ledger rows: the worker learns of this settlement
            # exactly when the money moved, never before and never not-at-all.
            session.add(
                Outbox(
                    kind=OUTBOX_KIND_SETTLE,
                    request_id=request_uuid,
                    payload=outbox_payload,
                )
            )

    async def tenant_used_pico_usd(self, tenant_id: str) -> int:
        """SUM over the tenant's ledger. The source of truth for the degraded budget path
        (ADR 0003) and for reconciliation. COALESCE because SUM over no rows is NULL, and a
        fresh tenant's balance is 0, not None."""
        async with self._sessionmaker() as session:
            result = await session.execute(
                select(func.coalesce(func.sum(LedgerEntry.delta_pico_usd), 0)).where(
                    LedgerEntry.tenant_id == uuid.UUID(tenant_id)
                )
            )
            # SUM(bigint) comes back as Decimal from the driver; int() is exact here.
            return int(result.scalar_one())
