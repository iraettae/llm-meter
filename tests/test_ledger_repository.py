"""The PostgreSQL ledger, on a real Postgres. Marked integration: needs a container runtime.

The proof-shaped tests:
  test_completed_request_nets_to_actual   the whole hold->refund->commit lifecycle sums right
  test_ledger_is_append_only              UPDATE and DELETE on the ledger raise; reddens if
                                          the ENABLE ALWAYS trigger is dropped from the migration
  test_finalize_writes_ledger_and_outbox_atomically   the commit and its outbox row are one unit
"""

import uuid
from collections.abc import Awaitable, Callable

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.ledger import PostgresLedger
from llm_meter.tokens import EstimateSource

pytestmark = pytest.mark.integration


@pytest.fixture
def ledger(sessionmaker: async_sessionmaker[AsyncSession]) -> PostgresLedger:
    return PostgresLedger(sessionmaker)


async def test_hold_alone_reserves_the_estimate(
    ledger: PostgresLedger, make_tenant: Callable[..., Awaitable[str]]
) -> None:
    tenant = await make_tenant()
    await ledger.write_hold(
        request_id=str(uuid.uuid4()),
        tenant_id=tenant,
        estimate_pico_usd=400_000,
        model="gpt-5.4",
        estimate_source=EstimateSource.heuristic,
    )
    assert await ledger.tenant_used_pico_usd(tenant) == 400_000


async def test_completed_request_nets_to_actual(
    ledger: PostgresLedger, make_tenant: Callable[..., Awaitable[str]]
) -> None:
    tenant = await make_tenant()
    request_id = str(uuid.uuid4())
    await ledger.write_hold(
        request_id=request_id,
        tenant_id=tenant,
        estimate_pico_usd=400_000,
        model="gpt-5.4",
        estimate_source=EstimateSource.tokenizer,
    )
    await ledger.finalize(
        request_id=request_id,
        tenant_id=tenant,
        hold_pico_usd=400_000,
        actual_pico_usd=250_000,
        model="gpt-5.4",
        completed=True,
        outbox_payload={"request_id": request_id},
    )
    # hold(+400k) + refund(-400k) + commit(+250k) = 250k.
    assert await ledger.tenant_used_pico_usd(tenant) == 250_000


async def test_failed_request_nets_to_zero(
    ledger: PostgresLedger, make_tenant: Callable[..., Awaitable[str]]
) -> None:
    tenant = await make_tenant()
    request_id = str(uuid.uuid4())
    await ledger.write_hold(
        request_id=request_id,
        tenant_id=tenant,
        estimate_pico_usd=400_000,
        model="gpt-5.4",
        estimate_source=EstimateSource.heuristic,
    )
    await ledger.finalize(
        request_id=request_id,
        tenant_id=tenant,
        hold_pico_usd=400_000,
        actual_pico_usd=0,
        model="gpt-5.4",
        completed=False,
        outbox_payload={"request_id": request_id},
    )
    # hold(+400k) + refund(-400k) = 0.
    assert await ledger.tenant_used_pico_usd(tenant) == 0


async def test_fresh_tenant_balance_is_zero_not_null(
    ledger: PostgresLedger, make_tenant: Callable[..., Awaitable[str]]
) -> None:
    tenant = await make_tenant()
    assert await ledger.tenant_used_pico_usd(tenant) == 0


async def test_finalize_writes_ledger_and_outbox_atomically(
    ledger: PostgresLedger,
    make_tenant: Callable[..., Awaitable[str]],
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant()
    request_id = str(uuid.uuid4())
    await ledger.write_hold(
        request_id=request_id,
        tenant_id=tenant,
        estimate_pico_usd=100_000,
        model="gpt-5.4",
        estimate_source=EstimateSource.heuristic,
    )
    await ledger.finalize(
        request_id=request_id,
        tenant_id=tenant,
        hold_pico_usd=100_000,
        actual_pico_usd=80_000,
        model="gpt-5.4",
        completed=True,
        outbox_payload={"request_id": request_id, "actual_pico_usd": 80_000},
    )
    async with sessionmaker() as session:
        outbox_count = await session.execute(
            text("SELECT count(*) FROM outbox WHERE payload->>'request_id' = :rid"),
            {"rid": request_id},
        )
        commit_count = await session.execute(
            text("SELECT count(*) FROM ledger WHERE request_id = :rid AND kind = 'commit'"),
            {"rid": uuid.UUID(request_id)},
        )
    assert outbox_count.scalar_one() == 1
    assert commit_count.scalar_one() == 1


async def test_double_hold_for_one_request_is_rejected(
    ledger: PostgresLedger, make_tenant: Callable[..., Awaitable[str]]
) -> None:
    """UNIQUE(request_id, kind) makes a hold effectively-once at the database level."""
    tenant = await make_tenant()
    request_id = str(uuid.uuid4())
    await ledger.write_hold(
        request_id=request_id,
        tenant_id=tenant,
        estimate_pico_usd=100_000,
        model="gpt-5.4",
        estimate_source=EstimateSource.heuristic,
    )
    with pytest.raises(IntegrityError):
        await ledger.write_hold(
            request_id=request_id,
            tenant_id=tenant,
            estimate_pico_usd=100_000,
            model="gpt-5.4",
            estimate_source=EstimateSource.heuristic,
        )


async def test_ledger_is_append_only(
    ledger: PostgresLedger,
    make_tenant: Callable[..., Awaitable[str]],
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """UPDATE and DELETE on the ledger raise. Reddens if the ENABLE ALWAYS trigger is
    dropped from the migration: the whole append-only guarantee lives in that trigger."""
    tenant = await make_tenant()
    request_id = str(uuid.uuid4())
    await ledger.write_hold(
        request_id=request_id,
        tenant_id=tenant,
        estimate_pico_usd=100_000,
        model="gpt-5.4",
        estimate_source=EstimateSource.heuristic,
    )
    async with sessionmaker() as session:
        with pytest.raises(DBAPIError, match="append-only"):
            async with session.begin():
                await session.execute(
                    text("UPDATE ledger SET delta_pico_usd = 0 WHERE tenant_id = :t"),
                    {"t": uuid.UUID(tenant)},
                )
    async with sessionmaker() as session:
        with pytest.raises(DBAPIError, match="append-only"):
            async with session.begin():
                await session.execute(
                    text("DELETE FROM ledger WHERE tenant_id = :t"), {"t": uuid.UUID(tenant)}
                )


async def test_sign_constraint_rejects_a_positive_refund(
    make_tenant: Callable[..., Awaitable[str]],
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The schema, not the code, forbids a refund with the wrong sign."""
    tenant = await make_tenant()
    with pytest.raises(IntegrityError):
        async with sessionmaker() as session, session.begin():
            await session.execute(
                text(
                    "INSERT INTO ledger (tenant_id, request_id, kind, delta_pico_usd)"
                    " VALUES (:t, :r, 'refund', 5)"  # refund must be negative
                ),
                {"t": uuid.UUID(tenant), "r": uuid.uuid4()},
            )
