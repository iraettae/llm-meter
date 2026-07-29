"""Making the Redis counters agree with the ledger again, on a timer.

Redis is a fast counter that is allowed to be wrong. This module is the "within a bound"
half of that sentence: without it, "allowed to be wrong" just means wrong.

Three ways the counters drift, and each needs a different repair:

1. **An abandoned hold.** The reservation went through, the hold was written, and then the
   process died before finalizing. The ledger shows a hold with no refund, forever, and Redis
   keeps the reserved money out of the tenant's reach. Repaired per request through the same
   idempotent compare-and-delete the worker uses, because that is the only repair that also
   removes the reservation marker.
2. **A settlement Redis never heard about.** The outbox row exists but the worker is behind or
   was down. This is NOT drift, and the tick must not "repair" it: the money is accounted for
   and the worker will get to it. The truth query therefore counts an unprocessed outbox row
   as still-reserved, exactly as Redis sees it.
3. **Counter mass with no owner.** The Lua reservation succeeded and the process died before
   writing the hold, so there is no ledger row to find and the marker has since expired by
   TTL. Nothing per-request can fix this; only the aggregate comparison sees it.

So the tick reads Redis first, then Postgres, then corrects by the DIFFERENCE. Reading Redis
first is what makes it safe to run against live traffic: a request that reserves between the
two reads is in the Redis snapshot and not in the correction, and `INCRBY` leaves it alone.

Mutual exclusion between replicas is `pg_try_advisory_xact_lock`. Not "run exactly one
scheduler": every replica ticks, and whoever gets the lock does the work. A replica that dies
holding it releases it when its transaction ends, which is a property of the lock rather than
a timeout somebody has to tune.
"""

import asyncio
import time
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.observability import Metrics, get_logger
from llm_meter.worker.ports import BudgetReconcilePort

__all__ = ["ReconcileReport", "Reconciler", "TenantDrift"]

_log = get_logger("llm_meter.reconciler")

#: An arbitrary constant. It only has to be unique among this application's advisory locks,
#: and it lives here rather than inlined at the call site so the next lock cannot silently
#: collide with it. Advisory lock space is global to the database, so a second application
#: sharing this database would need its own range; that is a deployment fact, not a code one.
RECONCILER_ADVISORY_LOCK = 0x11CE_7E40

#: A hold older than this with nothing having finalized it is treated as abandoned and its
#: money is returned. It must exceed the longest a legitimate request can take, and the
#: longest legitimate request here is a slow stream, which is bounded by the upstream read
#: timeout. Measured convergence for an abandoned hold is in the README.
DEFAULT_ABANDON_AFTER_SECONDS = 900


@dataclass(frozen=True, slots=True)
class TenantDrift:
    tenant_id: str
    redis_total_pico_usd: int
    ledger_total_pico_usd: int
    abandoned_holds_released: int

    @property
    def drift_pico_usd(self) -> int:
        """Positive means Redis thinks more money is spent than the ledger does, which is the
        direction that wrongly denies a tenant service. Negative is the direction that lets
        one overspend."""
        return self.redis_total_pico_usd - self.ledger_total_pico_usd


@dataclass(frozen=True, slots=True)
class ReconcileReport:
    ran: bool
    tenants: tuple[TenantDrift, ...] = ()
    duration_seconds: float = 0.0

    @property
    def worst_drift_pico_usd(self) -> int:
        """The largest drift by magnitude, WITH its sign kept. Reporting the absolute value
        would merge the two opposite failures (denying money a tenant has, and allowing money
        they do not) into one number that cannot tell them apart."""
        return max((t.drift_pico_usd for t in self.tenants), key=abs, default=0)


#: Requests whose hold was never finalized and which are old enough to call abandoned. The
#: outbox join is on the request_id column added in migration 0002 rather than on a JSONB
#: expression, so this stays an index scan.
_ABANDONED_SQL = text(
    """
    SELECT l.request_id
    FROM ledger l
    LEFT JOIN outbox o ON o.request_id = l.request_id
    WHERE l.tenant_id = :tenant_id
      AND l.kind = 'hold'
      AND l.created_at < now() - make_interval(secs => :abandon_after)
      AND o.id IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM ledger r
          WHERE r.request_id = l.request_id AND r.kind = 'refund'
      )
    """
)

#: What Redis SHOULD hold for this tenant.
#:
#: `used` is every commit whose outbox row the worker has already processed: a commit only
#: exists alongside a refund, both written in one transaction, so no CASE gymnastics are
#: needed. `reserved` is every hold whose settlement has not reached Redis yet, which is the
#: union of "still in flight" (no outbox row) and "waiting for the worker" (row unprocessed).
_TRUTH_SQL = text(
    """
    WITH settled AS (
        SELECT COALESCE(SUM(l.delta_pico_usd), 0) AS used
        FROM ledger l
        JOIN outbox o ON o.request_id = l.request_id AND o.processed_at IS NOT NULL
        WHERE l.tenant_id = :tenant_id AND l.kind = 'commit'
    ),
    outstanding AS (
        SELECT COALESCE(SUM(l.delta_pico_usd), 0) AS reserved
        FROM ledger l
        LEFT JOIN outbox o ON o.request_id = l.request_id
        WHERE l.tenant_id = :tenant_id
          AND l.kind = 'hold'
          AND (o.id IS NULL OR o.processed_at IS NULL)
          AND l.created_at >= now() - make_interval(secs => :abandon_after)
    )
    SELECT settled.used, outstanding.reserved FROM settled, outstanding
    """
)


class Reconciler:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        budget: BudgetReconcilePort,
        *,
        abandon_after_seconds: int = DEFAULT_ABANDON_AFTER_SECONDS,
        metrics: Metrics | None = None,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._budget = budget
        self._abandon_after = abandon_after_seconds
        self._metrics = metrics

    async def tick(self) -> ReconcileReport:
        """One pass. Returns `ran=False` if another replica holds the lock, which is a normal
        outcome and not a failure."""
        started = time.perf_counter()
        async with self._sessionmaker() as session, session.begin():
            got_lock = await session.scalar(
                text("SELECT pg_try_advisory_xact_lock(:key)"), {"key": RECONCILER_ADVISORY_LOCK}
            )
            if not got_lock:
                _log.debug("reconcile_skipped_another_replica_holds_the_lock")
                return ReconcileReport(ran=False)
            tenant_ids = [str(row[0]) for row in (await session.execute(text(_TENANTS_SQL))).all()]

            # The lock is held for the whole tick, so two replicas cannot both be correcting
            # the same counters from two different snapshots.
            drifts = [await self._reconcile_tenant(session, tenant_id) for tenant_id in tenant_ids]

            # The runbook's backlog gauge, sampled here because this tick already holds the
            # lock and a transaction: one indexed COUNT over the pending partial index, once a
            # minute, from the single replica that won the lock.
            pending = int(await session.scalar(text(_PENDING_COUNT_SQL)) or 0)

        report = ReconcileReport(
            ran=True, tenants=tuple(drifts), duration_seconds=time.perf_counter() - started
        )
        if self._metrics is not None:
            self._metrics.set_budget_drift(report.worst_drift_pico_usd)
            self._metrics.set_outbox_pending(pending)
        return report

    async def run(self, *, interval_seconds: float = 60.0) -> None:
        """Tick on absolute deadlines, not `sleep(interval)`.

        A sleep of the interval makes the period interval-plus-work-time, so the ticks slide
        further from the minute mark the longer the process runs. Scheduling against a
        monotonic deadline keeps the period the period; a tick that overruns simply loses its
        slot instead of pushing every later one back.
        """
        deadline = time.monotonic()
        while True:
            deadline += interval_seconds
            try:
                report = await self.tick()
                if report.ran and report.worst_drift_pico_usd != 0:
                    _log.info(
                        "reconcile_drift",
                        worst_drift_pico_usd=report.worst_drift_pico_usd,
                        tenants=len(report.tenants),
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                _log.exception("reconcile_tick_failed")
            await asyncio.sleep(max(0.0, deadline - time.monotonic()))

    async def _reconcile_tenant(self, session: AsyncSession, tenant_id: str) -> TenantDrift:
        # (1) Per-request repair first, so the marker goes away and the aggregate that follows
        # is comparing two settled worlds rather than one mid-repair.
        abandoned = [
            str(row[0])
            for row in (
                await session.execute(
                    _ABANDONED_SQL,
                    {"tenant_id": tenant_id, "abandon_after": self._abandon_after},
                )
            ).all()
        ]
        for request_id in abandoned:
            await self._budget.release(tenant_id=tenant_id, request_id=request_id)
            _log.warning(
                "reconcile_released_abandoned_hold", tenant_id=tenant_id, request=request_id
            )

        # (2) Redis BEFORE Postgres. Traffic arriving between the two reads is in the Redis
        # snapshot and absent from the truth, so it looks like drift; correcting by the
        # delta with INCRBY leaves it intact, and the next tick sees it on both sides.
        snapshot = await self._budget.snapshot(tenant_id=tenant_id)
        truth = (
            await session.execute(
                _TRUTH_SQL, {"tenant_id": tenant_id, "abandon_after": self._abandon_after}
            )
        ).one()
        used_truth, reserved_truth = int(truth[0]), int(truth[1])

        used_delta = used_truth - snapshot.used_pico_usd
        reserved_delta = reserved_truth - snapshot.reserved_pico_usd
        if used_delta or reserved_delta:
            await self._budget.apply_correction(
                tenant_id=tenant_id,
                used_delta_pico_usd=used_delta,
                reserved_delta_pico_usd=reserved_delta,
            )
            if self._metrics is not None:
                self._metrics.record_reconcile_repair()

        return TenantDrift(
            tenant_id=tenant_id,
            redis_total_pico_usd=snapshot.used_pico_usd + snapshot.reserved_pico_usd,
            ledger_total_pico_usd=used_truth + reserved_truth,
            abandoned_holds_released=len(abandoned),
        )


#: Every tenant, ordered, because a partial pass would report a drift number that means
#: nothing. A deployment with more tenants than fit in one tick would window this by
#: last-activity; saying so is cheaper than pretending the problem does not exist.
_TENANTS_SQL = "SELECT id FROM tenants ORDER BY id"

#: The backlog depth. Predicate matches ix_outbox_pending exactly, so this is an index-only
#: count over the unprocessed tail, not a scan of the whole (append-only until retention) table.
_PENDING_COUNT_SQL = "SELECT count(*) FROM outbox WHERE processed_at IS NULL AND NOT dead"
