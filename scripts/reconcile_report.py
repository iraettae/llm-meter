"""`make reconcile-report`: the money story of a run, from the ledger, with the drift.

Answers, in one table, the questions a load run raises about money:

  - how many requests actually settled (from the hourly rollups, which the worker maintains);
  - what was RESERVED for them (the ledger's `hold` rows) versus what the provider actually
    charged (`commit` rows), per model, with the reservation efficiency that falls out;
  - whether the Redis counters agree with the ledger right now, per tenant, which is the
    drift the reconciler exists to bound.

Reads the same Postgres and Redis the compose stack runs (defaults match compose; override
with LLM_METER_DATABASE_URL / LLM_METER_REDIS_URL). Read-only: this reports, it never fixes.
Numbers come from the fake provider in this repository, not from production, and the report
says so on every run.
"""

import asyncio
import os
from dataclasses import dataclass

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from llm_meter.redisops.scripts import budget_reserved_key, budget_used_key

DATABASE_URL = os.environ.get(
    "LLM_METER_DATABASE_URL",
    "postgresql+asyncpg://llm_meter:llm_meter@localhost:5432/llm_meter",
)
REDIS_URL = os.environ.get("LLM_METER_REDIS_URL", "redis://localhost:6379/0")

PICO_PER_USD = 10**12

_PER_MODEL = text(
    """
    SELECT
        l.model,
        count(*) FILTER (WHERE l.kind = 'commit')            AS committed_requests,
        COALESCE(sum(l.delta_pico_usd) FILTER (WHERE l.kind = 'hold'), 0)   AS estimated,
        COALESCE(sum(l.delta_pico_usd) FILTER (WHERE l.kind = 'commit'), 0) AS reported
    FROM ledger l
    GROUP BY l.model
    ORDER BY l.model
    """
)

_ROLLUP = text(
    "SELECT COALESCE(sum(requests), 0), COALESCE(sum(cost_pico_usd), 0) FROM usage_rollup_hourly"
)

_PER_TENANT_TRUTH = text(
    """
    SELECT t.id::text,
           COALESCE(sum(l.delta_pico_usd) FILTER (WHERE l.kind = 'commit'), 0) AS committed
    FROM tenants t LEFT JOIN ledger l ON l.tenant_id = t.id
    GROUP BY t.id
    ORDER BY t.id
    """
)


@dataclass(frozen=True, slots=True)
class ModelRow:
    model: str
    committed_requests: int
    estimated_pico: int
    reported_pico: int

    @property
    def efficiency(self) -> float:
        """reported / estimated: how much of what we reserved was actually charged."""
        return self.reported_pico / self.estimated_pico if self.estimated_pico else 0.0


def _usd(pico: int) -> str:
    return f"${pico / PICO_PER_USD:.6f}"


async def main() -> None:
    engine = create_async_engine(DATABASE_URL)
    sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
    redis: Redis = Redis.from_url(REDIS_URL)

    async with sessionmaker() as session:
        model_rows = [
            ModelRow(
                model=row[0],
                committed_requests=int(row[1]),
                estimated_pico=int(row[2]),
                reported_pico=int(row[3]),
            )
            for row in (await session.execute(_PER_MODEL)).all()
        ]
        rollup_requests, rollup_cost = (await session.execute(_ROLLUP)).one()
        tenant_truth = (await session.execute(_PER_TENANT_TRUTH)).all()

    print("reconcile report  (fake-upstream in this repository, not production)")
    print()
    print(f"settled requests (hourly rollups): {int(rollup_requests)}")
    print(f"settled cost (hourly rollups):     {_usd(int(rollup_cost))}")
    print()
    print("per model, from the ledger (estimated = holds, reported = commits):")
    header = (
        f"  {'model':<18} {'requests':>8} {'estimated':>14} {'reported':>14} {'efficiency':>10}"
    )
    print(header)
    total_est = total_rep = 0
    for row in model_rows:
        total_est += row.estimated_pico
        total_rep += row.reported_pico
        print(
            f"  {row.model:<18} {row.committed_requests:>8} {_usd(row.estimated_pico):>14}"
            f" {_usd(row.reported_pico):>14} {row.efficiency:>9.1%}"
        )
    overall = total_rep / total_est if total_est else 0.0
    print(f"  {'TOTAL':<18} {'':>8} {_usd(total_est):>14} {_usd(total_rep):>14} {overall:>9.1%}")
    print()
    print(
        "  reading it: efficiency far below 100% means the pessimistic reserve (prompt +"
        " full max_tokens)\n  is much larger than real usage; the refund returns the"
        " difference, but a tenant needs that\n  much headroom below their cap to be admitted."
    )
    print()

    print("Redis counters vs the ledger (the drift the reconciler bounds):")
    worst = 0
    for tenant_id, committed in tenant_truth:
        used_raw, reserved_raw = await redis.mget(
            budget_used_key(tenant_id), budget_reserved_key(tenant_id)
        )
        used = int(used_raw or 0)
        reserved = int(reserved_raw or 0)
        drift = used - int(committed)
        worst = max(worst, abs(drift))
        flag = "" if drift == 0 and reserved == 0 else "   <- nonzero"
        print(
            f"  tenant {tenant_id[:8]}...  redis_used={_usd(used)}"
            f"  ledger_committed={_usd(int(committed))}  drift={_usd(drift)}"
            f"  still_reserved={_usd(reserved)}{flag}"
        )
    print()
    print(f"worst |drift|: {_usd(worst)}")
    print(
        "  a nonzero drift or reservation right after a run is usually the worker mid-drain"
        " (lag, not loss);\n  one that survives a reconciler tick (60s) is a bug. The"
        " still_reserved column drains to zero\n  as the outbox empties."
    )

    await redis.aclose()
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
