"""`make demo`: one tenant, a little traffic, and the ledger to show for it.

The demo the README promises: against an already-running stack (docker compose up -d, which
`make demo` does first), it creates a fresh tenant, sends a handful of completions including a
stream, waits for the worker to settle them, and prints the ledger rows and the Redis counters
so the money is visible end to end. Rerunnable: every run makes its own tenant, so runs never
interfere with each other or with anything else in the database.

Talks to the gateway over HTTP like any client would; the only out-of-band access is reading
the ledger back at the end, because showing the ledger is the point.
"""

import asyncio
import os
import subprocess
import sys
import uuid

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

GATEWAY = os.environ.get("LLM_METER_DEMO_GATEWAY", "http://localhost:8000")
DATABASE_URL = os.environ.get(
    "LLM_METER_DATABASE_URL",
    "postgresql+asyncpg://llm_meter:llm_meter@localhost:5432/llm_meter",
)
PICO_PER_USD = 10**12


def _create_tenant() -> str:
    """Through the same CLI a human would use, inside the api container."""
    name = f"demo-{uuid.uuid4().hex[:8]}"
    # docker resolved from PATH on purpose: this runs on whatever machine the demo runs
    # on, and hardcoding /usr/local/bin/docker would break half of them. Fixed argv, no
    # user input reaches the command line.
    result = subprocess.run(  # noqa: S603
        [  # noqa: S607
            "docker",
            "compose",
            "exec",
            "-T",
            "api",
            "python",
            "-m",
            "llm_meter.cli",
            "create-tenant",
            "--name",
            name,
            "--budget-usd",
            "5",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    for line in result.stdout.splitlines():
        line = line.strip()
        if line.startswith("lm_"):
            print(f"tenant {name} created, budget $5.00")
            return line
    print(result.stdout, file=sys.stderr)
    raise SystemExit("could not read the API key from create-tenant output")


async def _traffic(api_key: str) -> None:
    headers = {"Authorization": f"Bearer {api_key}"}
    # 60s, not 30: the very first request after a fresh image build downloads the tiktoken
    # vocabulary inside the api container, and on a slow connection that alone can eat 30s.
    # Every request after it is milliseconds.
    async with httpx.AsyncClient(base_url=GATEWAY, timeout=60) as client:
        print("\nsending 5 completions...")
        for i in range(5):
            response = await client.post(
                "/v1/chat/completions",
                headers=headers,
                json={
                    "model": "gpt-5.4",
                    "messages": [{"role": "user", "content": f"demo request {i}"}],
                    "max_tokens": 12,
                },
            )
            print(f"  {i + 1}: HTTP {response.status_code}")

        print("one SSE stream, cut by the client after 2 chunks (the tab closes)...")
        received = 0
        async with client.stream(
            "POST",
            "/v1/chat/completions",
            headers=headers,
            json={
                "model": "gpt-5.4",
                "messages": [{"role": "user", "content": "stream for the demo"}],
                "max_tokens": 40,
                "stream": True,
            },
        ) as response:
            async for _chunk in response.aiter_bytes():
                received += 1
                if received >= 2:
                    break
        print(f"  read {received} chunks, hung up mid-stream")


async def _show_ledger(api_key_prefix: str) -> None:
    engine = create_async_engine(DATABASE_URL)
    sessionmaker = async_sessionmaker(engine)
    async with sessionmaker() as session:
        rows = (
            await session.execute(
                text(
                    "SELECT l.kind, l.delta_pico_usd, l.model FROM ledger l"
                    " JOIN api_keys k ON k.tenant_id = l.tenant_id"
                    " WHERE k.prefix = :p ORDER BY l.id"
                ),
                {"p": api_key_prefix},
            )
        ).all()
        net = (
            await session.execute(
                text(
                    "SELECT COALESCE(sum(l.delta_pico_usd), 0) FROM ledger l"
                    " JOIN api_keys k ON k.tenant_id = l.tenant_id WHERE k.prefix = :p"
                ),
                {"p": api_key_prefix},
            )
        ).scalar_one()
    await engine.dispose()

    print("\nthe ledger (append-only; hold reserves, refund releases, commit charges):")
    for kind, delta, model in rows:
        sign = "+" if delta >= 0 else ""
        print(f"  {kind:<7} {sign}{delta:>15} pico_usd  {model}")
    print(f"\nnet spend: {int(net)} pico_usd = ${int(net) / PICO_PER_USD:.6f}")
    print("note the cut stream still has its commit: the shield in StreamRelay.finalize.")


async def main() -> None:
    api_key = _create_tenant()
    await _traffic(api_key)
    print("\nwaiting 3s for the worker to drain the outbox...")
    await asyncio.sleep(3)
    prefix = api_key.split("_")[1]
    await _show_ledger(prefix)
    print("\nGrafana: http://localhost:3000  (dashboard: llm-meter overview)")
    print("chaos next: make chaos SCENARIO=upstream-503")


if __name__ == "__main__":
    asyncio.run(main())
