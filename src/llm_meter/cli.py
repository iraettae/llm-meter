"""A tiny admin CLI: create a tenant with an API key, and list tenants.

Just enough to make the gateway usable from a fresh database, which the quick start needs.
The key's plaintext is printed exactly once, here, and never stored: only its prefix and
argon2 hash go to the database.

    python -m llm_meter.cli create-tenant --name acme --budget-usd 5
    python -m llm_meter.cli list-tenants
"""

import argparse
import asyncio
import sys
import uuid

from argon2 import PasswordHasher
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from llm_meter.auth import generate_api_key
from llm_meter.config import get_settings
from llm_meter.money import PICO_PER_USD

__all__ = ["main"]

_DEFAULT_MAX_TOKENS = 1024
_DEFAULT_RPS = 10
_DEFAULT_TPM = 100_000


def _sessionmaker() -> async_sessionmaker[AsyncSession]:
    engine = create_async_engine(get_settings().database_url)
    return async_sessionmaker(engine, expire_on_commit=False)


async def _create_tenant(
    *, name: str, budget_usd: float, scopes: list[str], max_tokens: int, rps: int, tpm: int
) -> None:
    budget_pico = round(budget_usd * PICO_PER_USD)
    tenant_id = uuid.uuid4()
    key = generate_api_key(PasswordHasher())

    sessionmaker = _sessionmaker()
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO tenants (id, name, budget_limit_pico_usd, default_max_tokens,"
                " rate_limit_rps, rate_limit_tokens_per_minute)"
                " VALUES (:id, :name, :b, :dmt, :rps, :tpm)"
            ),
            {
                "id": tenant_id,
                "name": name,
                "b": budget_pico,
                "dmt": max_tokens,
                "rps": rps,
                "tpm": tpm,
            },
        )
        await session.execute(
            text(
                "INSERT INTO api_keys (tenant_id, prefix, key_hash, scopes)"
                " VALUES (:t, :p, :h, :scopes)"
            ),
            {"t": tenant_id, "p": key.prefix, "h": key.hash, "scopes": scopes},
        )

    print(f"tenant:  {name}  ({tenant_id})")
    print(f"budget:  ${budget_usd:.2f}")
    print(f"scopes:  {', '.join(scopes)}")
    print("\nAPI key (shown once, not recoverable):\n")
    print(f"    {key.plaintext}\n")


async def _list_tenants() -> None:
    sessionmaker = _sessionmaker()
    async with sessionmaker() as session:
        rows = (
            (
                await session.execute(
                    text(
                        "SELECT t.name, t.budget_limit_pico_usd, count(k.id) AS keys"
                        " FROM tenants t LEFT JOIN api_keys k ON k.tenant_id = t.id"
                        " GROUP BY t.id, t.name, t.budget_limit_pico_usd ORDER BY t.name"
                    )
                )
            )
            .mappings()
            .all()
        )
    if not rows:
        print("no tenants")
        return
    for row in rows:
        usd = row["budget_limit_pico_usd"] / PICO_PER_USD
        print(f"{row['name']:20} ${usd:>10.2f}  {row['keys']} key(s)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="llm-meter", description="llm-meter admin CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    create = sub.add_parser("create-tenant", help="create a tenant and print a new API key")
    create.add_argument("--name", required=True)
    create.add_argument("--budget-usd", type=float, required=True)
    create.add_argument(
        "--scope",
        action="append",
        dest="scopes",
        default=None,
        help="repeatable; defaults to llm:invoke and usage:read",
    )
    create.add_argument("--max-tokens", type=int, default=_DEFAULT_MAX_TOKENS)
    create.add_argument("--rps", type=int, default=_DEFAULT_RPS)
    create.add_argument("--tokens-per-minute", type=int, default=_DEFAULT_TPM)

    sub.add_parser("list-tenants", help="list tenants and their budgets")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "create-tenant":
        scopes = args.scopes or ["llm:invoke", "usage:read"]
        asyncio.run(
            _create_tenant(
                name=args.name,
                budget_usd=args.budget_usd,
                scopes=scopes,
                max_tokens=args.max_tokens,
                rps=args.rps,
                tpm=args.tokens_per_minute,
            )
        )
        return 0
    if args.command == "list-tenants":
        asyncio.run(_list_tenants())
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
