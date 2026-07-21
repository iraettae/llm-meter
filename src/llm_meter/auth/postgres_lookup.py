"""The production ApiKeyLookup: one indexed query joining the key to its tenant.

The prefix column is unique and indexed, so this is a single-row lookup, after which argon2
verifies exactly once. The tenant's budget and limits come along in the same query, so the
request path does not make a second round trip to build the TenantContext.
"""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from llm_meter.auth.resolver import ApiKeyRecord

__all__ = ["PostgresApiKeyLookup"]

_LOOKUP = text(
    """
    SELECT k.id::text        AS api_key_id,
           k.key_hash        AS key_hash,
           k.revoked_at      AS revoked_at,
           k.scopes          AS scopes,
           t.id::text        AS tenant_id,
           t.budget_limit_pico_usd,
           t.default_max_tokens,
           t.rate_limit_rps,
           t.rate_limit_tokens_per_minute
    FROM api_keys k
    JOIN tenants t ON t.id = k.tenant_id
    WHERE k.prefix = :prefix
    """
)


class PostgresApiKeyLookup:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession]) -> None:
        self._sessionmaker = sessionmaker

    async def by_prefix(self, prefix: str) -> ApiKeyRecord | None:
        async with self._sessionmaker() as session:
            row = (await session.execute(_LOOKUP, {"prefix": prefix})).mappings().one_or_none()
        if row is None:
            return None
        return ApiKeyRecord(
            api_key_id=row["api_key_id"],
            key_hash=row["key_hash"],
            revoked=row["revoked_at"] is not None,
            scopes=frozenset(row["scopes"]),
            tenant_id=row["tenant_id"],
            budget_limit_pico_usd=row["budget_limit_pico_usd"],
            default_max_tokens=row["default_max_tokens"],
            rate_limit_rps=row["rate_limit_rps"],
            rate_limit_tokens_per_minute=row["rate_limit_tokens_per_minute"],
        )
