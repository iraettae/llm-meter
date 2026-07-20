"""Turn a presented API key into an authenticated tenant, or a 401.

The lookup is a Protocol, so the resolver's logic (parse the prefix, fetch one row by it,
verify the full key with argon2, build the tenant context) is tested offline against a fake
store, and the Postgres implementation is a thin adapter tested against a real database.

Every way authentication can fail returns the same UnauthorizedError: a missing header, a
malformed key, an unknown prefix, a wrong secret, a revoked key. Distinguishing them in the
response would let a caller probe which prefixes exist, and argon2 is run on a well-formed
key even when the prefix is unknown would waste the timing-safety the hash provides; the
resolver keeps the branches uniform from the caller's side.
"""

from dataclasses import dataclass
from typing import Protocol

from llm_meter.auth.keys import MalformedKeyError, PasswordHasher, parse_prefix, verify_api_key
from llm_meter.gateway.errors import UnauthorizedError
from llm_meter.gateway.pipeline import TenantContext

__all__ = ["ApiKeyLookup", "ApiKeyRecord", "Authenticated", "Authenticator"]


@dataclass(frozen=True, slots=True)
class ApiKeyRecord:
    """One api_keys row joined with its tenant. What a lookup returns for a prefix."""

    api_key_id: str
    key_hash: str
    revoked: bool
    scopes: frozenset[str]
    tenant_id: str
    budget_limit_pico_usd: int
    default_max_tokens: int
    rate_limit_rps: int
    rate_limit_tokens_per_minute: int


@dataclass(frozen=True, slots=True)
class Authenticated:
    tenant: TenantContext
    api_key_id: str


class ApiKeyLookup(Protocol):
    async def by_prefix(self, prefix: str) -> ApiKeyRecord | None: ...


class Authenticator:
    def __init__(self, *, hasher: PasswordHasher, lookup: ApiKeyLookup) -> None:
        self._hasher = hasher
        self._lookup = lookup

    async def authenticate(self, presented_key: str | None) -> Authenticated:
        if not presented_key:
            raise UnauthorizedError("missing API key")

        try:
            prefix = parse_prefix(presented_key)
        except MalformedKeyError as exc:
            raise UnauthorizedError("malformed API key") from exc

        record = await self._lookup.by_prefix(prefix)
        if record is None or record.revoked:
            raise UnauthorizedError("unknown or revoked API key")

        if not verify_api_key(self._hasher, presented_key, record.key_hash):
            raise UnauthorizedError("invalid API key")

        return Authenticated(
            tenant=TenantContext(
                tenant_id=record.tenant_id,
                budget_limit_pico_usd=record.budget_limit_pico_usd,
                default_max_tokens=record.default_max_tokens,
                rate_limit_rps=record.rate_limit_rps,
                rate_limit_tokens_per_minute=record.rate_limit_tokens_per_minute,
                scopes=record.scopes,
            ),
            api_key_id=record.api_key_id,
        )
