"""The authenticator's logic, against a fake key store. Offline.

The security-relevant claim: every failure of authentication is the same 401, so a caller
cannot tell "no such prefix" from "wrong secret" from "revoked".
"""

import pytest
from argon2 import PasswordHasher

from llm_meter.auth import generate_api_key
from llm_meter.auth.resolver import ApiKeyRecord, Authenticator
from llm_meter.gateway.errors import UnauthorizedError

FAST_HASHER = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


class FakeLookup:
    def __init__(self, records: dict[str, ApiKeyRecord]) -> None:
        self._records = records

    async def by_prefix(self, prefix: str) -> ApiKeyRecord | None:
        return self._records.get(prefix)


def _record(prefix: str, key_hash: str, *, revoked: bool = False, **over: object) -> ApiKeyRecord:
    fields: dict[str, object] = {
        "api_key_id": "key-1",
        "key_hash": key_hash,
        "revoked": revoked,
        "scopes": frozenset({"llm:invoke"}),
        "tenant_id": "tenant-1",
        "budget_limit_pico_usd": 1_000_000_000,
        "default_max_tokens": 1024,
        "rate_limit_rps": 10,
        "rate_limit_tokens_per_minute": 100_000,
    }
    fields.update(over)
    return ApiKeyRecord(**fields)  # type: ignore[arg-type]


def _authenticator(records: dict[str, ApiKeyRecord]) -> Authenticator:
    return Authenticator(hasher=FAST_HASHER, lookup=FakeLookup(records))


async def test_valid_key_authenticates_into_its_tenant() -> None:
    key = generate_api_key(FAST_HASHER)
    auth = _authenticator({key.prefix: _record(key.prefix, key.hash)})

    result = await auth.authenticate(key.plaintext)

    assert result.api_key_id == "key-1"
    assert result.tenant.tenant_id == "tenant-1"
    assert result.tenant.budget_limit_pico_usd == 1_000_000_000
    assert "llm:invoke" in result.tenant.scopes


async def test_missing_key_is_401() -> None:
    with pytest.raises(UnauthorizedError):
        await _authenticator({}).authenticate(None)
    with pytest.raises(UnauthorizedError):
        await _authenticator({}).authenticate("")


async def test_malformed_key_is_401() -> None:
    with pytest.raises(UnauthorizedError):
        await _authenticator({}).authenticate("not-a-key")


async def test_unknown_prefix_is_401() -> None:
    key = generate_api_key(FAST_HASHER)
    # store empty: the prefix is not found
    with pytest.raises(UnauthorizedError):
        await _authenticator({}).authenticate(key.plaintext)


async def test_wrong_secret_is_401() -> None:
    real = generate_api_key(FAST_HASHER)
    other = generate_api_key(FAST_HASHER)
    # The store has a record under `real`'s prefix but holding a DIFFERENT key's hash.
    auth = _authenticator({real.prefix: _record(real.prefix, other.hash)})
    with pytest.raises(UnauthorizedError):
        await auth.authenticate(real.plaintext)


async def test_revoked_key_is_401() -> None:
    key = generate_api_key(FAST_HASHER)
    auth = _authenticator({key.prefix: _record(key.prefix, key.hash, revoked=True)})
    with pytest.raises(UnauthorizedError):
        await auth.authenticate(key.plaintext)


async def test_every_failure_uses_the_same_error_code() -> None:
    """A caller must not be able to tell the failures apart from the response."""
    key = generate_api_key(FAST_HASHER)
    codes: set[str] = set()
    for presented, store in [
        (None, {}),
        ("malformed", {}),
        (key.plaintext, {}),  # unknown prefix
        (key.plaintext, {key.prefix: _record(key.prefix, generate_api_key(FAST_HASHER).hash)}),
        (key.plaintext, {key.prefix: _record(key.prefix, key.hash, revoked=True)}),
    ]:
        try:
            await _authenticator(store).authenticate(presented)
        except UnauthorizedError as exc:
            codes.add(exc.error_code)
    assert codes == {"unauthorized"}
