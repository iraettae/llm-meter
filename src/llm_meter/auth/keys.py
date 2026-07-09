"""API keys: a public prefix for lookup, an argon2 hash for verification.

The problem this solves is boring and easy to get wrong. A key must be verifiable, but the
database must not store anything that lets an attacker who reads it recover the key. So we
store an argon2 hash, never the key. But argon2 is deliberately slow (~50ms here), so we
cannot hash every stored key on every request to find the matching row. Hence the prefix: a
short public segment stored in its own indexed column, used to fetch the one candidate row,
after which argon2 verifies exactly once.

Key shape:  lm_<prefix>_<secret>

The prefix and secret are hex, from `secrets.token_hex`, on purpose. token_urlsafe would be
shorter, but its base64url alphabet includes the underscore we use as a separator, so a
secret containing `_` would break the split, and a leaked key would parse to the wrong
prefix. That is not a hypothetical: the first version used token_urlsafe and a property test
found the collision immediately. Hex has only 0-9a-f, so `_` is an unambiguous separator.

  lm         a fixed tag, so a leaked key is greppable in logs and recognisable in a repo
  prefix     12 hex chars (48 bits), stored in plaintext, indexed, NOT secret on its own
  secret     64 hex chars (256 bits); this is what makes the key unguessable

The whole string is hashed, not just the secret: the prefix is cheap entropy we get for free,
and hashing the full presented string means a tampered prefix also fails verification.
"""

import hmac
import secrets
from dataclasses import dataclass

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerifyMismatchError

__all__ = [
    "MalformedKeyError",
    "NewApiKey",
    "PasswordHasher",
    "generate_api_key",
    "parse_prefix",
    "secure_equals",
    "verify_api_key",
]

_TAG = "lm"
_SEPARATOR = "_"
_PREFIX_BYTES = 6  # 12 hex chars, 48 bits: prefixes effectively never collide
_SECRET_BYTES = 32  # 64 hex chars, 256 bits
_EXPECTED_PARTS = 3


class MalformedKeyError(ValueError):
    """A presented string is not shaped like an API key at all.

    Distinct from a key that is well-formed but wrong: this one never reached verification,
    because there was nothing to look up.
    """


@dataclass(frozen=True, slots=True)
class NewApiKey:
    """A freshly minted key. The plaintext is shown to the user exactly once.

    Only `prefix` and `hash` are ever persisted. `plaintext` is returned so the caller can
    show it and then forget it; it is intentionally not stored anywhere.
    """

    plaintext: str
    prefix: str
    hash: str


def generate_api_key(hasher: PasswordHasher) -> NewApiKey:
    prefix = secrets.token_hex(_PREFIX_BYTES)
    secret = secrets.token_hex(_SECRET_BYTES)
    plaintext = f"{_TAG}{_SEPARATOR}{prefix}{_SEPARATOR}{secret}"
    return NewApiKey(plaintext=plaintext, prefix=prefix, hash=hasher.hash(plaintext))


def parse_prefix(presented: str) -> str:
    """Pull the lookup prefix out of a presented key, or reject it as malformed.

    This runs before any database work and before argon2, so it is the first line that
    decides "this is not even a key" versus "look this up". It does not and cannot tell a
    valid key from an invalid one: that is verify_api_key's job, after the row is fetched.
    """
    parts = presented.split(_SEPARATOR)
    if len(parts) != _EXPECTED_PARTS or parts[0] != _TAG or not parts[1] or not parts[2]:
        raise MalformedKeyError("presented value is not shaped like an API key")
    return parts[1]


def verify_api_key(hasher: PasswordHasher, presented: str, stored_hash: str) -> bool:
    """True iff `presented` matches `stored_hash`. Never raises on a wrong key.

    A wrong-but-well-formed key returns False, not an exception, so the caller has one branch
    for "unauthorized". A corrupt stored hash also returns False rather than propagating: a
    single bad row must not turn into a 500 that reveals it exists.
    """
    try:
        return hasher.verify(stored_hash, presented)
    except VerifyMismatchError, InvalidHashError:
        return False


def secure_equals(a: str, b: str) -> bool:
    """Constant-time string comparison, for places that compare non-hashed tokens.

    Not used on the argon2 path (verify is already constant-time), but the idempotency layer
    compares request-body hashes, and a naive `==` there leaks timing. Kept here so there is
    one obvious home for "compare secrets without a timing side channel".
    """
    return hmac.compare_digest(a, b)
