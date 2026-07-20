"""API-key authentication: prefix lookup plus argon2 verification."""

from llm_meter.auth.keys import (
    MalformedKeyError,
    NewApiKey,
    PasswordHasher,
    generate_api_key,
    parse_prefix,
    secure_equals,
    verify_api_key,
)
from llm_meter.auth.resolver import (
    ApiKeyLookup,
    ApiKeyRecord,
    Authenticated,
    Authenticator,
)

__all__ = [
    "ApiKeyLookup",
    "ApiKeyRecord",
    "Authenticated",
    "Authenticator",
    "MalformedKeyError",
    "NewApiKey",
    "PasswordHasher",
    "generate_api_key",
    "parse_prefix",
    "secure_equals",
    "verify_api_key",
]
