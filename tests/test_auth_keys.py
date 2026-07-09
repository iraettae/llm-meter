"""API key generation, parsing, and verification.

The security-relevant claims, each pinned:
  - a stored record never contains the key, only a prefix and an argon2 hash;
  - a wrong key returns False, never an exception, so "unauthorized" is one branch;
  - the prefix parsed from a key equals the stored prefix, so lookup finds the row;
  - a corrupt stored hash fails closed rather than 500-ing.
"""

import pytest
from argon2 import PasswordHasher
from hypothesis import given
from hypothesis import strategies as st

from llm_meter.auth import (
    MalformedKeyError,
    generate_api_key,
    parse_prefix,
    secure_equals,
    verify_api_key,
)

# A cheap hasher so the suite stays fast. Production uses argon2's defaults; these params
# exercise the same code path at a fraction of the cost.
FAST_HASHER = PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


@given(st.integers(min_value=0, max_value=500))
def test_generated_key_always_round_trips_through_parse_and_verify(_seed: int) -> None:
    """The separator-collision regression, as a property.

    The first version used token_urlsafe, whose alphabet contains the `_` separator, so a
    secret with a `_` in it parsed to the wrong prefix or failed to unpack. token_hex has no
    `_`, and this generates many keys to make sure not one of them breaks the round trip.
    """
    key = generate_api_key(FAST_HASHER)
    assert parse_prefix(key.plaintext) == key.prefix
    assert key.plaintext.count("_") == 2
    assert verify_api_key(FAST_HASHER, key.plaintext, key.hash) is True


def test_generated_key_verifies_against_its_own_hash() -> None:
    key = generate_api_key(FAST_HASHER)
    assert verify_api_key(FAST_HASHER, key.plaintext, key.hash) is True


def test_stored_fields_never_contain_the_secret() -> None:
    """What lands in the database must not let anyone reconstruct the key."""
    key = generate_api_key(FAST_HASHER)
    secret = key.plaintext.split("_")[2]
    assert secret not in key.hash
    assert secret not in key.prefix
    # The hash is an argon2id hash, not the key in disguise.
    assert key.hash.startswith("$argon2id$")


def test_prefix_parsed_from_key_matches_stored_prefix() -> None:
    """The lookup path depends on this: the prefix in the presented key finds the row."""
    key = generate_api_key(FAST_HASHER)
    assert parse_prefix(key.plaintext) == key.prefix


def test_a_wrong_key_returns_false_not_an_exception() -> None:
    key = generate_api_key(FAST_HASHER)
    other = generate_api_key(FAST_HASHER)
    assert verify_api_key(FAST_HASHER, other.plaintext, key.hash) is False


def test_tampered_prefix_fails_verification() -> None:
    """The whole string is hashed, so changing the public prefix also breaks the key."""
    key = generate_api_key(FAST_HASHER)
    tag, prefix, secret = key.plaintext.split("_")
    tampered = f"{tag}_{prefix}x_{secret}"
    assert verify_api_key(FAST_HASHER, tampered, key.hash) is False


def test_corrupt_stored_hash_fails_closed() -> None:
    key = generate_api_key(FAST_HASHER)
    assert verify_api_key(FAST_HASHER, key.plaintext, "not-a-valid-argon2-hash") is False


def test_two_generated_keys_differ_in_prefix_and_secret() -> None:
    a = generate_api_key(FAST_HASHER)
    b = generate_api_key(FAST_HASHER)
    assert a.prefix != b.prefix
    assert a.plaintext != b.plaintext
    assert a.hash != b.hash


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "lm",
        "lm_onlyprefix",
        "wrongtag_prefix_secret",
        "lm__secret",  # empty prefix
        "lm_prefix_",  # empty secret
        "no-underscores-at-all",
        "lm_a_b_c",  # too many parts
    ],
)
def test_malformed_keys_are_rejected_before_lookup(bad: str) -> None:
    with pytest.raises(MalformedKeyError):
        parse_prefix(bad)


def test_wellformed_prefix_parse_does_not_validate() -> None:
    """parse_prefix answers 'is this shaped like a key', not 'is this a real key'.

    A structurally valid but entirely invented key parses fine; it is verify_api_key, after
    the row lookup, that rejects it. Keeping these two responsibilities separate is the point.
    """
    assert parse_prefix("lm_deadbeef_totallyfakesecret") == "deadbeef"


def test_secure_equals_matches_plain_equality_semantics() -> None:
    assert secure_equals("abc", "abc") is True
    assert secure_equals("abc", "abd") is False
    assert secure_equals("abc", "abcd") is False
