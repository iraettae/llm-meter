"""What can be proved about the Redis layer without a Redis.

Not much, and that is stated rather than papered over: Lua semantics only exist inside a
real server, so the behavioural matrix lives in test_redisops_redis.py (marked integration).
What IS provable offline, and cheap to break silently, is checked here: the scripts ship
with the package, and every key a script touches hashes to the same cluster slot.
"""

from importlib import resources

from llm_meter.redisops.scripts import (
    budget_reserved_key,
    budget_used_key,
    rate_rps_key,
    rate_tpm_key,
    reservation_key,
)


def _hash_tag(key: str) -> str:
    """The substring a Redis cluster hashes: between the first '{' and the next '}'."""
    start = key.index("{")
    end = key.index("}", start)
    assert end > start + 1, f"empty hash tag in {key!r}"
    return key[start + 1 : end]


def test_budget_scripts_keys_share_one_slot() -> None:
    """reserve.lua and settle.lua each touch three keys; a cluster requires one slot.

    This is the invariant that lets the Lua stay atomic on a future cluster. It would break
    silently: everything works on a single Redis until the day it does not.
    """
    tenant = "3f9a"
    tags = {
        _hash_tag(budget_used_key(tenant)),
        _hash_tag(budget_reserved_key(tenant)),
        _hash_tag(reservation_key(tenant, "req-1")),
    }
    assert len(tags) == 1


def test_rate_limit_keys_share_one_slot() -> None:
    tenant = "3f9a"
    assert _hash_tag(rate_rps_key(tenant)) == _hash_tag(rate_tpm_key(tenant))


def test_budget_and_rate_tags_differ() -> None:
    """Deliberately different tags: budget and rate state may live on different shards."""
    tenant = "3f9a"
    assert _hash_tag(budget_used_key(tenant)) != _hash_tag(rate_rps_key(tenant))


def test_keys_of_different_tenants_never_collide() -> None:
    assert budget_used_key("a") != budget_used_key("b")
    assert _hash_tag(budget_used_key("a")) != _hash_tag(budget_used_key("b"))


def test_scripts_ship_with_the_package() -> None:
    """The .lua files are package data; a packaging change that drops them must fail here,
    not at first request in a fresh container."""
    lua_dir = resources.files("llm_meter.redisops") / "lua"
    for name in ["reserve.lua", "settle.lua", "rate_limit.lua"]:
        text = (lua_dir / name).read_text(encoding="utf-8")
        assert "redis.call" in text, f"{name} looks empty or mangled"


def test_scripts_declare_every_key_they_touch() -> None:
    """No undeclared KEYS index: an out-of-range KEYS[n] is a cluster-breaking bug that a
    single-instance Redis will never surface on its own."""
    declared = {"reserve.lua": 3, "settle.lua": 3, "rate_limit.lua": 2}
    lua_dir = resources.files("llm_meter.redisops") / "lua"
    for name, max_index in declared.items():
        text = (lua_dir / name).read_text(encoding="utf-8")
        used = {int(m) for m in __import__("re").findall(r"KEYS\[(\d+)\]", text)}
        assert used, f"{name} uses no KEYS at all?"
        assert max(used) <= max_index, f"{name} touches KEYS[{max(used)}], declared {max_index}"
