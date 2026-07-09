"""Configuration loading and validation.

The `isolated_env` fixture makes each test hermetic: it changes into an empty directory so a
developer's real `.env` is never picked up, and clears any `LLM_METER_*` already in the
environment. Without it these tests would pass or fail depending on the machine they run on.
"""

import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError

from llm_meter.config import Settings


@pytest.fixture
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.chdir(tmp_path)  # an empty dir, so no real .env is discovered
    for name in list(os.environ):
        if name.startswith("LLM_METER_"):
            monkeypatch.delenv(name, raising=False)
    yield


@pytest.mark.usefixtures("isolated_env")
def test_defaults_are_usable_without_any_env() -> None:
    settings = Settings()
    assert settings.default_max_cost_per_request_pico_usd == 20_000_000_000
    assert settings.default_max_tokens_ceiling == 1024
    assert settings.degraded_budget_max_concurrency == 32


@pytest.mark.usefixtures("isolated_env")
def test_env_prefix_is_honoured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_METER_DEFAULT_MAX_TOKENS_CEILING", "2048")
    monkeypatch.setenv("LLM_METER_LOG_JSON", "false")
    settings = Settings()
    assert settings.default_max_tokens_ceiling == 2048
    assert settings.log_json is False


@pytest.mark.usefixtures("isolated_env")
def test_upstream_key_is_a_secret_and_does_not_leak_in_repr() -> None:
    settings = Settings(upstream_api_key=SecretStr("super-secret-value"))
    assert "super-secret-value" not in repr(settings)
    assert settings.upstream_api_key.get_secret_value() == "super-secret-value"


@pytest.mark.usefixtures("isolated_env")
def test_unknown_setting_is_rejected_not_ignored() -> None:
    """extra='forbid': a typo'd LLM_METER_* var should fail loudly, not be swallowed."""
    with pytest.raises(ValidationError):
        Settings(upstram_base_url="typo")  # type: ignore[call-arg]


@pytest.mark.usefixtures("isolated_env")
def test_nonpositive_timeouts_are_rejected() -> None:
    with pytest.raises(ValidationError):
        Settings(upstream_timeout_connect=0)


@pytest.mark.usefixtures("isolated_env")
def test_settings_are_frozen() -> None:
    settings = Settings()
    with pytest.raises(ValidationError):
        settings.log_level = "DEBUG"
