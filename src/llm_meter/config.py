"""Configuration from the environment, validated once at startup.

Everything the service needs to run comes from `LLM_METER_*` environment variables (or a
local `.env`), parsed and validated here through pydantic-settings. There is no other config
file and no hand-rolled `os.environ` parsing anywhere else: if a value is not on `Settings`,
the service does not read it.

Money-shaped settings are `pico_usd` integers, consistent with ADR 0004. The upstream API key
is a `SecretStr` so it does not leak into logs or a `repr`.
"""

from functools import lru_cache

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

__all__ = ["Settings", "get_settings"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="LLM_METER_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="forbid",  # an unknown LLM_METER_* var is a typo, not something to ignore
        frozen=True,
    )

    # --- storage -----------------------------------------------------------
    #: The app connects as a non-owning, non-superuser role so the ledger REVOKE is real
    #: (ADR 0004). asyncpg driver, so the URL carries the +asyncpg marker.
    database_url: str = "postgresql+asyncpg://llm_meter_app:app@localhost:5432/llm_meter"
    redis_url: str = "redis://localhost:6379/0"

    # --- upstream provider -------------------------------------------------
    upstream_base_url: str = "http://localhost:9000/v1"
    upstream_api_key: SecretStr = SecretStr("not-a-secret-this-is-the-fake-provider")

    # httpx phase timeouts, seconds. A single total timeout hides which phase hung, so the
    # four phases are separate and each has a name in the metrics.
    upstream_timeout_connect: float = Field(default=2.0, gt=0)
    upstream_timeout_read: float = Field(default=60.0, gt=0)
    upstream_timeout_write: float = Field(default=10.0, gt=0)
    upstream_timeout_pool: float = Field(default=2.0, gt=0)
    upstream_max_connections: int = Field(default=100, gt=0)

    # --- degraded mode (ADR 0002, ADR 0003) --------------------------------
    #: Caps concurrent Postgres-path budget checks while Redis is down, so a Redis outage
    #: cannot cascade into a Postgres outage. Overflow returns 503 with Retry-After.
    degraded_budget_max_concurrency: int = Field(default=32, gt=0)

    # --- money (ADR 0004), all pico_usd ------------------------------------
    #: Per-request money ceiling from which default_max_tokens is derived per model.
    #: 20_000_000_000 pico_usd = $0.02.
    default_max_cost_per_request_pico_usd: int = Field(default=20_000_000_000, gt=0)
    #: Hard ceiling on the derived default_max_tokens, however cheap the model is.
    default_max_tokens_ceiling: int = Field(default=1024, gt=0)

    # --- circuit breaker ---------------------------------------------------
    # Shared across instances in Redis; a trip on one protects the rest. Defaults chosen
    # against this project's own numbers (see BreakerConfig), overridable so the two-instance
    # CI job can use a short cooldown without waiting fifteen real seconds.
    #: Off switches the breaker out of the pipeline entirely. Exists for the load comparison
    #: (the same chaos scenario run with and without the breaker is the honest way to show
    #: what it buys and what it costs), not as a production knob.
    breaker_enabled: bool = True
    breaker_failure_threshold: int = Field(default=5, gt=0)
    breaker_window_seconds: int = Field(default=10, gt=0)
    breaker_cooldown_seconds: int = Field(default=15, gt=0)
    breaker_probe_ttl_seconds: int = Field(default=5, gt=0)

    # --- observability -----------------------------------------------------
    log_level: str = "INFO"
    log_json: bool = True


@lru_cache
def get_settings() -> Settings:
    """The process-wide settings, read once.

    Cached so the environment is parsed a single time and every caller sees the same frozen
    object. Tests that need a different configuration construct `Settings(...)` directly with
    overrides, rather than mutating this.
    """
    return Settings()
