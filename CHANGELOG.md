# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-07-21

The skeleton and the money path: a working gateway with an append-only ledger, two-phase
charging, a 402 before the provider, Redis Lua budget and rate limiting, and a degraded path
to Postgres when Redis is down. Non-stream chat completions only; streaming, the outbox
worker, and full observability come in later tags.

### Added

- Repository skeleton: MIT license, `.gitignore`, `.dockerignore`, `WORKLOG.md`.
- `pyproject.toml` as the single config (ruff, mypy, pytest all live there), `uv.lock`
  with 70 resolved packages, `.env.example`.
- `docs/dependency-audit.md`: every claim carries the command that reproduces it.
- ADR 0001: the outbox is the queue. No broker.
- ADR 0002: readiness probe treats PostgreSQL as hard and Redis as soft.
- ADR 0003: budget enforcement degrades to PostgreSQL when Redis is unavailable.
- ADR 0004: money is `pico_usd` as `BIGINT`; cost is an exact product of two integers.
- ADR 0005: staying on the frozen `httpx`, with the migration trigger written down.
- `llm_meter.money`: `pico_usd` arithmetic, exact by construction. The identity
  `cost_pico_usd = price_per_1m_micro_usd * tokens` is proved against `Fraction`, and both
  a float implementation and a `micro_usd` one make the test fail.
- Quality gates: `pre-commit` (ruff, mypy, `uv lock --check`, and a hook that refuses em
  dashes in the Russian docs), GitHub Actions running lint, typecheck, unit tests, and
  `gitleaks` over the entire commit history rather than over `HEAD`.
- `Makefile`, `.python-version`.
- `llm_meter.pricing`: the price book as data, with a `context_tier` column so gpt-5.5's
  long-context rate is a first-class price, not a lost 2x. Unknown models raise rather than
  guess. The catalog cannot hold a fractional price by construction.
- `llm_meter.tokens`: a pre-flight prompt estimator that catches tiktoken's `KeyError` on
  current flagships, falls back honestly, and marks the estimate `heuristic` rather than
  passing a guess off as exact. Never written to the ledger.
- `llm_meter.config`: one validated, frozen `Settings` from `LLM_METER_*`, `extra='forbid'`,
  secret upstream key.
- `llm_meter.auth`: API keys as `lm_<prefix>_<secret>`, prefix-indexed lookup plus argon2
  verification; a property test guards the token_hex separator choice.
- `fake_upstream`: an OpenAI-compatible provider that fails on command (429, 503, slow
  generation, omitted/garbage usage, mid-stream cut, dropped final usage), all via request
  headers, so provider failures reproduce offline with no real API spend.
- `llm_meter.db`: the schema. Ledger sign CHECKs, `UNIQUE(request_id, kind)`, ENABLE
  ALWAYS append-only triggers, the partial unique idempotency index with its reasoning as
  a `COMMENT ON INDEX`, budget CHECK-capped at 2**53, the outbox with retry columns. The
  migration is handwritten (autogenerate cannot see partial indexes) and verified offline
  through `--sql` rendering, downgrade included.
- `llm_meter.redisops`: `reserve.lua` (atomic check-and-reserve), `settle.lua` (idempotent
  by shape: the reservation marker guards replays, no naked DECRBY), `rate_limit.lua`
  (RPS + tokens-per-minute in one all-or-nothing call, sliding window counter, time from
  Redis so instances share the boundary). Hash-tagged keys; behavioural matrix written and
  marked `integration`.
- `request_log` stores the provider response (`response_status`, `response_body`) so an
  idempotent retry of a completed request replays the stored result instead of re-charging.
- `llm_meter.gateway`: the non-stream request pipeline. Its product is the ORDER of
  scope -> priced-model -> max_tokens -> estimate -> rate limit -> reserve (402) -> hold ->
  call -> finalize -> settle. It depends on Protocol ports, so the guarantees are proved
  offline with spies: 402 before the provider, 400 before reserving, refund on failure,
  Postgres finalize before Redis settle.
- `HttpxUpstream`: the provider client with phased timeouts; every failure becomes a returned
  result, mistyped usage is rejected. Tested offline against fake-upstream via ASGITransport.
- `llm_meter.observability`: prometheus metrics (no tenant label, two counters not a ratio,
  unit in the name) and structlog JSON logging.
- `PostgresLedger` and the integration harness (`tests/conftest.py`): the append-only ledger
  over a real, migrated Postgres. write_hold, atomic finalize (refund + commit + outbox),
  the per-tenant SUM. Eight integration tests, isolation by fresh-UUID tenants.
- `Authenticator`: presented key -> tenant, with a uniform 401 for every auth failure.
- `llm_meter.app`: the HTTP surface. POST /v1/chat/completions, /healthz, /readyz (hard
  Postgres, soft Redis, X-Gateway-Degraded), /metrics, one GatewayError -> HTTP mapping.
  stream:true is a clear 400 for now. Ten offline tests through ASGITransport.
- Docker: multi-stage non-root Dockerfile (uv binary copied from its standalone image at the
  locked version), `docker compose` for the four services with the Postgres-18 volume path
  and Redis no-persistence flags from the audit.
- `llm_meter.app.wiring`: the production assembly uvicorn serves. Lazy pools disposed on
  shutdown; `/readyz` does a real `SELECT 1` (hard) and `PING` (soft), flipping the degraded
  gauge. `PostgresApiKeyLookup` joins a key to its tenant in one indexed query.
- `llm_meter.cli`: `create-tenant` and `list-tenants`, so the gateway is usable from a fresh
  database.
- Metrics recording wired through: request outcomes, cost (two counters), provider latency.
- `DegradingBudgetGate` (ADR 0003): with Redis down, the budget is enforced against the ledger
  in Postgres (`FOR UPDATE` on the tenant, `SUM` over the ledger), bounded by a semaphore;
  settle and release become no-ops. So a Redis outage degrades rather than 500s. The ADR was
  corrected to state the residual overshoot honestly.
- Verified end to end: `docker compose up` brings the stack healthy, a real request through
  the gateway returns 200 and writes hold + refund + commit to the ledger, an exhausted
  budget returns 402 with no ledger rows. All integration tests pass on real Redis 8.8 and
  Postgres 18.4, including the degraded path with Redis pointed at a dead port. gitleaks is
  clean over the whole history.

### Changed from the original plan

Three decisions overrule the plan this project was written against. Each is backed by a
reproducible command, not an opinion:

- **ARQ is out.** It is in maintenance-only mode and pins `redis-py < 6`, which makes it
  incompatible with this project's own `testcontainers[redis]`. Without exact pins the resolver
  does not fail: it silently downgrades `testcontainers`. The planned "ARQ vs Celery" ADR was a
  straw man anyway, since Celery has no native asyncio worker.
- **`micro_usd` is out, `pico_usd` is in.** One micro_usd buys 357 cached DeepSeek tokens, so
  per-row rounding made short cheap requests free.
- **Python 3.12 is out, 3.14 is in.** 3.12 no longer gets bugfixes. The whole stack was
  smoke-tested on 3.14.6.
