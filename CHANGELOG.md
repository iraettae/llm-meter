# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.1] - 2026-08-06

The final tag: load, chaos, and the documentation that makes the numbers checkable. The
project is complete at this tag; further work is maintenance, not features.

### Added

- `make load`: four scenarios (healthy, slow provider, provider 429s, clients cutting
  streams), each with the breaker on and off. k6 drives the non-streaming path
  (`loadtest/k6-nonstream.js`); SSE is driven by `scripts/sse_load.py`, because k6 cannot hang
  up mid-stream on purpose and that is the behaviour under test. Raw output of every run is
  committed under `loadtest/results/`.
- `make chaos SCENARIO=...`: deterministic provider failure modes (429, 503, slow, slow
  stream, stream cut, reset) through the fake provider's admin surface, which grew latency,
  token-latency and cut controls so chaos works from behind the gateway where headers cannot
  reach.
- `make demo`: tenant, traffic, one deliberately cut stream, and the ledger rows to show for
  it. `make reconcile-report`: the money story of a run (estimated vs reported per model,
  reservation efficiency, Redis-vs-ledger drift per tenant).
- `LLM_METER_BREAKER_ENABLED` (default on): exists so the load comparison can run the same
  chaos with and without the breaker; the honest way to show what fast-fail buys and costs.
- The README GIF: one real run, terminal and dashboard side by side, the p99 drop shown NEXT
  to the circuit_open refusals that caused it, plus the Tempo screenshots of a request trace
  and the worker's linked settlement.
- Grafana dev defaults: anonymous role Editor (the exemplar-to-Tempo jump opens Explore, and
  Viewer has no Explore, which dead-ended the runbook's headline flow), dark default theme.

### Measured (fake provider, one laptop; the shape, not the absolutes)

- One instance sustains ~19 req/s, ceilinged by argon2 key verification; p50 62ms when not
  oversubscribed.
- Provider-429 chaos, breaker on vs off: 25.4 vs 14.8 answered req/s, p50 3.8s vs 11.0s.
- 273 streams cut by the client mid-stream: every one settled; worst drift $0.000000 over
  4397 settled requests; reservation efficiency 69.1% at max_tokens=16.

## [0.4.0] - 2026-07-23

Observability, built from a runbook rather than from a list of exporters. The question the whole
tag answers is "where did the time and the money go for THIS request", and the answer is a trace.

### Added

- `docs/runbook.md`: the operator questions, each with symptom, exact metric, and action, written
  before the metrics. Every metric and Grafana panel maps to a row here.
- `llm_meter.observability.tracing`: a tolerant tracer setup (a real provider even with no
  collector, so trace ids exist for exemplars), W3C traceparent inject/extract, and the
  `link_from_traceparent` helper the worker uses.
- Manual money spans `budget.reserve`, `provider.call`, `budget.commit` with attributes tenant,
  model, cost.estimated, cost.reported, degraded. `ReserveResult` now carries `degraded` so the
  span can record whether a request was served on the Postgres fallback path.
- The api serialises the request's `traceparent` into the outbox row; the worker's `budget.commit`
  span links back to the request trace (a link, not a parent: the settlement outlives the
  request). `tests/test_trace_link.py::test_worker_span_linked_to_request_trace` proves it and goes
  red, a trace orphan, when the serialisation is removed.
- Exemplars: the `provider.call` trace id is attached to the latency histogram, and `/metrics` now
  content-negotiates OpenMetrics so the exemplar survives to the wire. The previous plain-text
  endpoint dropped every exemplar silently.
- `llm_meter.observability.instrument`: auto-instrumentation for FastAPI, SQLAlchemy, redis, httpx
  and asyncpg, wired only from the two process entry points, with the frozen `sqlalchemy<2.1` pin
  the instrumentor's own constraint depends on.
- `llm_meter_outbox_pending_rows` gauge for the worker-backlog runbook row, sampled inside the
  reconcile tick.
- The backend as code: otel-collector, Tempo, Prometheus (with `--enable-feature=exemplar-storage`)
  and Grafana in compose, plus provisioned datasources (with the exemplar-to-Tempo link) and a
  runbook-first dashboard in `grafana/dashboards`.
- Eight OpenTelemetry dependencies, resolved clean against the frozen stack (verified: no
  downgrade of sqlalchemy 2.0.51 / redis 8.0.1 / httpx 0.28.1, and no httpx2 or grpcio).

### Verified

- End to end on the live stack: a request's exemplar `trace_id` resolves in Tempo to a waterfall
  containing `budget.reserve` and `provider.call`; the worker's linked `budget.commit` is its own
  trace under `service.name=llm-meter-worker`; Prometheus stores the exemplar; Grafana loads the
  datasources and the dashboard from git with the metric-to-trace jump configured.

### Changed

- `/metrics` returns OpenMetrics when the caller asks for it (as Prometheus does), plain text
  otherwise. The content type is negotiated, not fixed.

## [0.3.0] - 2026-07-22

The background half: the outbox worker, the reconciler, and a circuit breaker shared across
instances. Redis stops being touched on the request path at all.

### Added

- `llm_meter.worker`: an asyncio outbox worker (no framework, ADR 0001). Claims rows with
  `FOR UPDATE SKIP LOCKED` under a lease, releases the Redis reservation (idempotent by the
  settle marker), and writes the hourly rollup and the `processed_at` stamp in one
  transaction. The order of the two side effects is the load-bearing part and is tested by
  killing the worker in the gap between them.
- `llm_meter.worker.reconciler`: a minute-timer that makes the Redis counters agree with the
  ledger. Reads Redis before Postgres and corrects by the delta with `INCRBY`, so live traffic
  between the two reads survives. Returns an abandoned hold to the tenant after 15 minutes.
  Mutual exclusion between replicas is `pg_try_advisory_xact_lock`, not "run one scheduler".
  Exports `llm_meter_budget_drift_pico_usd`, signed because the sign is the diagnosis.
- `llm_meter.worker.retention`: deletes processed outbox rows older than two weeks, in bounded
  chunks, and never touches an unprocessed row however old.
- `llm_meter.breaker`: a circuit breaker whose state lives in Redis, keyed by provider and
  model, so N instances form one breaker. The half-open probe is claimed by exactly one
  instance through an atomic Lua operation with a mandatory TTL. Fails open when Redis is down
  (ADR 0007).
- The breaker in the request pipeline, consulted after the rate limit and before any budget is
  reserved, so shedding load costs one Redis call rather than a reservation and a hold to undo.
  It learns only from the provider's own health, never from a rejection of ours.
- `llm_meter.outbox`: a versioned settlement payload, imported by both the API that writes it
  and the worker that reads it, so a renamed field is a build error rather than a 3am
  `KeyError`. A payload the worker cannot read is a dead row, not an infinite retry.
- Migration 0002: an indexed `request_id` on the outbox for the reconciler's join, built
  `CONCURRENTLY` so it does not lock the request path, plus `server_default`s for `attempts`
  and `dead` so a non-ORM writer no longer hits a not-null violation.
- A `worker` service in compose, and a two-instance breaker job in CI (`docker compose` with
  two real gateways on one Redis) proving exactly one probe reaches a downed provider.
- ADR 0007 (breaker), and ADR 0001 extended with what the implementation confirmed and
  corrected.

### Fixed

- The non-streaming path no longer keeps its own copy of the pre-flight; it shares `_preflight`
  with the streaming path, so "both paths pass the same gates in the same order" is now true
  rather than aspirational.
- Production wiring passed no `streaming_upstream`, so every `stream: true` request returned a
  500 in a real deployment while the whole test suite stayed green (the tests built their own
  pipeline). Both the streaming upstream and the breaker are now wired in `app.wiring`.
- structlog configuration no longer leaks between tests (a test that passed alone and failed
  in the suite), via an autouse reset fixture.

## [0.2.0] - 2026-07-21

SSE streaming, and the accounting that survives a client hanging up mid-stream.

### Added

- `llm_meter.streaming`: an SSE parser that is a pure function of its bytes (incremental UTF-8
  decode plus a line buffer, both pinned by property tests over arbitrary chunkings), stream
  accounting that prefers the provider's `usage` and falls back to its own count for a cut
  stream, and a relay that finalizes under `anyio.CancelScope(shield=True)` with a deadline.
- `stream: true` on `POST /v1/chat/completions`. The pre-flight is shared with the
  non-streaming path, so a stream cannot skip a gate; the provider's status is settled before
  a 200 body is committed to.
- `tests/test_stream_cancel.py`: a real uvicorn, a real provider, real storages, and a client
  that hangs up two chunks in. Exactly one commit row, a non-zero charge, no connection left
  in flight. Red without the shield.
- ADR 0006: a plain `StreamingResponse` rather than sse-starlette, with what that costs.

### Fixed

- The per-chunk checkpoint in the relay no longer claims to be load-bearing: measured, its
  removal reddens nothing, because a network upstream already awaits. It stays as a guard for
  upstreams that yield without awaiting, and says so.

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
