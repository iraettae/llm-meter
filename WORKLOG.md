# Worklog

Hours against the plan, recorded as the work happens. The point of the file is the last
column: how far the estimate was from reality, published rather than hidden.

These hours cover design, tests and review, not just typing, so they are not comparable to a
raw "I did this in N hours".

## Summary

| Phase | Scope | Estimate, h | Actual, h |
|---|---|---:|---:|
| 0 | Version audit, repository skeleton | 0 | 1.5 |
| 1 | v0.1.0: skeleton and money | 40 | ~6.4 so far |
| 2 | v0.2.0: SSE streaming with cancellation | 26 | |
| 3 | v0.3.0: worker, outbox, reconciler, breaker | 22 | |
| 4 | v0.4.0: observability | 26 | |
| 5 | v0.4.1: load and documentation | 16 | |
| | **Total** | **130** | |

## Log

### Phase 0. Audit and skeleton (2026-07-08)

Not in the original estimate. It was needed because the plan was drafted months before the
build started, and half of it rested on library facts that had since moved: whether arq is
maintained, what LiteLLM does out of the box, httpx cancellation semantics, current model
prices. Writing code against those from memory is how a plausible-but-wrong bug gets in.

Done:

- Version and behaviour audit from primary sources: dependency versions, arq's maintenance
  status, prior art, cancellation semantics in httpx and anyio, prices and tokenizers.
  Findings verified against the PyPI JSON API and the real `uv` resolver, not taken on
  trust. Written up in `docs/dependency-audit.md`, every claim with its reproducing command.
- Skeleton: `git init`, MIT, `.gitignore`, `.dockerignore`, CHANGELOG.
- `pyproject.toml`, `uv.lock` (70 packages), `.env.example`, README skeleton.
- ADR 0001-0005.

Three departures from the original plan, each forced by a fact rather than taste:

1. ARQ dropped. It is in maintenance-only mode and pins `redis-py < 6`, which makes it
   incompatible with this project's own `testcontainers[redis]`; without exact pins the
   resolver silently downgrades `testcontainers` instead of failing. In its place: the
   outbox is already a queue, drained with `SKIP LOCKED` plus an advisory lock. The
   "ARQ vs Celery" question turned out to be a straw man anyway: Celery has no native
   asyncio worker.
2. `micro_usd` replaced by `pico_usd`. One micro_usd buys 357 cached DeepSeek tokens, so
   rounding per ledger row made short cheap requests free. In pico the cost is an exact
   product of two integers.
3. Python 3.12 replaced by 3.14 (3.12 no longer gets bugfixes). The whole stack was
   smoke-tested on 3.14.6 first.

Decisions recorded this phase (rationale in the ADRs): budget fails open and degrades to
PostgreSQL when Redis is down (ADR 0003); no queue framework (ADR 0001); money is pico_usd
(ADR 0004); the HTTP client stays on httpx (ADR 0005).

Blocked: the dev machine had no container runtime and little free disk, so `docker compose`
and testcontainers could not run locally yet. Everything that does not need a daemon was
built first; the container-dependent tests are written and marked `integration`.

### Phase 1. v0.1.0 (in progress)

| Task | Actual, h | Notes |
|---|---:|---|
| pyproject, uv.lock, config | 0.5 | |
| pico_usd arithmetic + property tests | 1.0 | the proof test failed first and was fixed honestly, not amended away |
| price catalog (context_tier, unknown -> 400) | 0.5 | |
| token estimator (tiktoken + heuristic fallback) | 0.5 | |
| config + auth (argon2, key prefix) | 0.7 | token_urlsafe -> token_hex after a property test found a separator collision |
| pre-commit, CI, Makefile | 0.5 | the hook rejected its own first commit (RUF001) |
| fake-upstream with failure injection | 0.7 | 13 tests via ASGITransport |
| Alembic, initial migration | 1.0 | verified offline through `--sql` rendering, 15 tests |
| Lua budget (reserve/settle) and rate limit | 1.0 | 12 integration tests written, waiting on a runtime |
| non-stream request pipeline (order as the product) | 1.1 | 402-before-provider proved offline with spies |
| httpx upstream client, phased timeouts | 0.7 | tested offline against fake-upstream via ASGITransport |
| prometheus metrics + structlog | 0.6 | no tenant label, two counters not a ratio |
| ledger repository + integration harness | 1.0 | 8 integration tests (append-only, atomic finalize) |
| auth resolver (prefix -> tenant, uniform 401) | 0.5 | offline against a fake key store |
| HTTP surface (routes, error mapping, health, metrics) | 1.0 | 10 offline tests through ASGITransport |
| docker compose, Dockerfile, app-role init | 0.6 | correct from the audit; runs when a runtime exists |
| app wiring (pools, Postgres key lookup, entrypoint) | | pending: build with the runtime up so it is verified |
| budget degradation to Postgres (ADR 0003) | | pending: needs the runtime |
| testcontainers integration run | | blocked: no runtime |
| README quick start, key-creation CLI, tag | | |
| **Phase 1 total** | **~11.5** | estimate 40 |

"Done" means: code, tests, `mypy --strict`, committed through pre-commit. Lua semantics can
only be proved against a live server, so the Redis layer's behavioural tests are written
ahead of time and marked `integration`; they run on the first `make test-integration` once a
runtime exists. That ordering is deliberate, not a gap.
