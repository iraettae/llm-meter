# Worklog

Hours against the plan, recorded as the work happens. The point of the file is the last
column: how far the estimate was from reality, published rather than hidden.

These hours cover design, tests and review, not just typing, so they are not comparable to a
raw "I did this in N hours".

## Summary

| Phase | Scope | Estimate, h | Actual, h |
|---|---|---:|---:|
| 0 | Version audit, repository skeleton | 0 | 1.5 |
| 1 | v0.1.0: skeleton and money | 40 | ~15.5 |
| 2 | v0.2.0: SSE streaming with cancellation | 26 | ~5.5 |
| 3 | v0.3.0: worker, outbox, reconciler, breaker | 22 | ~7.5 |
| 4 | v0.4.0: observability | 26 | ~7.0 |
| 5 | v0.4.1: load and documentation | 16 | ~5.5 |
| | **Total** | **130** | **~42.5** |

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
| docker compose, Dockerfile | 0.9 | builds and runs; verified the whole stack comes up healthy |
| app wiring (pools, Postgres key lookup, entrypoint) | 1.2 | uvicorn serves it; readyz does a real SELECT 1 and PING |
| end-to-end test on real infra | 0.8 | a request writes hold+refund+commit; 402 writes no hold |
| admin CLI (create tenant + key) | 0.4 | |
| container runtime setup (Colima) + all 20 integration tests green | 0.6 | Redis 8.8, Postgres 18.4 |
| metrics recording, README quick start, gitleaks | 0.7 | metrics live in compose; no leaks over 30 commits |
| budget degradation to Postgres (ADR 0003) | 1.1 | 3 integration tests, Redis pointed at a dead port; ADR corrected |
| **Phase 1 total** | **~15.5** | estimate 40 |

The container runtime that blocked half of this arrived: Colima on Apple Virtualization, no
sudo, native arm64. All 20 integration tests pass on real Redis 8.8 and Postgres 18.4, and
`docker compose up` brings the gateway healthy in about four seconds. A real request through
it returns 200 and moves money through the ledger, seen in `SELECT kind FROM ledger`.

v0.1.0 is tagged and the CI is green on all five jobs.

## Phase 2: streaming (v0.2.0)

| Work | Hours | Note |
|---|---|---|
| reading uvicorn/starlette on disconnect, reproducing it locally | 0.8 | three facts written down in `docs/notes/sse-cancellation.md` |
| SSE parser as a pure function of bytes | 0.7 | incremental decoder + line buffer, property test over arbitrary chunkings |
| stream accounting (provider usage, fallback for a cut stream) | 0.4 | |
| the relay and its shielded finalize | 0.9 | the checkpoint turned out not to be load-bearing; measured and said so |
| streaming through the pipeline, pre-flight shared with the non-stream path | 0.8 | so a stream cannot skip a gate |
| the disconnect test on a real uvicorn | 1.1 | the pool assertion was wrong first: an idle keep-alive connection is not a leak |
| ADR 0006, README, changelog | 0.5 | |
| structlog config leaking between tests | 0.3 | a test that passed alone and failed in the suite |
| **Phase 2 total** | **~5.5** | estimate 26 |

The hour that mattered was the one spent proving the mechanism rather than assuming it.
`httpx.ASGITransport` has no socket, so under it there is no disconnect to detect and the
whole thing looks like it works. It only means anything against a real server.

## Phase 3: worker, reconciler, breaker (v0.3.0)

| Work | Hours | Note |
|---|---|---|
| outbox worker: claim lease, the two side effects in order, poison pills | 1.4 | the order is the whole thing; killed the worker in the gap to prove it |
| the versioned settlement payload shared by writer and reader | 0.4 | a renamed field is a build error, not a 3am KeyError |
| reconciler: Redis-before-Postgres, delta correction, abandoned holds | 1.5 | lag-is-not-drift was the subtle one; `_TRUTH_SQL` counts a pending row as reserved |
| retention: bounded chunks, never an unprocessed row | 0.4 | |
| circuit breaker: shared state, the claimed probe, the four-key rewrite | 1.6 | one key made "cooling down" and "probe now" the same observation; split them |
| wiring the breaker into the pipeline in the right place | 0.5 | after rate limit, before reserve, so shedding load costs one Redis call |
| migration 0002 (request_id, CONCURRENTLY, server defaults) | 0.5 | a non-ORM INSERT hit a not-null violation the ORM defaults hid |
| the two-instance breaker CI job (compose + driver) | 0.9 | ran it locally first; one probe across two real gateways |
| tests for all of the above, plus the redness demonstrations | 0.9 | including finding that the 20-instance test passed on a broken breaker until each got its own connection |
| ADR 0007, ADR 0001 addendum, README, changelog | 0.5 | |
| two production bugs found while wiring: `complete` bypassed `_preflight`; prod had no streaming upstream | 0.4 | the second returned 500 for every real stream while every test was green |
| **Phase 3 total** | **~7.5** | estimate 22 |

Two of these hours were spent making tests able to fail. The 20-instance breaker test passed
against a deliberately broken breaker until each instance got its own Redis connection; the
worker-death test proved nothing until the kill was a cancellation rather than a caught
exception. A test that cannot go red is a comment that costs CI time.

The uncomfortable find: production wiring never passed a streaming upstream, so every
`stream: true` request 500'd in a real deployment, and the entire test suite was green because
the tests assembled their own pipeline. The lesson went into `tests/test_wiring.py`, which
inspects the actual `app.wiring` pipeline (streaming upstream present, breaker present, one
shared client) rather than a hand-built one.

## Phase 4: observability (v0.4.0)

| Work | Hours | Note |
|---|---|---|
| version recon: OTel/Tempo/Prometheus/Grafana reality against the frozen stack | 1.0 | resolved with the actual lock, not docs; no downgrade, no httpx2, no grpcio (the ARQ lesson) |
| the runbook, written first | 0.4 | questions to symptom to metric to action; every later metric maps to a row |
| tracing module: provider, W3C propagation, the span-link helper | 0.8 | tolerant of no collector so trace ids exist for exemplars offline |
| manual money spans + traceparent through the outbox + the worker span link | 1.1 | link not parent; captured at open_stream for the streaming path since finalize outlives the request |
| exemplars: histogram attach + the /metrics OpenMetrics negotiation | 0.6 | the plain generator dropped every exemplar silently; that was the load-bearing fix |
| auto-instrumentation wiring + the outbox backlog gauge | 0.6 | fastapi/sqlalchemy/redis/httpx/asyncpg, only from the two entry points |
| the compose backend + configs + Grafana provisioning + dashboard as code | 1.3 | four trap-configs (Tempo receivers off by default, collector config path, prometheus flag, tag prefixes) |
| tests: trace-link (red-on-removal), exemplar exposition, metric shapes | 0.7 | |
| README observability + cardinality number, changelog, worklog | 0.5 | ~108 series, computed with the arithmetic, not asserted |
| end-to-end verification on the live stack | 0.4 | exemplar trace_id resolved in Tempo to a waterfall with the money spans; Tempo was just unpublished to the host, not broken |
| **Phase 4 total** | **~7.0** | estimate 26 |

The hour that paid for itself was the version recon. The brief named OpenTelemetry, and
`opentelemetry-instrumentation-sqlalchemy` is the exact reason `sqlalchemy` was already pinned
`<2.1` back in stage 1; adding the full OTel set could easily have forced a downgrade the way
ARQ did. It did not, but that is a fact proved with the resolver, not an assumption. The one
scare in verification was self-inflicted: Tempo answered nothing on `localhost:3200` because I
never published its port, and it does not need to be published (Grafana reaches it in-network).
The traces had been landing the whole time.

## Phase 5: load, chaos, the final tag (v0.4.1)

| Work | Hours | Note |
|---|---|---|
| chaos admin surface on the fake provider + tests, breaker toggle | 0.7 | headers cannot reach a provider behind the gateway |
| k6 scenario + the SSE load driver | 0.9 | k6 cannot hang up mid-stream, which is the behaviour under test |
| demo, chaos, reconcile-report scripts + Make targets | 0.9 | the demo's first-run timeout was tiktoken downloading its vocabulary in the container |
| the load matrix run + raw results committed | 0.8 | the normal scenario saturated at RATE=40 and became the capacity finding |
| Tempo screenshots + the GIF (vhs + frame capture + ffmpeg) | 1.2 | both halves record the same real run; speed is the only edit |
| README load section, prior art, measured limitations, changelog, worklog | 1.0 | every number traces to a file in loadtest/results/ |
| **Phase 5 total** | **~5.5** | estimate 16 |

The estimate misses, final: 130 planned, ~42.5 actual. The gap is not padding in the plan; it is
that the plan priced debugging-by-hand and the build here paid mostly in verification instead
(every load-bearing claim got a red-state demonstration, which is cheaper than the debugging it
replaces). Where reality pushed back it was never where the plan expected: the container
runtime, a resolver conflict, an event-loop-blocking hash, a flaky CI probe.

The find of the phase: the gateway's own capacity ceiling is argon2 key verification, ~50ms of
event-loop CPU per request, which saturates one instance near 19 req/s. A key cache would fix
it and weaken revocation; the limitation is documented instead of papered over.
