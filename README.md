# llm-meter

[![CI](https://github.com/iraettae/llm-meter/actions/workflows/ci.yml/badge.svg)](https://github.com/iraettae/llm-meter/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A gateway to OpenAI-compatible LLM providers that answers two questions a plain proxy cannot:
**who burned the budget**, and **what happened while the provider was down**.

> **Scope, stated up front.** Text-only chat completions, streaming or not, a single `choice`,
> no tools, no images, no non-chat endpoints. This is a depth project, not a breadth project. If
> you need routing across many providers with fallbacks, you want
> [LiteLLM](https://github.com/BerriAI/litellm), and the Prior art section below says so honestly.

> **The one file to open first.**
> [`tests/test_stream_cancel.py`](tests/test_stream_cancel.py). A client closes the tab on the
> second chunk while the provider keeps generating. Against a real uvicorn, a real Postgres and
> a real Redis, it checks that the ledger ends up with exactly one `commit`, that the burned
> tokens were charged, and that no upstream connection was left in flight. Delete the
> `anyio.CancelScope(shield=True)` from `StreamRelay.finalize` and the commit count goes to
> zero: the cancellation eats the finalization, and the money quietly disappears.

> **Every decision is written down.** Every architectural choice is recorded in
> [`docs/adr/`](docs/adr/) with the alternatives that were rejected and why. Three of those
> decisions overrule the original plan, because checking it against 2026 reality broke it:
> see [`docs/dependency-audit.md`](docs/dependency-audit.md).

**Status: v0.3.0.** The outbox worker, the reconciler and the shared circuit breaker are in.
What remains is the observability tag: OpenTelemetry traces, the runbook, and the load and
chaos scenarios. Nothing here claims to be production-ready, and every number below was
measured against the fake provider in this repository, not against a real one.

## Why this exists

Five Telegram bots for five different customers talk to an LLM through one shared API key. At
night the provider starts returning 429. The bots go quiet. In the morning the customer writes
"it's broken". The bot logs contain one line about an exception.

How many requests failed? How much money was burned for nothing? Which customer's traffic did it?
There is no answer, because the key is shared and nobody was counting.

A month later the invoice arrives, twice the expected size.

The unit of accounting here is not a request. It is money. That is why this project has an
append-only ledger, two-phase charging, and a `402` that is returned **before** the provider is
called rather than after.

## How it is built

Three processes and one fake internet, all from a single `docker compose up`.

| Process | Job |
|---|---|
| `api` | auth, rate limit, budget reservation, ledger `hold`, provider call, `commit` + `outbox` in one transaction |
| `worker` | drains `outbox`, releases the Redis reservation idempotently, rolls up hourly usage, reconciles drift |
| `fake-upstream` | an OpenAI-compatible provider that lies on command: 429 with `Retry-After`, 503, slow per-token generation, SSE cut in half, missing or wrong `usage` |

Storage split, which is the answer to the main interview question about this project:

- **PostgreSQL is the source of truth.** `api` writes the `commit` row and the `outbox` row in one
  transaction. Postgres stays authoritative even while the worker is dead.
- **Redis is a fast counter that is allowed to be wrong** within a bound we measure and publish.

Between them: an outbox, a reconciler, and a declared CAP compromise. Not a distributed
transaction.

## Design decisions

Every one of these has an ADR with the rejected alternatives.

- [0001](docs/adr/0001-outbox-without-a-queue-framework.md) The outbox **is** the queue.
  `FOR UPDATE SKIP LOCKED` plus a transactional advisory lock, no broker. The planned "ARQ vs
  Celery" ADR died when it turned out ARQ pins `redis-py < 6` and is incompatible with this
  project's own test infrastructure, and that Celery has no native asyncio worker at all.
- [0002](docs/adr/0002-readyz-hard-postgres-soft-redis.md) `/readyz` fails hard on Postgres, soft
  on Redis. A component we explicitly allow to fail must not drop every instance out of the load
  balancer.
- [0003](docs/adr/0003-budget-fail-open-degrade-to-postgres.md) With Redis down, budget enforcement
  degrades **to Postgres** rather than failing open or closed: the ledger already contains the
  in-flight holds, so it stands in for the Redis counter. The first draft of that ADR claimed the
  degraded path was perfectly atomic; it is not, and the ADR now states the bounded overshoot
  plainly.
- [0004](docs/adr/0004-money-representation-pico-usd.md) Money is `pico_usd` (1e-12 USD) as
  `BIGINT`. Not `micro_usd`: one micro_usd buys 357 cached DeepSeek tokens, so rounding per row
  would make short cheap requests free. Cost is an exact product of two integers, never a division.
- [0005](docs/adr/0005-staying-on-httpx.md) `httpx` has had no stable release since 2024-12-06.
  We stay on it deliberately, and the migration trigger is written down in advance.
- [0006](docs/adr/0006-plain-streaming-response.md) A plain `StreamingResponse`, not
  sse-starlette: disconnect detection under uvicorn is identical, we relay bytes verbatim, and
  its keep-alive pings would have to be disabled anyway (`ping=0` does not disable them, it
  floods). What that costs is written down.
- [0007](docs/adr/0007-circuit-breaker-shared-state.md) The circuit breaker's state lives in
  Redis, shared across instances, and the half-open probe is claimed by exactly one of them
  through an atomic Lua operation. A per-process breaker sends one probe per instance and the
  recovery itself knocks the provider back over. Proved with two real gateways in CI, not a
  paragraph.

## Limitations

Written before an interviewer gets to write them for us.

- Per-tenant period budget is capped at **$9,007.19**. Redis Lua compares in IEEE-754 doubles, and
  integers are exact only below 2^53 pico_usd. The ledger stays exact regardless. Raising the cap
  has a known price, see ADR 0004.
- The append-only ledger is enforced by `REVOKE` plus an `ENABLE ALWAYS` trigger. **A superuser
  bypasses both.** This is a guard rail against our own code, not a security boundary.
- While Redis is down, the rate limiter genuinely fails open. A sliding window cannot be rebuilt
  from a ledger: the ledger knows about money, not about frequency.
- There is a window between the Redis reservation and the Postgres `hold`. The process can die
  inside it. This is not fixed by a distributed transaction; it is fixed by the reconciler,
  which returns an abandoned hold to the tenant after **15 minutes** (the abandon cutoff, above
  the longest legitimate stream). The tolerated steady-state drift will be published here as a
  number once it is measured under load, in the observability tag.
- While Redis is down the circuit breaker fails open: a dead provider is hammered exactly as it
  would be with no breaker, because the thing that decides is the component we allow to fail.
- A stream is never retried after the first chunk has been handed to the client.
- `tiktoken` does not know the encoding of current flagship models, so prompt estimates for them
  are marked `heuristic`, not `tokenizer`.

## Quick start

Three commands. `docker compose up` brings up the gateway, Postgres, Redis, and a fake
provider that costs nothing; the gateway runs its migration on start.

```console
$ docker compose up -d

$ docker compose exec api python -m llm_meter.cli create-tenant --name acme --budget-usd 5
tenant:  acme  (…)
budget:  $5.00

API key (shown once, not recoverable):

    lm_…

$ curl http://localhost:8000/v1/chat/completions \
    -H "Authorization: Bearer lm_…" \
    -H "Content-Type: application/json" \
    -d '{"model": "gpt-5.4", "messages": [{"role": "user", "content": "hello"}]}'
{"object":"chat.completion","choices":[{"message":{"role":"assistant", ...}}],"usage":{...}}
```

The default provider is the fake one in this repository, so no request costs money. Point
`LLM_METER_UPSTREAM_BASE_URL` and `LLM_METER_UPSTREAM_API_KEY` at a real OpenAI-compatible
provider to bill against it. `/metrics` exposes Prometheus metrics; `/readyz` reports
readiness (hard Postgres, soft Redis).

The `worker` container is the other half. It drains the outbox to release Redis reservations,
rolls usage up by the hour, reconciles the counters against the ledger every minute, and
sweeps processed rows after two weeks. The `api` deliberately never settles Redis itself: the
outbox row it writes in the same transaction as the ledger commit is the instruction, and the
worker is what carries it out, so a gateway that dies mid-request cannot lose the release.

## Prior art

Not yet: written before the Prior-art tag, and it will not contain the phrase "nothing like
this exists".

## Running the tests

```console
$ make test-unit          # no container runtime needed
$ make test-integration   # spins up real Postgres and Redis via testcontainers
$ make check              # lint + typecheck + the whole suite, what CI runs
```

The load-bearing ones, each red without its fix and each run against real infrastructure:

| Test | Goes red when |
|---|---|
| `test_stream_cancel.py::test_client_disconnect_commits_exactly_once` | the shield is removed from `StreamRelay.finalize` |
| `test_ledger_repository.py::test_ledger_is_append_only` | the `ENABLE ALWAYS` trigger leaves the migration |
| `test_redisops_redis.py::test_settle_twice_releases_once` | `settle.lua` loses its reservation marker |
| `test_money_units.py::test_cost_identity_is_exact` | any float or division enters the money path |
| `test_sse_parser.py::test_utf8_codepoint_split_across_chunks` | chunks are decoded separately instead of incrementally |
| `test_outbox_worker.py::test_worker_killed_midway_drift_converges_to_zero` | the Redis release stops being idempotent (a naked `DECRBY`) |
| `test_reconciler.py::test_single_tick_across_two_instances` | the `pg_try_advisory_xact_lock` leaves the reconciler |
| `test_breaker.py::test_only_one_of_many_instances_sends_the_probe` | the probe claim leaves the Lua script |

## License

MIT, see [LICENSE](LICENSE).
