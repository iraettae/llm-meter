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

**Status: v0.4.1, final.** The project is complete: the money path, streaming with mid-stream
disconnects, the outbox worker and reconciler, a shared circuit breaker, runbook-first
observability, and the load and chaos runs below. Nothing here claims to be production-ready,
and every number in this file was measured against the fake provider in this repository on one
laptop, not against a real provider or real hardware.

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

## Observability

Built from questions, not from a list of exporters. The questions live in
[`docs/runbook.md`](docs/runbook.md): symptom, the exact metric, the action. Every metric and
every Grafana panel exists to answer a row there, and there is no panel that answers no written
question.

**Traces answer the two questions a metric cannot.** "Where did the time go for this request"
and "where did the money settle for this request" are about one request out of millions, and no
metric holds per-request detail without becoming a cardinality bomb. So there are manual spans,
`budget.reserve`, `provider.call` and `budget.commit`, carrying the attributes auto-instrumentation
cannot know (tenant, model, estimated and reported cost, degraded). The settlement runs in the
worker, in another process, after the request returned, so its `budget.commit` span **links** back
to the request trace rather than parenting to it: a parent would lie about lifetime. The link
crosses the process boundary as a `traceparent` serialised into the outbox row. `tests/test_trace_link.py`
proves it and goes red, a trace orphan, the moment that serialisation is removed.

**Exemplars are the bridge.** The `provider.call` span's trace id is attached as an exemplar on
the latency histogram, so a p99 spike on the dashboard hands you the `trace_id` of the exact slow
request and Grafana opens it in Tempo. This needs the `/metrics` endpoint to serve OpenMetrics
(exemplars exist in no other exposition), which it now negotiates.

**Cardinality is counted, not asserted.** `tenant_id` is deliberately not a label on anything: a
tenant label makes the series count grow with the customer base. The `model` label is safe
because an unknown model is a `400` before any metric fires, so it only ever takes the catalog's
values. The whole metric set is a fixed **108 active series**, and that number is not a claim to
take on trust: `make series` recomputes it from the real registry, exercising every label
combination the code can produce.

| Metric | Series |
|---|---:|
| `requests_total` (10 outcomes) | 10 |
| `cost_estimated_pico_usd_total` (5 models) | 5 |
| `cost_reported_pico_usd_total` (5 models) | 5 |
| `provider_request_duration_seconds` (histogram, 5 models x 13) | 65 |
| `circuit_state` (5 models x 3 states) | 15 |
| `outbox_rows_total` (4 outcomes) | 4 |
| `gateway_degraded_mode`, `budget_drift_pico_usd`, `reconcile_repairs_total`, `outbox_pending_rows` | 4 |
| **Total** | **108** |

It grows by 18 series per model added to the catalog and by 1 per new outcome, also printed by
`make series`. A test fails if a new error outcome appears without the count catching up, so the
number cannot quietly go stale. Per-customer money
lives in the `usage_rollup_hourly` Postgres table instead, queried by tenant. If per-tenant metrics
were ever needed they would be shaped top-N-plus-`other`, never the raw id.

The backend is `docker compose up`: an OpenTelemetry collector, Tempo, Prometheus and Grafana, all
provisioned from yaml and json in git. Grafana is at `localhost:3000`.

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
  the longest legitimate stream). Measured over the full load matrix (4397 settled requests,
  including 273 mid-stream disconnects): worst steady-state drift **$0.000000**. The declared
  tolerance is therefore: transient drift only while the worker drains, self-clearing within
  **one reconciler tick (60s)**; any nonzero drift that survives a tick is an incident, not a
  tolerance.
- One api instance sustains about **19 req/s**, ceilinged by argon2 API-key verification
  (~50ms CPU per request, serialised on the event loop). Scaling is horizontal instances or a
  key cache; a key cache weakens revocation, so it is not done here.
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

## Load and chaos

![make demo, then make chaos, against the live dashboard](docs/images/demo.gif)

One real run, terminal and dashboard side by side, about two minutes compressed to twenty
seconds (speed is the only edit). The provider is killed with `make chaos SCENARIO=upstream-503`;
the breaker trips; the p99 panel drops while the outcomes panel right next to it shows the same
requests being refused locally as `circuit_open`. That juxtaposition is deliberate: **fast-fail
lowers latency by refusing work, so the latency drop and the refusal count belong on one
screen.** Requests are answered fast AND the provider is spared, but a provider that recovered
mid-cooldown would still be refused until the next probe: latency is bought with availability,
and the breaker is a trade-off, not a win. The circuit panel shows `open` and the `half_open`
probes; budget drift stays at zero throughout; the run ends with `make reconcile-report`.

The trace the exemplars jump to, and the linked settlement from the worker:

![a request trace in Tempo: budget.reserve, the ledger writes, provider.call](docs/images/tempo-trace.png)

![the worker's budget.commit, its own trace, linked back to the request](docs/images/tempo-linked-commit.png)

### The load numbers, and what they cost to believe

`make load` runs four scenarios (healthy, slow provider, provider 429s, clients cutting
streams), each with the breaker on and off; the raw output of every run is committed under
[`loadtest/results/`](loadtest/results/), so every number below can be traced to its file.
k6 drives the non-streaming path. **SSE is driven by
[`scripts/sse_load.py`](scripts/sse_load.py) instead, because k6's HTTP client buffers bodies
and cannot hang up mid-stream on purpose**, and hanging up mid-stream is the exact behaviour
this project's headline guarantee is about.

Measured on a laptop, one api instance in a VM, against the fake provider. The absolute
numbers are meaningless outside this repository; the shape is the story.

- **Sustained capacity is about 19 requests/s on one instance**, and the ceiling is argon2:
  every request verifies its API key at ~50ms of CPU, which serialises on one event loop. The
  k6 runs at 40 req/s oversubscribe it and queue (p50 climbs to seconds); at 12 req/s the
  gateway answers at **p50 = 62ms** (`normal-at-capacity-rate12-k6.txt`). Scaling past this is
  horizontal (more instances behind one Redis, which the breaker and budget already share) or
  an API-key cache, and a key cache weakens revocation; neither is done here, and that is a
  choice, not an accident.
- **Provider 429s, breaker on vs off:** 25.4 vs 14.8 answered req/s, p50 3.8s vs 11.0s under
  the same oversubscribed arrival rate. Fast local refusals drain the queue that provider
  round trips build.
- **Streams:** 363 completed streams in 20s at concurrency 8, time-to-first-chunk p50 244ms.
  In the cut scenario **273 streams were all hung up two chunks in, and every one of them
  settled**: the reconcile report after the whole matrix shows worst drift **$0.000000** across
  every tenant, with one tenant still holding $0.004568 reserved because the worker was
  mid-drain when the report ran, which is lag, not loss
  ([`reconcile-report.txt`](loadtest/results/reconcile-report.txt)).
- **Money over the matrix:** 4397 settled requests, $1.236612 charged against $1.790682
  reserved, reservation efficiency 69.1% at `max_tokens=16`. The efficiency number is why
  `default_max_tokens` is a per-tenant knob: the reserve is the whole output budget, and a
  tenant needs that much headroom under their cap to be admitted.

`make chaos SCENARIO=...` switches the provider failure by hand (`upstream-429`,
`upstream-503`, `slow-provider`, `slow-stream`, `stream-cut`, `reset`), and `make demo` is the
two-minute tour: tenant, traffic, a cut stream, and the ledger rows to show for it.

## Prior art

Plenty like this exists, and choosing this project anyway was the point: it is a depth
exercise, not a market gap.

- [LiteLLM](https://github.com/BerriAI/litellm) is the production answer if you need routing
  across a hundred providers with fallbacks, virtual keys and a spend dashboard. It is breadth;
  this is one path, instrumented to the pico-dollar. If you are choosing a tool rather than
  reading code, choose LiteLLM.
- API gateways with LLM plugins (Kong AI Gateway, Envoy AI Gateway) solve rate limiting and
  token quotas at the proxy layer, but their unit of account is the request or the token, not
  reserved-then-settled money with an append-only audit trail.
- Usage-metering services (OpenMeter, Lago) do the billing half without the enforcement half:
  they meter what happened, they do not return a `402` before the provider is called.

What this repository adds over all three is the thing interviews ask about: the two-phase
money path (reserve, hold, settle) across two storages with a declared CAP compromise, the
mid-stream disconnect guarantee proven against a real server, and settlement in another
process linked back to the request's trace.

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
