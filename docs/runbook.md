# Runbook

This file was written before the metrics, not after, and that order is the point. Every metric
and every dashboard panel in this project exists to answer a question that is written down here
first. A metric that answers no question below does not get added; a question below that no
metric answers is a gap, not a nicety.

The questions are the ones an on-call engineer actually asks at 3am, phrased the way they would
phrase them, not the way a metrics catalogue would.

Read the columns as: the question you are asking, what you would see, the exact metric to look
at, and what to do about it.

| Question | Symptom | Metric (PromQL) | Action |
|---|---|---|---|
| **The provider is slow. Where is the time going for this one request?** | Requests taking longer; the latency tail climbs. | `histogram_quantile(0.99, sum by (le,model) (rate(llm_meter_provider_request_duration_seconds_bucket[5m])))`. Click the **exemplar** on the p99 spike: it carries the `trace_id` of the exact slow request, and opens it in Tempo where `budget.reserve`, `provider.call` and `budget.commit` show which phase ate the time. | If `provider.call` dominates the waterfall, the provider is slow, not us. Watch `circuit_state` for that model next. |
| **Clients are getting errors. Which kind, and is it us or the provider?** | Error rate up; support tickets. | `sum by (outcome) (rate(llm_meter_requests_total[5m]))`. The outcome tells you whose fault it is: `provider_error` is upstream; `budget_exceeded` is a tenant out of money (a `402` we return on purpose, before the provider); `rate_limited` is a tenant over their own RPS; `circuit_open` is us shedding load deliberately; `client_disconnect` is a stream the client cut. | Only `provider_error`, and a rising `circuit_open`, point at the provider. The rest are the gateway working as designed. |
| **The provider went down. Are we still hammering its corpse?** | A burst of `provider_error`, then the circuit trips. | `llm_meter_circuit_state{model=~".+"}` reads `open`; `rate(llm_meter_requests_total{outcome="circuit_open"}[1m])` is the load being shed rather than sent. | Nothing to do to the provider: the breaker is protecting it. Watch the state go `half_open` (one probe) then `closed`. If it flaps `open` to `half_open` and back, the provider is not actually well yet. |
| **Redis blinked. Is the gateway degraded, and is the budget still enforced?** | The `X-Gateway-Degraded` response header appears; `/readyz` reports degraded but stays ready. | `llm_meter_gateway_degraded_mode` is `1`. | Budget enforcement has moved to the Postgres degraded path (ADR 0003): stricter and slower, still enforced. The rate limiter genuinely fails open (ADR 0002): a sliding window cannot be rebuilt from a ledger. Restore Redis and the gauge returns to `0`. |
| **Are the Redis budget counters telling the truth?** | A tenant is denied money they appear to have, or allowed past their limit. | `llm_meter_budget_drift_pico_usd`, and its **sign is the diagnosis**: positive means Redis over-counts and is denying money that is there; negative means it under-counts and is letting an overspend through. `rate(llm_meter_reconcile_repairs_total[15m])` climbing means the counters keep needing correction. | The reconciler trues the counters against the ledger every minute. A drift that persists across ticks is a bug, not lag; a drift that appears and clears within a tick is the worker catching up and is normal. |
| **Is the worker keeping up, or is the outbox backing up?** | Reservations not releasing; `reserved` budget stuck high; settlements delayed. | `llm_meter_outbox_pending_rows` is the depth of the unprocessed tail right now. `sum by (outcome) (rate(llm_meter_outbox_rows_total[5m]))` splits throughput into `processed` / `replayed` / `retried` / `dead`. A rising pending gauge with a flat `processed` rate means the worker is stuck, not merely busy. | Check the worker logs. A growing `dead` count is poison rows (a payload the worker cannot parse); they are visible and out of the way, not lost. |
| **Are we estimating cost well, or over-reserving and starving tenants?** | Tenants hit `402` sooner than their actual spend suggests. | Reservation efficiency as two counters, never a stored ratio: `rate(llm_meter_cost_reported_pico_usd_total[1h]) / rate(llm_meter_cost_estimated_pico_usd_total[1h])`. Far below 1 means we reserve much more than we ever charge. | The per-tenant `default_max_tokens` is the reservation ceiling; a client that never sends `max_tokens` reserves the whole thing. Lower it for that tenant, or push clients to send `max_tokens`. |
| **Where did the money settle for THIS request?** (the headline question) | A customer disputes a charge; you need the one request, not an aggregate. | Not a metric: a **trace**. Every log line carries `trace_id` and `span_id`; from a log line or an exemplar, open the trace in Tempo. The worker's `budget.commit` span is **linked** to the request trace (a span link, not a parent, because the settlement outlives the request that caused it), and its `cost.reported` attribute is where the money actually moved. | Read the linked `budget.commit` span. If it is missing, the finalize never ran: cross-check `outbox_pending_rows` and the worker logs. |

## Why traces and not more metrics

The last two questions are why this project has traces at all. "How much did we over-reserve on
average" is a metric. "Where did the money go for request `req_abc`" is a single request out of
millions, and no metric can hold per-request money without becoming a cardinality bomb (see
below). A trace can, because it is stored per request and found by id. The exemplar is the bridge:
it lets a metric spike hand you the id of one request behind it.

## Cardinality: why `tenant_id` is not a label

`tenant_id` is deliberately **not** a Prometheus label on anything. A label ranges over every
value it ever takes, and a tenant label would make the series count grow with the customer base:
one gateway with ten thousand tenants would carry ten thousand copies of every metric. That is the
classic cardinality bomb.

The `model` label is safe because it is bounded: a request with an unknown model is rejected with
a `400` **before** any metric fires, so `model` only ever takes the handful of values in the
priced catalog. The computed series count for this project's whole metric set is in the README as a
number, with the arithmetic, rather than as a reassurance.

Per-customer money does not live in metrics at all: it lives in the `usage_rollup_hourly` table in
Postgres, which is built to be queried by tenant. The link from "a p99 spike on this dashboard" to
"the one request that caused it" is the exemplar's `trace_id`, not a tenant label.
