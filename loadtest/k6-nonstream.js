// Non-stream load for the gateway, driven by k6.
//
// k6 covers ONLY the non-streaming path. SSE is deliberately driven by scripts/sse_load.py
// instead: k6's HTTP client buffers response bodies and has no first-class way to read an
// event stream incrementally or to hang up mid-stream, and a load test that cannot hang up
// mid-stream cannot exercise the one path this project cares most about. That trade-off is
// stated in the README rather than papered over.
//
// Every number this produces is measured against the fake provider in this repository,
// not against a real one. The interesting output is not absolute RPS on one laptop; it is
// the SHAPE: what the error mix and the latency distribution do under each chaos scenario,
// with the breaker on and off.
//
// Usage (see the Makefile):
//   k6 run -e GATEWAY=http://localhost:8000 -e API_KEY=lm_... \
//     -e DURATION=30s -e RATE=50 loadtest/k6-nonstream.js

import http from "k6/http";
import { check } from "k6";
import { Counter } from "k6/metrics";

const statuses = new Counter("gateway_status");

export const options = {
  scenarios: {
    steady: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 50),
      timeUnit: "1s",
      duration: __ENV.DURATION || "30s",
      preAllocatedVUs: 40,
      maxVUs: 200,
    },
  },
  // No latency thresholds on purpose: a chaos run is SUPPOSED to be slow or erroring, and a
  // threshold that fails the run would punish the scenario for doing its job.
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max"],
};

export default function () {
  const res = http.post(
    `${__ENV.GATEWAY || "http://localhost:8000"}/v1/chat/completions`,
    JSON.stringify({
      model: "gpt-5.4",
      messages: [{ role: "user", content: "load test says hello" }],
      max_tokens: 16,
    }),
    {
      headers: {
        Authorization: `Bearer ${__ENV.API_KEY}`,
        "Content-Type": "application/json",
      },
      // The gateway's own upstream read timeout is 60s; waiting longer than that only
      // measures the client, not the gateway.
      timeout: "65s",
    },
  );
  statuses.add(1, { status: String(res.status) });
  check(res, {
    "got a definite answer (2xx/4xx/5xx, not a transport error)": (r) => r.status !== 0,
  });
}
