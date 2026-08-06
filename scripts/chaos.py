"""`make chaos SCENARIO=...`: put the fake provider into a named failure mode.

Chaos here is not random: each scenario is one deterministic, reproducible provider failure,
switched on through the fake provider's admin surface (headers cannot be used because the
gateway does not forward them upstream). The scenarios are exactly the ones the runbook and
the load story cover, so the demo and the docs cannot drift apart:

  upstream-429    the provider rate-limits everything, with a Retry-After
  upstream-503    the provider is down hard
  slow-provider   every response takes two extra seconds (the latency tail scenario)
  slow-stream     tokens dribble out at 200ms each (what a p99 stream looks like)
  stream-cut      every stream is cut by the provider after 3 tokens, no [DONE]
  reset           back to a healthy provider

Watch the effect in Grafana (localhost:3000): outcomes flip on the requests panel, the
circuit opens on 503, exemplars land on the latency spike.
"""

import argparse
import json
import sys
import urllib.request

SCENARIOS: dict[str, dict[str, object]] = {
    "upstream-429": {"status": 429, "retry_after": "7"},
    "upstream-503": {"status": 503},
    "slow-provider": {"status": 200, "latency_ms": 2000},
    "slow-stream": {"status": 200, "token_latency_ms": 200},
    "stream-cut": {"status": 200, "cut_after_tokens": 3},
    "reset": {"status": 200},
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=sorted(SCENARIOS))
    parser.add_argument("--admin", default="http://localhost:9000")
    args = parser.parse_args()

    if not args.admin.startswith(("http://", "https://")):
        raise SystemExit(f"--admin must be an http(s) url, got {args.admin!r}")

    payload = json.dumps(SCENARIOS[args.scenario]).encode()
    request = urllib.request.Request(  # noqa: S310 - scheme validated above
        f"{args.admin}/admin/failure",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310
            body = json.load(response)
    except OSError as exc:
        print(f"could not reach the fake provider at {args.admin}: {exc}", file=sys.stderr)
        print("is the stack up? docker compose up -d", file=sys.stderr)
        raise SystemExit(1) from exc

    print(f"chaos: {args.scenario} -> {SCENARIOS[args.scenario]}")
    print(f"provider acknowledged, hit counter reset: {body}")
    if args.scenario != "reset":
        print("undo with: make chaos SCENARIO=reset")


if __name__ == "__main__":
    main()
