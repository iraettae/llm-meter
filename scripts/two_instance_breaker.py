"""End-to-end proof that a shared circuit breaker probes from exactly one instance.

Run against the two-instance stack (docker-compose.breaker.yml). Two real gateway processes,
one Redis, one fake provider that has been told to fail. The script:

  1. tells the provider to return 503 and resets its hit counter,
  2. sends enough requests, split across both gateways, to trip the breaker,
  3. confirms both gateways now refuse locally (the breaker state is shared, not per-process),
  4. waits out the cooldown,
  5. fires a burst across both gateways at once, and
  6. asserts the provider was hit exactly once in that burst: one probe, not one per instance.

The last assertion is the whole point. A per-process breaker would send one probe from each
gateway, and a recovering provider would be hit by the recovery itself. Because the claim is
an atomic operation in Redis, exactly one burst request is let through as the half-open probe
and the rest are refused before they reach the provider.

Exit code 0 on success, 1 on a failed assertion, so CI reads it directly.
"""

import asyncio
import sys

import httpx

GATEWAYS = ("http://localhost:8000", "http://localhost:8001")
PROVIDER_ADMIN = "http://localhost:9000"
MODEL = "gpt-5.4"
FAILURE_THRESHOLD = 3  # must match docker-compose.breaker.yml
COOLDOWN_SECONDS = 3  # must match docker-compose.breaker.yml
BURST = 24


async def _provider_hits(client: httpx.AsyncClient) -> int:
    response = await client.get(f"{PROVIDER_ADMIN}/admin/stats")
    response.raise_for_status()
    return int(response.json()["hits"])


async def _complete(client: httpx.AsyncClient, gateway: str, api_key: str) -> int:
    """One completion request. Returns the gateway's status code, never raises on a 4xx/5xx:
    the failures ARE the test."""
    try:
        response = await client.post(
            f"{gateway}/v1/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json={"model": MODEL, "messages": [{"role": "user", "content": "hi"}], "max_tokens": 4},
        )
    except httpx.HTTPError:
        return 0
    return response.status_code


async def main(api_key: str) -> int:
    async with httpx.AsyncClient(timeout=15) as client:
        # (1) Make the provider fail, and zero its counter.
        set_failure = await client.post(f"{PROVIDER_ADMIN}/admin/failure", json={"status": 503})
        set_failure.raise_for_status()

        # (2) Trip the breaker. A couple past the threshold, alternating gateways, so the trip
        # itself does not depend on which instance sees the deciding failure.
        for i in range(FAILURE_THRESHOLD + 2):
            await _complete(client, GATEWAYS[i % 2], api_key)

        # (3) Both gateways must now refuse WITHOUT calling the provider: 503 with the circuit
        # code, which is the shared state doing its job.
        refusals = await asyncio.gather(*(_complete(client, g, api_key) for g in GATEWAYS))
        if not all(code == 503 for code in refusals):
            print(f"FAIL: expected both gateways to refuse, got {refusals}", file=sys.stderr)
            return 1

        hits_before = await _provider_hits(client)

        # (4) Wait out the cooldown, then a hair more so the burst is unambiguously past it.
        await asyncio.sleep(COOLDOWN_SECONDS + 1)

        # (5) Fire everything at once, spread across both gateways.
        burst = await asyncio.gather(
            *(_complete(client, GATEWAYS[i % 2], api_key) for i in range(BURST))
        )

        hits_after = await _provider_hits(client)
        probes = hits_after - hits_before

        # (6) Exactly one probe reached the provider, from one of the two instances.
        allowed_through = sum(1 for code in burst if code != 503)
        print(
            f"burst statuses: {sorted(set(burst))}  "
            f"provider hits during burst: {probes}  gateway let through: {allowed_through}"
        )
        if probes != 1:
            print(
                f"FAIL: expected exactly one probe to reach the provider, got {probes}",
                file=sys.stderr,
            )
            return 1

        print("OK: one probe across two instances")
        return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: two_instance_breaker.py <api_key>", file=sys.stderr)
        raise SystemExit(2)
    raise SystemExit(asyncio.run(main(sys.argv[1])))
