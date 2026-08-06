"""SSE load driver: the half of the load story k6 cannot tell.

k6 drives the non-streaming path (loadtest/k6-nonstream.js). It is not used for SSE because
its HTTP client buffers bodies and has no first-class way to read an event stream chunk by
chunk, and, decisively, no way to hang up mid-stream on purpose. Hanging up mid-stream is the
exact behaviour this project's headline guarantee is about (the money still lands), so the SSE
load driver has to be able to do it. This one can: `--cut-after N` reads N chunks per request
and then drops the connection, exactly like a user closing the tab.

Concurrency is a fixed pool of workers issuing requests back to back for a duration. Output is
one summary block, plus per-status counts, written to stdout; the Makefile tees it into
loadtest/results/. Every number is measured against the fake provider in this repository, not
against a real one.
"""

import argparse
import asyncio
import statistics
import sys
import time
from dataclasses import dataclass, field

import httpx


@dataclass
class Results:
    statuses: dict[int, int] = field(default_factory=dict)
    chunks_received: int = 0
    cut_streams: int = 0
    completed_streams: int = 0
    transport_errors: int = 0
    latencies_first_chunk_ms: list[float] = field(default_factory=list)

    def record_status(self, status: int) -> None:
        self.statuses[status] = self.statuses.get(status, 0) + 1


async def _one_stream(
    client: httpx.AsyncClient, args: argparse.Namespace, results: Results
) -> None:
    started = time.perf_counter()
    try:
        async with client.stream(
            "POST",
            f"{args.gateway}/v1/chat/completions",
            headers={"Authorization": f"Bearer {args.api_key}"},
            json={
                "model": args.model,
                "messages": [{"role": "user", "content": "stream load says hello"}],
                "max_tokens": args.max_tokens,
                "stream": True,
            },
        ) as response:
            results.record_status(response.status_code)
            if response.status_code != 200:
                # Drain the error body so the connection is reusable.
                await response.aread()
                return
            first = True
            received = 0
            async for _chunk in response.aiter_bytes():
                if first:
                    results.latencies_first_chunk_ms.append((time.perf_counter() - started) * 1000)
                    first = False
                received += 1
                results.chunks_received += 1
                if args.cut_after and received >= args.cut_after:
                    results.cut_streams += 1
                    return  # leaving the block hangs up on the gateway mid-stream
            results.completed_streams += 1
    except httpx.HTTPError:
        results.transport_errors += 1


async def _worker(
    client: httpx.AsyncClient, args: argparse.Namespace, results: Results, deadline: float
) -> None:
    while time.monotonic() < deadline:
        await _one_stream(client, args, results)


async def run(args: argparse.Namespace) -> Results:
    results = Results()
    deadline = time.monotonic() + args.duration
    limits = httpx.Limits(max_connections=args.concurrency * 2)
    async with httpx.AsyncClient(timeout=65, limits=limits) as client:
        await asyncio.gather(
            *(_worker(client, args, results, deadline) for _ in range(args.concurrency))
        )
    return results


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, round(pct / 100 * (len(ordered) - 1)))
    return ordered[index]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", default="http://localhost:8000")
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--model", default="gpt-5.4")
    parser.add_argument("--max-tokens", type=int, default=32)
    parser.add_argument("--duration", type=float, default=30.0, help="seconds")
    parser.add_argument("--concurrency", type=int, default=8, help="parallel streams")
    parser.add_argument(
        "--cut-after",
        type=int,
        default=0,
        help="hang up after N chunks per stream; 0 reads every stream to the end",
    )
    args = parser.parse_args()

    results = asyncio.run(run(args))

    total = sum(results.statuses.values()) + results.transport_errors
    print("sse_load summary (fake-upstream in this repository, not a real provider)")
    print(f"  duration={args.duration}s concurrency={args.concurrency} cut_after={args.cut_after}")
    print(f"  requests: {total}  transport_errors: {results.transport_errors}")
    for status in sorted(results.statuses):
        print(f"  status {status}: {results.statuses[status]}")
    print(
        f"  streams: completed={results.completed_streams} cut={results.cut_streams} "
        f"chunks_total={results.chunks_received}"
    )
    if results.latencies_first_chunk_ms:
        lat = results.latencies_first_chunk_ms
        print(
            "  time-to-first-chunk ms: "
            f"p50={_percentile(lat, 50):.0f} p95={_percentile(lat, 95):.0f} "
            f"p99={_percentile(lat, 99):.0f} max={max(lat):.0f} mean={statistics.mean(lat):.0f}"
        )
    if total == 0:
        print("  NOTHING RAN: check the gateway url and the api key", file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
