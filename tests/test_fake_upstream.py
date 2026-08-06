"""The fake provider, exercised through an in-process ASGI transport.

The non-stream path and all header-driven failure modes are testable offline this way. The SSE
path is exercised here for content and terminator shape, but its cancellation behaviour under a
real client disconnect belongs to stage 2 and a real uvicorn server (see docs/notes).
"""

import json
from collections.abc import AsyncIterator

import httpx
import pytest

from fake_upstream.app import create_app

# Async tests and fixtures run under pytest-asyncio's auto mode (see pyproject), the same as
# the rest of the suite. No anyio marker, to keep a single async plugin in play.


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://fake") as c:
        yield c


def _body(model: str = "gpt-5.4", **extra: object) -> dict[str, object]:
    return {"model": model, "messages": [{"role": "user", "content": "one two three"}], **extra}


async def test_happy_path_returns_openai_shaped_completion(client: httpx.AsyncClient) -> None:
    resp = await client.post("/v1/chat/completions", json=_body(max_tokens=5))
    assert resp.status_code == 200
    data = resp.json()
    assert data["object"] == "chat.completion"
    assert data["choices"][0]["message"]["role"] == "assistant"
    assert data["choices"][0]["finish_reason"] == "stop"
    usage = data["usage"]
    assert usage["prompt_tokens"] == 3  # "one two three"
    assert usage["completion_tokens"] == 5
    assert usage["total_tokens"] == 8
    assert usage["prompt_tokens_details"]["cached_tokens"] == 0


async def test_status_injection_returns_429_with_retry_after(client: httpx.AsyncClient) -> None:
    resp = await client.post(
        "/v1/chat/completions",
        json=_body(),
        headers={"x-fake-status": "429", "x-fake-retry-after": "7"},
    )
    assert resp.status_code == 429
    assert resp.headers["retry-after"] == "7"
    assert resp.json()["error"]["code"] == 429


async def test_status_injection_503(client: httpx.AsyncClient) -> None:
    resp = await client.post("/v1/chat/completions", json=_body(), headers={"x-fake-status": "503"})
    assert resp.status_code == 503


async def test_usage_omit_drops_the_field_entirely(client: httpx.AsyncClient) -> None:
    resp = await client.post("/v1/chat/completions", json=_body(), headers={"x-fake-usage": "omit"})
    assert resp.status_code == 200
    assert "usage" not in resp.json()


async def test_usage_garbage_is_present_but_nonsense(client: httpx.AsyncClient) -> None:
    resp = await client.post(
        "/v1/chat/completions", json=_body(), headers={"x-fake-usage": "garbage"}
    )
    data = resp.json()
    assert data["usage"]["prompt_tokens"] == "lots"
    assert data["usage"]["total_tokens"] == -1


async def test_malformed_control_header_is_400_not_500(client: httpx.AsyncClient) -> None:
    """The fake must not crash on its own control surface."""
    resp = await client.post(
        "/v1/chat/completions", json=_body(), headers={"x-fake-status": "not-a-number"}
    )
    assert resp.status_code == 400
    assert "x-fake-status" in resp.json()["error"]["message"]


async def test_unknown_usage_mode_is_rejected(client: httpx.AsyncClient) -> None:
    resp = await client.post(
        "/v1/chat/completions", json=_body(), headers={"x-fake-usage": "banana"}
    )
    assert resp.status_code == 400


async def test_max_completion_tokens_wins_over_max_tokens(client: httpx.AsyncClient) -> None:
    resp = await client.post(
        "/v1/chat/completions", json=_body(max_tokens=99, max_completion_tokens=4)
    )
    assert resp.json()["usage"]["completion_tokens"] == 4


async def test_output_is_deterministic(client: httpx.AsyncClient) -> None:
    a = await client.post("/v1/chat/completions", json=_body(max_tokens=10))
    b = await client.post("/v1/chat/completions", json=_body(max_tokens=10))
    assert (
        a.json()["choices"][0]["message"]["content"] == b.json()["choices"][0]["message"]["content"]
    )


async def test_stream_emits_chunks_and_done_terminator(client: httpx.AsyncClient) -> None:
    resp = await client.post(
        "/v1/chat/completions",
        json=_body(max_tokens=3, stream=True, stream_options={"include_usage": True}),
    )
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")

    lines = [line for line in resp.text.splitlines() if line.startswith("data: ")]
    assert lines[-1] == "data: [DONE]"

    payloads = [json.loads(line.removeprefix("data: ")) for line in lines[:-1]]
    content_chunks = [p for p in payloads if p.get("choices") and p["choices"][0]["delta"]]
    assert len(content_chunks) == 3
    usage_chunks = [p for p in payloads if p.get("usage")]
    assert len(usage_chunks) == 1
    assert usage_chunks[0]["usage"]["completion_tokens"] == 3


async def test_stream_cut_after_tokens_has_no_done(client: httpx.AsyncClient) -> None:
    """A mid-stream cut ends without [DONE], the case stage 2's finalization must handle."""
    resp = await client.post(
        "/v1/chat/completions",
        json=_body(max_tokens=10, stream=True),
        headers={"x-fake-cut-after-tokens": "2"},
    )
    lines = [line for line in resp.text.splitlines() if line.startswith("data: ")]
    assert "data: [DONE]" not in lines
    content_chunks = [
        json.loads(line.removeprefix("data: "))
        for line in lines
        if json.loads(line.removeprefix("data: ")).get("choices")
        and json.loads(line.removeprefix("data: "))["choices"][0].get("delta")
    ]
    assert len(content_chunks) == 2


async def test_stream_drop_final_usage_still_terminates(client: httpx.AsyncClient) -> None:
    resp = await client.post(
        "/v1/chat/completions",
        json=_body(max_tokens=3, stream=True, stream_options={"include_usage": True}),
        headers={"x-fake-drop-final-usage": "true"},
    )
    lines = [line for line in resp.text.splitlines() if line.startswith("data: ")]
    assert lines[-1] == "data: [DONE]"
    payloads = [json.loads(line.removeprefix("data: ")) for line in lines[:-1]]
    assert not any(p.get("usage") for p in payloads)


async def test_health(client: httpx.AsyncClient) -> None:
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


async def test_admin_default_failure_applies_without_a_header(client: httpx.AsyncClient) -> None:
    """The control surface the gateway needs: it does not forward client headers upstream, so
    a failure has to be settable out of band. Setting it makes every completion fail."""
    set_resp = await client.post("/admin/failure", json={"status": 503})
    assert set_resp.status_code == 200

    resp = await client.post("/v1/chat/completions", json=_body())
    assert resp.status_code == 503


async def test_admin_counts_every_request_that_reached_the_provider(
    client: httpx.AsyncClient,
) -> None:
    """The hit counter counts arrivals, not successes: an injected 503 still means a request
    reached the provider and would have cost a real connection, which is what the breaker
    job measures."""
    await client.post("/admin/failure", json={"status": 503})  # also zeroes the counter

    for _ in range(3):
        await client.post("/v1/chat/completions", json=_body())

    stats = (await client.get("/admin/stats")).json()
    assert stats["hits"] == 3
    assert stats["default_status"] == 503


async def test_a_per_request_header_still_overrides_the_admin_default(
    client: httpx.AsyncClient,
) -> None:
    """The header-driven tests must keep working with a default set: a request that asks for a
    specific status gets it, default or no default."""
    await client.post("/admin/failure", json={"status": 503})

    resp = await client.post("/v1/chat/completions", json=_body(), headers={"x-fake-status": "429"})
    assert resp.status_code == 429


async def test_setting_the_default_back_to_200_restores_success(
    client: httpx.AsyncClient,
) -> None:
    await client.post("/admin/failure", json={"status": 503})
    assert (await client.post("/v1/chat/completions", json=_body())).status_code == 503

    await client.post("/admin/failure", json={"status": 200})
    assert (await client.post("/v1/chat/completions", json=_body())).status_code == 200


async def test_admin_can_slow_generation_and_cut_streams(client: httpx.AsyncClient) -> None:
    """The chaos scenarios that matter for streams (slow provider, mid-stream cut) must be
    reachable through the admin surface, because behind the gateway there are no headers."""
    await client.post(
        "/admin/failure", json={"status": 200, "token_latency_ms": 1, "cut_after_tokens": 3}
    )

    body = b""
    async with client.stream(
        "POST", "/v1/chat/completions", json=_body(max_tokens=20, stream=True)
    ) as resp:
        assert resp.status_code == 200
        async for chunk in resp.aiter_bytes():
            body += chunk

    # Cut after 3 tokens: no [DONE] terminator, and far fewer chunks than requested.
    assert b"[DONE]" not in body
    assert body.count(b"data:") <= 3

    # Reset restores healthy behaviour, including the terminator.
    await client.post("/admin/failure", json={"status": 200})
    body = b""
    async with client.stream(
        "POST", "/v1/chat/completions", json=_body(max_tokens=4, stream=True)
    ) as resp:
        async for chunk in resp.aiter_bytes():
            body += chunk
    assert b"[DONE]" in body
