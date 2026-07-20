"""The httpx upstream client, driven against fake-upstream through an ASGI transport.

Fully offline: real HTTP request/response semantics, no network and no container. This is
where the client's contract is proved: it extracts well-typed usage, rejects mistyped usage,
turns every provider failure into a returned result rather than an exception, and joins the
base URL without eating the /v1 prefix.
"""

from collections.abc import AsyncIterator

import httpx
import pytest

from fake_upstream.app import create_app
from llm_meter.gateway.upstream import HttpxUpstream


@pytest.fixture
async def upstream() -> AsyncIterator[HttpxUpstream]:
    transport = httpx.ASGITransport(app=create_app())
    # base_url carries the /v1 prefix and a trailing slash, exactly like the real one.
    async with httpx.AsyncClient(transport=transport, base_url="http://fake/v1/") as client:
        yield HttpxUpstream(client)


def _messages() -> list[dict[str, object]]:
    return [{"role": "user", "content": "one two three"}]


async def test_happy_path_extracts_reported_usage(upstream: HttpxUpstream) -> None:
    result = await upstream.complete(model="gpt-5.4", messages=_messages(), max_tokens=5)
    assert result.status_code == 200
    assert result.ok
    assert result.reported_usage
    assert result.prompt_tokens == 3  # "one two three"
    assert result.completion_tokens == 5
    assert result.cached_tokens == 0


async def test_base_url_join_keeps_the_v1_prefix(upstream: HttpxUpstream) -> None:
    """If the join dropped /v1 the fake would 404. A green happy path already proves the
    path resolved; this asserts the status explicitly so the failure mode has a name."""
    result = await upstream.complete(model="gpt-5.4", messages=_messages(), max_tokens=1)
    assert result.status_code != 404


async def test_provider_429_is_a_returned_result_not_an_exception(
    upstream: HttpxUpstream,
) -> None:
    upstream._client.headers["x-fake-status"] = "429"
    result = await upstream.complete(model="gpt-5.4", messages=_messages(), max_tokens=5)
    assert result.status_code == 429
    assert not result.ok
    assert not result.reported_usage


async def test_omitted_usage_reports_none(upstream: HttpxUpstream) -> None:
    upstream._client.headers["x-fake-usage"] = "omit"
    result = await upstream.complete(model="gpt-5.4", messages=_messages(), max_tokens=5)
    assert result.status_code == 200
    assert not result.reported_usage
    assert result.prompt_tokens is None


async def test_garbage_usage_is_treated_as_no_usage(upstream: HttpxUpstream) -> None:
    """The fake's garbage mode returns prompt_tokens='lots'. A string is not a token count."""
    upstream._client.headers["x-fake-usage"] = "garbage"
    result = await upstream.complete(model="gpt-5.4", messages=_messages(), max_tokens=5)
    assert result.status_code == 200
    assert not result.reported_usage
    assert result.prompt_tokens is None
    assert result.completion_tokens is None


async def test_timeout_maps_to_a_returned_504() -> None:
    """A transport that always times out must not raise past the client."""

    async def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("boom", request=request)

    transport = httpx.MockTransport(timeout_handler)
    async with httpx.AsyncClient(transport=transport, base_url="http://fake/v1/") as client:
        result = await HttpxUpstream(client).complete(
            model="gpt-5.4", messages=_messages(), max_tokens=5
        )
    assert result.status_code == 504
    assert not result.ok


async def test_transport_error_maps_to_a_returned_502() -> None:
    async def broken_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    transport = httpx.MockTransport(broken_handler)
    async with httpx.AsyncClient(transport=transport, base_url="http://fake/v1/") as client:
        result = await HttpxUpstream(client).complete(
            model="gpt-5.4", messages=_messages(), max_tokens=5
        )
    assert result.status_code == 502


async def test_non_json_body_becomes_an_error_dict() -> None:
    async def html_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, text="<html>bad gateway</html>")

    transport = httpx.MockTransport(html_handler)
    async with httpx.AsyncClient(transport=transport, base_url="http://fake/v1/") as client:
        result = await HttpxUpstream(client).complete(
            model="gpt-5.4", messages=_messages(), max_tokens=5
        )
    assert result.status_code == 502
    assert "error" in result.body


async def test_cached_tokens_are_clamped_to_prompt() -> None:
    """A provider claiming more cached than prompt tokens is not trusted on cached."""

    async def liar(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "hi"}}],
                "usage": {
                    "prompt_tokens": 10,
                    "completion_tokens": 5,
                    "prompt_tokens_details": {"cached_tokens": 9999},
                },
            },
        )

    transport = httpx.MockTransport(liar)
    async with httpx.AsyncClient(transport=transport, base_url="http://fake/v1/") as client:
        result = await HttpxUpstream(client).complete(
            model="gpt-5.4", messages=_messages(), max_tokens=5
        )
    assert result.prompt_tokens == 10
    assert result.cached_tokens == 10  # clamped, not 9999
