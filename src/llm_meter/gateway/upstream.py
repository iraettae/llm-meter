"""The provider client: the concrete UpstreamPort over httpx.

Phased timeouts, not one total timeout, because "the request was slow" and "the connection
never opened" are different incidents and the metrics must be able to tell them apart. A
provider that is down, slow, or lying is a normal condition here, so every failure becomes a
returned UpstreamResult with a status code, never an exception that escapes: the pipeline
treats a non-2xx result as a provider failure, releases the reservation, and charges zero.

Usage is trusted only when it is well-typed. A provider that returns usage with a string where
an int belongs (the fake's `garbage` mode, and a real possibility) is treated as "no usage
reported", so the pipeline falls back to its own count rather than writing nonsense to the
ledger.
"""

import httpx

from llm_meter.config import Settings
from llm_meter.gateway.ports import UpstreamResult

__all__ = ["HttpxUpstream", "build_upstream_client"]

# Timeout/transport failures map to these, so the client never raises at the pipeline.
_TIMEOUT_STATUS = 504
_TRANSPORT_STATUS = 502


def build_upstream_client(settings: Settings) -> httpx.AsyncClient:
    """The production client, with phased timeouts and a bounded pool.

    base_url is normalised to end in "/" so a relative POST keeps the "/v1" prefix: httpx
    resolves "chat/completions" against "http://host/v1/" as "http://host/v1/chat/completions",
    but against "http://host/v1" (no slash) it would drop the "/v1". A one-character bug with
    a very confusing symptom, pinned by a test.
    """
    base_url = settings.upstream_base_url
    if not base_url.endswith("/"):
        base_url += "/"
    return httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(
            connect=settings.upstream_timeout_connect,
            read=settings.upstream_timeout_read,
            write=settings.upstream_timeout_write,
            pool=settings.upstream_timeout_pool,
        ),
        limits=httpx.Limits(max_connections=settings.upstream_max_connections),
        headers={"Authorization": f"Bearer {settings.upstream_api_key.get_secret_value()}"},
    )


class HttpxUpstream:
    """Implements UpstreamPort. The client is injected so tests drive it through an
    in-process ASGI transport against fake-upstream, with real HTTP semantics and no network.
    """

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def complete(
        self, *, model: str, messages: list[dict[str, object]], max_tokens: int
    ) -> UpstreamResult:
        payload = {
            "model": model,
            "messages": messages,
            "max_tokens": max_tokens,
            "stream": False,
        }
        try:
            response = await self._client.post("chat/completions", json=payload)
        except httpx.TimeoutException as exc:
            return _failure(_TIMEOUT_STATUS, f"upstream timed out: {exc!s}")
        except httpx.HTTPError as exc:
            return _failure(_TRANSPORT_STATUS, f"upstream transport error: {exc!s}")

        body = _safe_json(response)
        prompt, completion, cached = _extract_usage(body)
        return UpstreamResult(
            status_code=response.status_code,
            body=body,
            prompt_tokens=prompt,
            completion_tokens=completion,
            cached_tokens=cached,
        )


def _failure(status: int, message: str) -> UpstreamResult:
    return UpstreamResult(
        status_code=status,
        body={"error": {"message": message}},
        prompt_tokens=None,
        completion_tokens=None,
        cached_tokens=0,
    )


def _safe_json(response: httpx.Response) -> dict[str, object]:
    try:
        parsed = response.json()
    except ValueError:
        return {"error": {"message": response.text[:500]}}
    if not isinstance(parsed, dict):
        return {"error": {"message": "upstream returned a non-object body"}}
    return parsed


def _extract_usage(body: dict[str, object]) -> tuple[int | None, int | None, int]:
    """Pull well-typed usage, or report none. A field of the wrong type is not usage."""
    usage = body.get("usage")
    if not isinstance(usage, dict):
        return None, None, 0

    prompt = _as_nonneg_int(usage.get("prompt_tokens"))
    completion = _as_nonneg_int(usage.get("completion_tokens"))

    cached = 0
    details = usage.get("prompt_tokens_details")
    if isinstance(details, dict):
        cached = _as_nonneg_int(details.get("cached_tokens")) or 0

    # Cached cannot exceed prompt; a provider that says so is not to be trusted on cached.
    if prompt is not None and cached > prompt:
        cached = prompt
    return prompt, completion, cached


def _as_nonneg_int(value: object) -> int | None:
    # bool is an int subclass; exclude it so True never counts as 1 token.
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value >= 0 else None
