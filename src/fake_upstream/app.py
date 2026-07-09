"""A fake OpenAI-compatible provider that fails on command.

This is not a real API and nothing here costs money. It exists so the gateway's tests and the
`make chaos` demo can reproduce every provider failure mode deterministically, on any machine,
offline. Failure modes are switched on by request headers, documented in `failures.py`.

Compatibility is intentionally narrow, matching the gateway's own scope: text-only chat
completions, a single choice, non-stream and SSE. No tools, no images.
"""

from collections.abc import AsyncIterator
from typing import Any

import anyio
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from fake_upstream.failures import FailureError, FailureSpec, UsageMode
from fake_upstream.generation import (
    Usage,
    count_prompt_tokens,
    generate_tokens,
)

__all__ = ["app", "create_app"]

# Bounds a fake response so a chaos run cannot ask for a billion tokens and hang.
_MAX_OUTPUT_TOKENS = 4096
_DEFAULT_OUTPUT_TOKENS = 16
_COMPLETION_ID = "chatcmpl-fake-0000000000"


class ChatCompletionRequest(BaseModel):
    # Tolerant like a real provider: unknown fields are accepted, not rejected, so the gateway
    # can forward whatever it sends without the fake being the thing that breaks.
    model_config = ConfigDict(extra="allow")

    model: str
    messages: list[dict[str, Any]]
    max_tokens: int | None = None
    max_completion_tokens: int | None = None
    stream: bool = False
    stream_options: dict[str, Any] | None = Field(default=None)

    def output_token_budget(self) -> int:
        requested = self.max_completion_tokens or self.max_tokens or _DEFAULT_OUTPUT_TOKENS
        return max(1, min(requested, _MAX_OUTPUT_TOKENS))

    def wants_usage_in_stream(self) -> bool:
        return bool(self.stream_options and self.stream_options.get("include_usage"))


def _usage_payload(usage: Usage, mode: UsageMode) -> dict[str, Any] | None:
    """The usage object a provider returns, mangled per the injected mode.

    `omit` returns None so the caller drops the field entirely; the gateway must then fall back
    to its own count. `garbage` returns wrong-typed values; the gateway must not trust them.
    """
    if mode is UsageMode.omit:
        return None
    if mode is UsageMode.garbage:
        return {"prompt_tokens": "lots", "completion_tokens": None, "total_tokens": -1}
    return {
        "prompt_tokens": usage.prompt_tokens,
        "completion_tokens": usage.completion_tokens,
        "total_tokens": usage.total_tokens,
        "prompt_tokens_details": {"cached_tokens": usage.cached_tokens},
    }


def _completion_body(model: str, content: str, usage: Usage, mode: UsageMode) -> dict[str, Any]:
    body: dict[str, Any] = {
        "id": _COMPLETION_ID,
        "object": "chat.completion",
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
    }
    usage_payload = _usage_payload(usage, mode)
    if usage_payload is not None:
        body["usage"] = usage_payload
    return body


def _error_body(status: int) -> dict[str, Any]:
    return {"error": {"message": f"fake upstream returning {status} on request", "code": status}}


async def _stream_chunks(
    req: ChatCompletionRequest, spec: FailureSpec, usage: Usage
) -> AsyncIterator[bytes]:
    """SSE chunks in OpenAI's format, honouring the stream failure modes.

    cut_after_tokens stops without a [DONE] terminator, which is what a mid-stream cut looks
    like on the wire. drop_final_usage sends [DONE] but no usage chunk, the case where a
    provider generated tokens the client paid for but never reported them.
    """
    for sent, token in enumerate(generate_tokens(usage.completion_tokens)):
        if spec.cut_after_tokens is not None and sent >= spec.cut_after_tokens:
            return  # abrupt end, no [DONE]: the stream was cut
        if spec.token_latency_ms:
            await anyio.sleep(spec.token_latency_ms / 1000)
        delta = {"content": token + " "}
        yield _sse({"choices": [{"index": 0, "delta": delta, "finish_reason": None}]})

    yield _sse({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})

    if req.wants_usage_in_stream() and not spec.drop_final_usage:
        payload = _usage_payload(usage, spec.usage)
        if payload is not None:
            yield _sse({"choices": [], "usage": payload})

    yield b"data: [DONE]\n\n"


def _sse(chunk: dict[str, Any]) -> bytes:
    import json

    enriched = {"id": _COMPLETION_ID, "object": "chat.completion.chunk", **chunk}
    return f"data: {json.dumps(enriched, separators=(',', ':'))}\n\n".encode()


def create_app() -> FastAPI:
    app = FastAPI(title="fake-upstream", docs_url=None, redoc_url=None)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/v1/chat/completions")
    async def chat_completions(req: ChatCompletionRequest, request: Request) -> Response:
        try:
            spec = FailureSpec.from_headers(request.headers)
        except FailureError as exc:
            return JSONResponse(status_code=400, content={"error": {"message": str(exc)}})

        if spec.latency_ms:
            await anyio.sleep(spec.latency_ms / 1000)

        if spec.is_error:
            headers = {"Retry-After": spec.retry_after} if spec.retry_after else None
            return JSONResponse(
                status_code=spec.status, content=_error_body(spec.status), headers=headers
            )

        n_out = req.output_token_budget()
        usage = Usage(
            prompt_tokens=count_prompt_tokens(req.messages),
            completion_tokens=n_out,
        )

        if req.stream:
            return StreamingResponse(
                _stream_chunks(req, spec, usage),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
            )

        content = " ".join(generate_tokens(n_out))
        return JSONResponse(content=_completion_body(req.model, content, usage, spec.usage))

    return app


app = create_app()
