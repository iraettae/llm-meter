"""The HTTP surface: routes, error mapping, health, metrics.

`create_app` takes its dependencies as arguments rather than building them, so the routing,
the error mapping, and the health logic are all testable offline with fakes, and the
production wiring (real pools, real adapters) lives separately in `wiring.py`. The app never
reaches for a global.

Scope for v0.1.0 is honest and enforced: text-only, non-stream chat completions. A `stream:
true` request gets a clear 400 pointing at the streaming release, not a half-working stream.
"""

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from pydantic import BaseModel, Field

from llm_meter.auth import Authenticator
from llm_meter.gateway import (
    CompletionRequest,
    GatewayError,
    GatewayPipeline,
    RateLimitError,
)
from llm_meter.gateway.pipeline import new_request_id
from llm_meter.observability import Metrics
from llm_meter.tokens import ChatMessage

__all__ = ["Readiness", "ReadinessResult", "create_app"]


@dataclass(frozen=True, slots=True)
class ReadinessResult:
    """Postgres is hard, Redis is soft (ADR 0002). `ready` is false only when Postgres is
    unreachable; a Redis outage leaves `ready` true and `degraded` set."""

    ready: bool
    degraded: bool


#: A readiness probe: checks the storages and reports the two-axis result above.
Readiness = Callable[[], Awaitable[ReadinessResult]]


class _Message(BaseModel):
    role: str
    content: str
    name: str | None = None


class _ChatCompletionBody(BaseModel):
    model: str
    messages: list[_Message] = Field(min_length=1)
    max_tokens: int | None = Field(default=None, gt=0)
    max_completion_tokens: int | None = Field(default=None, gt=0)
    stream: bool = False

    def resolved_max_tokens(self) -> int | None:
        return self.max_completion_tokens or self.max_tokens


#: Optional startup/shutdown context. The production wiring passes one that disposes pools;
#: the offline tests pass none and construct no pools at all.
Lifespan = Callable[[FastAPI], AbstractAsyncContextManager[None]]


def create_app(
    *,
    pipeline: GatewayPipeline,
    authenticator: Authenticator,
    readiness: Readiness,
    registry: CollectorRegistry,
    metrics: Metrics | None = None,
    lifespan: Lifespan | None = None,
) -> FastAPI:
    app = FastAPI(title="llm-meter", docs_url=None, redoc_url=None, lifespan=lifespan)

    @app.exception_handler(GatewayError)
    async def _gateway_error(_request: Request, exc: GatewayError) -> JSONResponse:
        # Rejects (raises) are counted here by their stable error_code; the pipeline counts
        # the outcomes it returns (allowed, provider_error). Between them every request lands
        # in exactly one bucket.
        if metrics is not None:
            metrics.record_outcome(exc.error_code)
        headers: dict[str, str] = {}
        if isinstance(exc, RateLimitError):
            # Retry-After is seconds per the HTTP spec; round up so it never says 0.
            headers["Retry-After"] = str(-(-exc.retry_after_ms // 1000))
        return JSONResponse(status_code=exc.status_code, content=exc.as_body(), headers=headers)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        """Liveness: the process is up. Says nothing about storages, so it never removes an
        instance from rotation for a dependency blip."""
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> Response:
        result = await readiness()
        status = 200 if result.ready else 503
        body = {"ready": result.ready, "degraded": result.degraded}
        headers = {"X-Gateway-Degraded": "redis"} if result.degraded else {}
        return JSONResponse(status_code=status, content=body, headers=headers)

    @app.get("/metrics")
    async def metrics_endpoint() -> Response:
        return PlainTextResponse(generate_latest(registry).decode(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/v1/chat/completions")
    async def chat_completions(body: _ChatCompletionBody, request: Request) -> Response:
        authed = await authenticator.authenticate(_bearer_token(request))

        if body.stream:
            return JSONResponse(
                status_code=400,
                content={
                    "error": {
                        "message": "streaming is not supported yet; it arrives in a later release",
                        "code": "stream_unsupported",
                    }
                },
            )

        outcome = await pipeline.complete(
            tenant=authed.tenant,
            request=CompletionRequest(
                request_id=new_request_id(),
                model=body.model,
                messages=[
                    ChatMessage(role=m.role, content=m.content, name=m.name) for m in body.messages
                ],
                requested_max_tokens=body.resolved_max_tokens(),
                stream=False,
            ),
        )
        return JSONResponse(status_code=outcome.status_code, content=_jsonable(outcome.body))

    return app


def _bearer_token(request: Request) -> str | None:
    header = request.headers.get("Authorization")
    if header is None:
        return None
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return token


def _jsonable(body: dict[str, object]) -> dict[str, Any]:
    # The provider body is already plain JSON types; this is a typed pass-through so the
    # response annotation stays honest without an Any leaking into the pipeline.
    return dict(body)
