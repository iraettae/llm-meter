"""The HTTP surface: routes, error mapping, health, metrics.

`create_app` takes its dependencies as arguments rather than building them, so the routing,
the error mapping, and the health logic are all testable offline with fakes, and the
production wiring (real pools, real adapters) lives separately in `wiring.py`. The app never
reaches for a global.

Scope is text-only chat completions with a single choice, streaming or not. A streaming
request takes a different route through the pipeline (`open_stream`) because the pre-flight
and the provider's status have to be settled before a 200 body is committed to.
"""

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from prometheus_client import CollectorRegistry
from prometheus_client.exposition import choose_encoder
from pydantic import BaseModel, Field

from llm_meter.auth import Authenticator
from llm_meter.gateway import (
    CircuitOpenError,
    CompletionRequest,
    GatewayError,
    GatewayPipeline,
    RateLimitError,
)
from llm_meter.gateway.pipeline import TenantContext, new_request_id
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
        if isinstance(exc, CircuitOpenError):
            # The cooldown, so a well-behaved client comes back roughly when the circuit is
            # due to try a probe rather than immediately, which is what turns a shed load into
            # a shed load rather than a retry storm.
            headers["Retry-After"] = str(exc.retry_after_seconds)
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
    async def metrics_endpoint(request: Request) -> Response:
        # Content-negotiated, and that is load-bearing, not politeness. Exemplars (the p99 to
        # trace_id link) exist ONLY in the OpenMetrics exposition; the plain-text generator
        # drops them silently. Prometheus sends `Accept: application/openmetrics-text` on
        # scrape, so `choose_encoder` hands it the exemplar-carrying format, while a bare curl
        # still gets readable plain text. Emitting plain text unconditionally, as this endpoint
        # did before v0.4.0, made every exemplar a no-op at exposition.
        generator, content_type = choose_encoder(request.headers.get("Accept", ""))
        return Response(generator(registry), media_type=content_type)

    @app.post("/v1/chat/completions")
    async def chat_completions(body: _ChatCompletionBody, request: Request) -> Response:
        authed = await authenticator.authenticate(_bearer_token(request))

        if body.stream:
            return await _stream_response(pipeline, authed.tenant, body)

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


async def _stream_response(
    pipeline: GatewayPipeline, tenant: TenantContext, body: _ChatCompletionBody
) -> Response:
    """Open the provider stream, then hand its bytes to the client.

    The split matters: `open_stream` does the pre-flight and learns the provider's status
    before any of the response is committed to, so a 402 or a provider 429 is still a proper
    error response rather than an empty 200 stream.

    Plain StreamingResponse, not sse-starlette (ADR 0006): disconnect detection is identical
    under uvicorn, we relay bytes verbatim so its event formatting is unused, and its
    keep-alive pings would have to be disabled anyway. These four headers are what it adds.
    """
    opened = await pipeline.open_stream(
        tenant=tenant,
        request=CompletionRequest(
            request_id=new_request_id(),
            model=body.model,
            messages=[
                ChatMessage(role=m.role, content=m.content, name=m.name) for m in body.messages
            ],
            requested_max_tokens=body.resolved_max_tokens(),
            stream=True,
        ),
    )
    if opened.relay is None:
        return JSONResponse(status_code=opened.error_status or 502, content=opened.error_body or {})
    return StreamingResponse(
        opened.relay.relay(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-store",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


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
