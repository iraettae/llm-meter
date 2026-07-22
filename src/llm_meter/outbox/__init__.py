"""The contract on the outbox row: written by the API, read by the worker.

One module for both sides on purpose. The row is JSONB, so nothing in the database enforces
its shape; the enforcement is that producer and consumer import the same two functions here.
A field renamed on one side and not the other is then a type error at build time rather than
a `KeyError` in a background process at three in the morning.

Payloads are versioned. A row written by an old API instance during a rolling deploy is still
in the table when the new worker starts, so the worker must be able to tell what it is looking
at. Unknown versions are a poison pill, not a guess.
"""

from dataclasses import dataclass
from typing import Any

__all__ = [
    "OUTBOX_KIND_SETTLE",
    "PAYLOAD_VERSION",
    "SettlementInstruction",
    "UnknownPayloadError",
    "parse_settlement",
    "settlement_payload",
]

OUTBOX_KIND_SETTLE = "budget_settle"

#: Bumped when a field's meaning changes, not when one is added. An added field with a
#: default is readable by an older worker; a changed meaning is not.
PAYLOAD_VERSION = 1


class UnknownPayloadError(ValueError):
    """A row this worker does not know how to process. Poison, not retryable."""


@dataclass(frozen=True, slots=True)
class SettlementInstruction:
    """What the worker has to do, once the row has been checked rather than assumed."""

    request_id: str
    tenant_id: str
    model: str
    actual_pico_usd: int
    prompt_tokens: int
    completion_tokens: int
    cached_tokens: int
    #: False for a request that never produced anything (the provider failed, or the stream
    #: died before its first token). The reservation still has to come back, but it must not
    #: land in the hourly rollup as a request that happened.
    counts_as_request: bool
    stream: bool
    #: The originating request's W3C traceparent, so the worker can LINK its settlement span
    #: back to the request trace (ADR: a link, not a parent, because the settlement outlives
    #: the request). None for a row written outside a trace, or by an api before this field
    #: existed: the worker then draws an honest unlinked span rather than crashing.
    traceparent: str | None


def settlement_payload(
    *,
    request_id: str,
    tenant_id: str,
    model: str,
    actual_pico_usd: int,
    prompt_tokens: int | None,
    completion_tokens: int | None,
    cached_tokens: int,
    counts_as_request: bool,
    stream: bool = False,
    traceparent: str | None = None,
) -> dict[str, object]:
    """Build the row. `None` token counts become zero: the provider reported nothing, and a
    rollup of "requests: 1, tokens: 0" is honest, while a rollup built from our own estimate
    would quietly turn a guess into a stored fact.

    `traceparent` is optional and defaults to None, so adding it did not bump PAYLOAD_VERSION:
    an older worker reads the field as absent and simply does not link. It is the one field a
    row can honestly lack.
    """
    return {
        "v": PAYLOAD_VERSION,
        "request_id": request_id,
        "tenant_id": tenant_id,
        "model": model,
        "actual_pico_usd": actual_pico_usd,
        "prompt_tokens": prompt_tokens or 0,
        "completion_tokens": completion_tokens or 0,
        "cached_tokens": cached_tokens,
        "counts_as_request": counts_as_request,
        "stream": stream,
        "traceparent": traceparent,
    }


def parse_settlement(payload: dict[str, Any]) -> SettlementInstruction:
    """Validate a row read back out of JSONB. Raises `UnknownPayloadError` on anything it
    cannot vouch for, which the worker turns into a dead row rather than an endless retry."""
    version = payload.get("v")
    if version != PAYLOAD_VERSION:
        raise UnknownPayloadError(
            f"payload version {version!r}, this worker speaks {PAYLOAD_VERSION}"
        )
    try:
        return SettlementInstruction(
            request_id=str(payload["request_id"]),
            tenant_id=str(payload["tenant_id"]),
            model=str(payload["model"]),
            actual_pico_usd=int(payload["actual_pico_usd"]),
            prompt_tokens=int(payload["prompt_tokens"]),
            completion_tokens=int(payload["completion_tokens"]),
            cached_tokens=int(payload["cached_tokens"]),
            counts_as_request=bool(payload["counts_as_request"]),
            stream=bool(payload.get("stream", False)),
            traceparent=_optional_str(payload.get("traceparent")),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise UnknownPayloadError(f"malformed settlement payload: {exc}") from exc


def _optional_str(value: object) -> str | None:
    return None if value is None else str(value)
