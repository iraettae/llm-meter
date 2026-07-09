"""Failure injection, driven by request headers.

The point of the fake provider is that a reviewer can make the real provider misbehave on
demand, deterministically, without a dollar of real API spend. Every failure mode a gateway
must survive is triggered by a header on the request, so a test (or `make chaos`) turns them
on one at a time.

Headers, all optional, all prefixed `x-fake-`:

  x-fake-status            return this HTTP status instead of 200 (e.g. 429, 503)
  x-fake-retry-after       value for the Retry-After header on an error response
  x-fake-latency-ms        sleep this long before responding (a slow provider)
  x-fake-token-latency-ms  sleep this long between streamed tokens (slow generation)
  x-fake-usage             how to report usage: "correct" (default), "omit", "garbage"
  x-fake-cut-after-tokens  for streams: close the connection after N tokens, mid-stream
  x-fake-drop-final-usage  for streams: send [DONE] without the usage chunk

Parsing is total: a malformed header is a 400 from the fake, not a traceback, because a fake
that crashes on its own control surface is useless for testing someone else's error handling.
"""

from dataclasses import dataclass
from enum import StrEnum

from starlette.datastructures import Headers

__all__ = ["FailureError", "FailureSpec", "UsageMode"]


class UsageMode(StrEnum):
    correct = "correct"
    omit = "omit"  # last chunk / response carries no usage field at all
    garbage = "garbage"  # usage present but with nonsense values


class FailureError(ValueError):
    """A control header was malformed. The fake turns this into a 400."""


@dataclass(frozen=True, slots=True)
class FailureSpec:
    status: int = 200
    retry_after: str | None = None
    latency_ms: int = 0
    token_latency_ms: int = 0
    usage: UsageMode = UsageMode.correct
    cut_after_tokens: int | None = None
    drop_final_usage: bool = False

    @classmethod
    def from_headers(cls, headers: Headers) -> FailureSpec:
        return cls(
            status=_int(headers, "x-fake-status", default=200, low=100, high=599),
            retry_after=headers.get("x-fake-retry-after"),
            latency_ms=_int(headers, "x-fake-latency-ms", default=0, low=0, high=600_000),
            token_latency_ms=_int(
                headers, "x-fake-token-latency-ms", default=0, low=0, high=60_000
            ),
            usage=_usage_mode(headers.get("x-fake-usage")),
            cut_after_tokens=_opt_int(headers, "x-fake-cut-after-tokens", low=0, high=1_000_000),
            drop_final_usage=_bool(headers, "x-fake-drop-final-usage"),
        )

    @property
    def is_error(self) -> bool:
        return self.status >= 400


def _int(headers: Headers, name: str, *, default: int, low: int, high: int) -> int:
    raw = headers.get(name)
    if raw is None:
        return default
    return _parse_bounded(name, raw, low, high)


def _opt_int(headers: Headers, name: str, *, low: int, high: int) -> int | None:
    raw = headers.get(name)
    if raw is None:
        return None
    return _parse_bounded(name, raw, low, high)


def _parse_bounded(name: str, raw: str, low: int, high: int) -> int:
    try:
        value = int(raw)
    except ValueError:
        raise FailureError(f"{name}: not an integer: {raw!r}") from None
    if not low <= value <= high:
        raise FailureError(f"{name}: {value} out of range [{low}, {high}]")
    return value


def _usage_mode(raw: str | None) -> UsageMode:
    if raw is None:
        return UsageMode.correct
    try:
        return UsageMode(raw)
    except ValueError:
        allowed = ", ".join(m.value for m in UsageMode)
        raise FailureError(f"x-fake-usage: {raw!r} is not one of {allowed}") from None


def _bool(headers: Headers, name: str) -> bool:
    raw = headers.get(name)
    if raw is None:
        return False
    lowered = raw.strip().lower()
    if lowered in {"1", "true", "yes"}:
        return True
    if lowered in {"0", "false", "no", ""}:
        return False
    raise FailureError(f"{name}: not a boolean: {raw!r}")
