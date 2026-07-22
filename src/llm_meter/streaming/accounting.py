"""What to charge for a stream, including one that was cut off half way.

The awkward case this exists for: the client closes the tab on the 300th token while the
provider has already generated 800 and will bill for 800. A plain proxy has nothing to say
about that request; it just ended. Here the relay counts what came past it, so a cut stream
still produces a number.

Two sources of truth, in order of preference:

1. The provider's own `usage`, which arrives in a final chunk when it arrives at all. This is
   authoritative and is what the ledger prefers.
2. Our own count of the deltas we actually saw. Used when the stream was cut before the usage
   chunk, or when the provider never sends one. Marked as not provider-reported so the ledger
   row and the reservation-efficiency metric stay honest about where the number came from.

Counting deltas is deliberately crude (one whitespace-separated word is one token, matching how
the fake provider generates) rather than re-running a tokenizer per chunk: it is only used
when the authoritative number is unavailable, and it is labelled as an estimate.
"""

import json
from dataclasses import dataclass, field

from llm_meter.streaming.parser import SseEvent

__all__ = ["StreamAccounting", "StreamUsage"]


@dataclass(frozen=True, slots=True)
class StreamUsage:
    prompt_tokens: int | None
    completion_tokens: int
    cached_tokens: int
    #: True when the numbers came from the provider's usage chunk rather than our own count.
    provider_reported: bool
    #: True when the stream ended with an explicit [DONE]. A false here means the stream was
    #: cut: the client went away, or the provider dropped the connection mid-generation.
    completed: bool


@dataclass
class StreamAccounting:
    """Fed one parsed SSE event at a time; knows what to charge at any moment."""

    _counted_tokens: int = 0
    _reported_prompt: int | None = None
    _reported_completion: int | None = None
    _reported_cached: int = 0
    _saw_done: bool = False
    _content: list[str] = field(default_factory=list)

    def feed(self, event: SseEvent) -> None:
        if event.is_done:
            self._saw_done = True
            return
        try:
            payload = json.loads(event.data)
        except TypeError, ValueError:
            # A chunk we cannot parse is not a chunk we can bill for. The provider's own
            # usage, if it ever arrives, will correct the total anyway.
            return
        if not isinstance(payload, dict):
            return
        self._absorb_usage(payload.get("usage"))
        self._absorb_delta(payload.get("choices"))

    def _absorb_usage(self, usage: object) -> None:
        if not isinstance(usage, dict):
            return
        prompt = _as_nonneg_int(usage.get("prompt_tokens"))
        completion = _as_nonneg_int(usage.get("completion_tokens"))
        if prompt is not None:
            self._reported_prompt = prompt
        if completion is not None:
            self._reported_completion = completion
        details = usage.get("prompt_tokens_details")
        if isinstance(details, dict):
            cached = _as_nonneg_int(details.get("cached_tokens"))
            if cached is not None:
                self._reported_cached = cached

    def _absorb_delta(self, choices: object) -> None:
        if not isinstance(choices, list) or not choices:
            return
        first = choices[0]
        if not isinstance(first, dict):
            return
        delta = first.get("delta")
        if not isinstance(delta, dict):
            return
        content = delta.get("content")
        if isinstance(content, str) and content:
            self._content.append(content)
            self._counted_tokens += len(content.split())

    def usage(self) -> StreamUsage:
        """What to charge right now, whether or not the stream finished."""
        if self._reported_completion is not None:
            return StreamUsage(
                prompt_tokens=self._reported_prompt,
                completion_tokens=self._reported_completion,
                cached_tokens=self._reported_cached,
                provider_reported=True,
                completed=self._saw_done,
            )
        return StreamUsage(
            prompt_tokens=self._reported_prompt,
            completion_tokens=self._counted_tokens,
            cached_tokens=0,
            provider_reported=False,
            completed=self._saw_done,
        )

    @property
    def text(self) -> str:
        """Everything the client was sent, for logging or a stored idempotent replay."""
        return "".join(self._content)


def _as_nonneg_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value >= 0 else None
