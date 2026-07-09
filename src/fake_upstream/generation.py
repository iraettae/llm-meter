"""Deterministic completion generation.

A fake provider must be deterministic, or the tests that assert on token counts and cost
become flaky. So generation is not random: the reply is a fixed lorem-style stream truncated
to the requested length, and token counting is "one whitespace word is one token". That rule
is crude but it is the fake's own rule, applied consistently to both prompt and completion, so
the accounting closes exactly. It deliberately does not match tiktoken: the gateway's job is
to cope with a provider whose token count differs from its local estimate, and this makes that
difference real and reproducible.
"""

from collections.abc import Iterator
from dataclasses import dataclass

__all__ = ["Usage", "count_tokens", "generate_tokens"]

# A fixed word pool. Generation cycles through it, so output is a pure function of length.
_LOREM = [
    "lorem",
    "ipsum",
    "dolor",
    "sit",
    "amet",
    "consectetur",
    "adipiscing",
    "elit",
    "sed",
    "do",
    "eiusmod",
    "tempor",
    "incididunt",
    "ut",
    "labore",
    "et",
    "dolore",
    "magna",
    "aliqua",
]


@dataclass(frozen=True, slots=True)
class Usage:
    prompt_tokens: int
    completion_tokens: int
    cached_tokens: int = 0

    @property
    def total_tokens(self) -> int:
        return self.prompt_tokens + self.completion_tokens


def count_tokens(text: str) -> int:
    """One whitespace-separated word is one token. The fake's own consistent rule."""
    return len(text.split())


def count_prompt_tokens(messages: list[dict[str, object]]) -> int:
    total = 0
    for message in messages:
        content = message.get("content")
        if isinstance(content, str):
            total += count_tokens(content)
    return total


def generate_tokens(n: int) -> Iterator[str]:
    """Yield exactly `n` completion tokens, deterministically."""
    for i in range(n):
        yield _LOREM[i % len(_LOREM)]
