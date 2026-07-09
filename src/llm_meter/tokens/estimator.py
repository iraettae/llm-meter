"""Estimate prompt tokens for the pre-flight budget reservation.

Read this line first, because it is the whole contract: this number is NEVER written to the
ledger. The ledger records what the provider reported in `usage`. The estimate exists only to
reserve budget before the call, and the gap between estimate and reported is a published
metric (`reservation_efficiency`), not a secret.

Two facts, both verified live against tiktoken 0.13.0 on 2026-07-08, shape this module:

1. tiktoken does not know the current flagships. `encoding_for_model("gpt-5.5")` raises
   KeyError, because the prefix table has `gpt-5-` and "gpt-5.5" does not start with it
   (the dot is not a dash). Same for gpt-5.4, gpt-5.4-nano, deepseek-*. So `gpt-5` maps to
   o200k_base but `gpt-5.5` does not. We catch the KeyError and fall back to o200k_base, and
   we mark the result `heuristic`, because no OpenAI source confirms gpt-5.x uses o200k_base
   (tiktoken#464 is open). Guessing silently would be the dishonest move.

2. The chat message overhead (3 tokens per message, 3 to prime the reply) is published only
   for older models and the cookbook says so: "the exact way that tokens are counted from
   messages may change from model to model". It is not validated for gpt-5.x. So for the
   models we actually serve, the estimate is `heuristic` no matter how good the encoding is.

The tokenizer is injected through a Protocol rather than imported here, so the unit tests do
not reach the network for a BPE vocabulary and the fallback logic is testable without
depending on which models tiktoken happens to know this week.
"""

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

__all__ = [
    "ChatMessage",
    "EstimateSource",
    "TiktokenProvider",
    "TokenEstimate",
    "TokenEstimator",
    "TokenizerProvider",
]

# OpenAI cookbook overhead, validated only for the listed families. Used as a lower bound.
_TOKENS_PER_MESSAGE = 3
_TOKENS_PER_NAME = 1
_TOKENS_REPLY_PRIMING = 3

# Prefixes for which BOTH an exact encoding and the overhead formula are documented. The
# models this gateway actually serves are not here, on purpose: for them the estimate is
# honestly heuristic. This set only lets gpt-4o-style traffic report `tokenizer`.
_VALIDATED_OVERHEAD_PREFIXES = ("gpt-4o", "gpt-4-", "gpt-3.5-turbo")

# When no tokenizer is available at all (offline, tiktoken failed to load), fall back to a
# characters-per-token ratio. Crude by design, always marked heuristic. 4 is the ratio
# OpenAI's own docs use for rough English estimates.
_CHARS_PER_TOKEN = 4


class EstimateSource(StrEnum):
    """How much to trust the estimate.

    `tokenizer` means the exact encoding for this model plus a documented overhead formula.
    `heuristic` means anything less: a fallback encoding, an unvalidated overhead, or the
    characters-per-token ratio. A `heuristic` estimate is fine for reserving budget and must
    never be mistaken for the billed amount.
    """

    tokenizer = "tokenizer"
    heuristic = "heuristic"


@dataclass(frozen=True, slots=True)
class TokenEstimate:
    tokens: int
    source: EstimateSource


@dataclass(frozen=True, slots=True)
class ChatMessage:
    """One chat message. `name` is the optional OpenAI author name, which adds a token."""

    role: str
    content: str
    name: str | None = None


@runtime_checkable
class Encoder(Protocol):
    """Just the slice of a tiktoken Encoding this module uses."""

    def encode(self, text: str) -> list[int]: ...


class TokenizerProvider(Protocol):
    """Resolves a model name to an encoder, telling us whether the mapping is exact.

    Injected so the estimator does not import tiktoken directly: the unit tests supply a
    deterministic fake and never fetch a BPE vocabulary over the network.
    """

    def for_model(self, model: str) -> tuple[Encoder | None, bool]:
        """Return `(encoder, is_exact)`.

        `encoder is None` means no tokenizer could be produced at all and the caller should
        fall back to the character ratio. `is_exact` is False when the encoder is a guess
        (e.g. o200k_base standing in for an unknown gpt-5.x).
        """
        ...


class TokenEstimator:
    def __init__(self, tokenizer: TokenizerProvider) -> None:
        self._tokenizer = tokenizer

    def estimate_prompt(self, model: str, messages: list[ChatMessage]) -> TokenEstimate:
        encoder, is_exact = self._tokenizer.for_model(model)

        if encoder is None:
            return TokenEstimate(
                tokens=self._char_fallback(messages), source=EstimateSource.heuristic
            )

        total = _TOKENS_REPLY_PRIMING
        for message in messages:
            total += _TOKENS_PER_MESSAGE
            total += len(encoder.encode(message.role))
            total += len(encoder.encode(message.content))
            if message.name is not None:
                total += _TOKENS_PER_NAME
                total += len(encoder.encode(message.name))

        source = (
            EstimateSource.tokenizer
            if is_exact and self._overhead_is_validated(model)
            else EstimateSource.heuristic
        )
        return TokenEstimate(tokens=total, source=source)

    @staticmethod
    def _overhead_is_validated(model: str) -> bool:
        return model.startswith(_VALIDATED_OVERHEAD_PREFIXES)

    @staticmethod
    def _char_fallback(messages: list[ChatMessage]) -> int:
        chars = sum(len(m.role) + len(m.content) + (len(m.name) if m.name else 0) for m in messages)
        # ceil, so a one-character message never estimates as zero tokens.
        return -(-chars // _CHARS_PER_TOKEN) + _TOKENS_REPLY_PRIMING


class TiktokenProvider:
    """The production `TokenizerProvider`, backed by tiktoken.

    Kept out of the estimator's imports so `estimator.py` has no hard dependency on tiktoken
    and the tests never trigger a BPE download. Encodings are cached per name inside tiktoken.
    """

    #: What an unknown model falls back to. o200k_base is the current OpenAI base encoding,
    #: but using it for gpt-5.x is a guess, so callers see is_exact=False.
    FALLBACK_ENCODING = "o200k_base"

    def for_model(self, model: str) -> tuple[Encoder | None, bool]:
        import tiktoken

        try:
            return tiktoken.encoding_for_model(model), True
        except KeyError:
            pass
        try:
            return tiktoken.get_encoding(self.FALLBACK_ENCODING), False
        except Exception:
            # Offline, or the vocabulary could not be fetched. Signal "no tokenizer" so the
            # estimator drops to the character ratio instead of raising on a pre-flight path.
            return None, False
