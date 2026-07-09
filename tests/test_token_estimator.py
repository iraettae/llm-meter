"""Token estimation, with the tokenizer faked so the tests never touch the network.

The two tests that matter for honesty:

  test_unknown_model_falls_back_but_is_marked_heuristic  -- a fallback encoding must not
  be reported as `tokenizer`, or the reservation_efficiency metric becomes a lie.

  test_no_tokenizer_drops_to_char_ratio_not_an_exception -- the pre-flight path must not
  raise just because a BPE vocabulary could not be loaded.

One test (`test_real_tiktoken_*`) uses the actual TiktokenProvider to prove the seam matches
reality; it is marked so it can be skipped where the vocabulary cannot be fetched.
"""

import pytest

from llm_meter.tokens import (
    ChatMessage,
    EstimateSource,
    TiktokenProvider,
    TokenEstimator,
)
from llm_meter.tokens.estimator import Encoder


class WordEncoder:
    """A deterministic stand-in: one token per whitespace-separated word. No network."""

    def encode(self, text: str) -> list[int]:
        return [0] * len(text.split())


class FakeTokenizer:
    """A configurable TokenizerProvider for the estimator's branches."""

    def __init__(self, encoder: Encoder | None, is_exact: bool) -> None:
        self._encoder = encoder
        self._is_exact = is_exact

    def for_model(self, model: str) -> tuple[Encoder | None, bool]:
        return self._encoder, self._is_exact


def _messages() -> list[ChatMessage]:
    return [
        ChatMessage(role="system", content="you are helpful"),
        ChatMessage(role="user", content="count these words please"),
    ]


def test_exact_encoding_with_validated_overhead_is_tokenizer() -> None:
    est = TokenEstimator(FakeTokenizer(WordEncoder(), is_exact=True))
    # gpt-4o has both an exact encoding and a documented overhead formula.
    result = est.estimate_prompt("gpt-4o", _messages())
    assert result.source is EstimateSource.tokenizer

    # 3 priming + per message (3 + role words + content words):
    #   system: 3 + 1 (you-are-helpful? no) ... compute explicitly below.
    # role "system" -> 1 word, content "you are helpful" -> 3 words
    # role "user"   -> 1 word, content "count these words please" -> 4 words
    expected = 3 + (3 + 1 + 3) + (3 + 1 + 4)
    assert result.tokens == expected


def test_unknown_model_falls_back_but_is_marked_heuristic() -> None:
    """The load-bearing honesty test: a fallback encoding is never `tokenizer`."""
    est = TokenEstimator(FakeTokenizer(WordEncoder(), is_exact=False))
    result = est.estimate_prompt("gpt-5.5", _messages())
    assert result.source is EstimateSource.heuristic
    # The count is still produced from the fallback encoder, so it is usable for a reservation.
    assert result.tokens > 0


def test_exact_encoding_but_unvalidated_overhead_is_heuristic() -> None:
    """gpt-5.x could get an exact encoding one day, but its overhead is still unvalidated."""
    est = TokenEstimator(FakeTokenizer(WordEncoder(), is_exact=True))
    result = est.estimate_prompt("gpt-5.4-nano", _messages())
    assert result.source is EstimateSource.heuristic


def test_no_tokenizer_drops_to_char_ratio_not_an_exception() -> None:
    est = TokenEstimator(FakeTokenizer(None, is_exact=False))
    result = est.estimate_prompt("anything", _messages())
    assert result.source is EstimateSource.heuristic
    assert result.tokens > 0


def test_char_fallback_never_estimates_zero_for_nonempty_input() -> None:
    est = TokenEstimator(FakeTokenizer(None, is_exact=False))
    result = est.estimate_prompt("m", [ChatMessage(role="u", content="x")])
    # ceil division: even two characters must not round down to zero content tokens.
    assert result.tokens >= 1


def test_author_name_adds_tokens() -> None:
    est = TokenEstimator(FakeTokenizer(WordEncoder(), is_exact=True))
    without = est.estimate_prompt("gpt-4o", [ChatMessage(role="user", content="hi there")])
    with_name = est.estimate_prompt(
        "gpt-4o", [ChatMessage(role="user", content="hi there", name="alice")]
    )
    assert with_name.tokens > without.tokens


def test_more_content_never_decreases_the_estimate() -> None:
    est = TokenEstimator(FakeTokenizer(WordEncoder(), is_exact=True))
    short = est.estimate_prompt("gpt-4o", [ChatMessage(role="user", content="one")])
    long = est.estimate_prompt("gpt-4o", [ChatMessage(role="user", content="one two three four")])
    assert long.tokens > short.tokens


@pytest.mark.network
def test_real_tiktoken_maps_gpt5_dot_versions_to_a_fallback() -> None:
    """The seam must match the live library: gpt-5.5 is a fallback, gpt-4o is exact.

    Marked `network`: tiktoken fetches the o200k_base vocabulary on first use. Skipped where
    that fetch is not possible; it is not a container test, so it is not marked `integration`.
    """
    provider = TiktokenProvider()

    try:
        exact_encoder, exact_flag = provider.for_model("gpt-4o")
    except Exception as exc:  # pragma: no cover - only when the vocabulary cannot be fetched
        pytest.skip(f"tiktoken vocabulary unavailable: {exc}")

    assert exact_encoder is not None
    assert exact_flag is True

    fallback_encoder, fallback_flag = provider.for_model("gpt-5.5")
    assert fallback_encoder is not None  # o200k_base stand-in
    assert fallback_flag is False  # but flagged as a guess

    est = TokenEstimator(provider)
    assert est.estimate_prompt("gpt-5.5", _messages()).source is EstimateSource.heuristic
