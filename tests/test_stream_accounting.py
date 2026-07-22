"""What a stream costs, including one that was cut off. Offline: bytes in, numbers out.

The case that matters: the client leaves mid-stream, so the usage chunk never arrives, and
the gateway still has to charge for what the provider generated. These tests pin that a cut
stream produces a number and that the number is labelled as ours rather than the provider's.
"""

from llm_meter.streaming import SseParser
from llm_meter.streaming.accounting import StreamAccounting


def _account(payload: bytes) -> StreamAccounting:
    parser = SseParser()
    accounting = StreamAccounting()
    for event in parser.feed(payload):
        accounting.feed(event)
    return accounting


def _delta(text: str) -> bytes:
    return f'data: {{"choices":[{{"delta":{{"content":"{text}"}}}}]}}\n\n'.encode()


def test_completed_stream_prefers_the_providers_usage() -> None:
    payload = (
        _delta("one ")
        + _delta("two ")
        + b'data: {"choices":[],"usage":{"prompt_tokens":11,"completion_tokens":42,'
        b'"prompt_tokens_details":{"cached_tokens":3}}}\n\n' + b"data: [DONE]\n\n"
    )
    usage = _account(payload).usage()
    assert usage.provider_reported is True
    assert usage.completed is True
    assert usage.prompt_tokens == 11
    assert usage.completion_tokens == 42  # the provider's 42, not our count of 2
    assert usage.cached_tokens == 3


def test_cut_stream_still_charges_what_came_past() -> None:
    """The core of the streaming problem: no usage chunk, no [DONE], but tokens were burned."""
    payload = _delta("one ") + _delta("two ") + _delta("three ")
    usage = _account(payload).usage()
    assert usage.provider_reported is False  # our count, and we say so
    assert usage.completed is False  # no [DONE]: this stream was cut
    assert usage.completion_tokens == 3


def test_a_stream_with_no_content_at_all_costs_zero_completion() -> None:
    usage = _account(b"").usage()
    assert usage.completion_tokens == 0
    assert usage.completed is False


def test_done_without_usage_is_complete_but_self_counted() -> None:
    """Some providers finish cleanly and still send no usage."""
    payload = _delta("alpha ") + _delta("beta ") + b"data: [DONE]\n\n"
    usage = _account(payload).usage()
    assert usage.completed is True
    assert usage.provider_reported is False
    assert usage.completion_tokens == 2


def test_unparseable_chunk_is_skipped_not_fatal() -> None:
    payload = b"data: not-json\n\n" + _delta("one ") + b"data: [DONE]\n\n"
    usage = _account(payload).usage()
    assert usage.completion_tokens == 1
    assert usage.completed is True


def test_mistyped_usage_falls_back_to_our_count() -> None:
    """The fake provider's `garbage` mode: usage present, values nonsense."""
    payload = (
        _delta("one ")
        + b'data: {"choices":[],"usage":{"prompt_tokens":"lots","completion_tokens":null}}\n\n'
        + b"data: [DONE]\n\n"
    )
    usage = _account(payload).usage()
    assert usage.provider_reported is False
    assert usage.completion_tokens == 1


def test_text_is_accumulated_for_logging_and_replay() -> None:
    payload = _delta("hello ") + _delta("world")
    assert _account(payload).text == "hello world"


def test_usage_can_be_read_mid_stream() -> None:
    """The relay asks for the number at cancellation time, which may be any moment."""
    parser = SseParser()
    accounting = StreamAccounting()
    for event in parser.feed(_delta("one ")):
        accounting.feed(event)
    assert accounting.usage().completion_tokens == 1
    for event in parser.feed(_delta("two ")):
        accounting.feed(event)
    assert accounting.usage().completion_tokens == 2
