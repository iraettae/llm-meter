"""The SSE parser, and the invariant that makes it trustworthy.

The two load-bearing tests are named in the plan:

  test_parse_invariant_under_arbitrary_chunking  any chunking of the same bytes parses the
                                                 same. Reddens if the line buffer is dropped.
  test_utf8_codepoint_split_across_chunks        a multi-byte character cut in half by a chunk
                                                 boundary survives. Reddens if each chunk is
                                                 decoded on its own instead of incrementally.

Both are property tests, because the failure they guard against only shows up for particular
split points and a hand-picked example would miss it.
"""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from llm_meter.streaming import SseEvent, SseParser, parse_all


def _split(payload: bytes, points: list[int]) -> list[bytes]:
    """Cut `payload` at the given sorted offsets."""
    chunks: list[bytes] = []
    previous = 0
    for point in [*points, len(payload)]:
        chunks.append(payload[previous:point])
        previous = point
    return [c for c in chunks if c]


STREAM = (
    b'data: {"choices":[{"delta":{"content":"one "}}]}\n\n'
    b'data: {"choices":[{"delta":{"content":"two "}}]}\n\n'
    b": keep-alive comment\n\n"
    b'data: {"choices":[],"usage":{"completion_tokens":2}}\n\n'
    b"data: [DONE]\n\n"
)


def test_basic_stream_parses_into_events() -> None:
    events = parse_all([STREAM])
    assert len(events) == 4  # the comment is not an event
    assert events[-1].is_done
    assert '"one "' in events[0].data


@given(
    points=st.lists(
        st.integers(min_value=1, max_value=len(STREAM) - 1), min_size=0, max_size=25, unique=True
    )
)
def test_parse_invariant_under_arbitrary_chunking(points: list[int]) -> None:
    """However the stream is cut, the events are identical.

    Reddens if the parser stops buffering an incomplete trailing line: a chunk that ends
    mid-line would then dispatch a short line and the event data would differ.
    """
    whole = parse_all([STREAM])
    chunked = parse_all(_split(STREAM, sorted(points)))
    assert chunked == whole


@given(
    points=st.lists(st.integers(min_value=1, max_value=60), min_size=0, max_size=12, unique=True)
)
def test_utf8_codepoint_split_across_chunks(points: list[int]) -> None:
    """Multi-byte characters survive any chunk boundary, including mid-codepoint.

    Reddens the moment each chunk is decoded on its own (`chunk.decode()`), which either
    raises on a partial codepoint or silently mangles it.
    """
    payload = 'data: {"content":"привет мир 🌍 日本語"}\n\n'.encode()
    valid = [p for p in points if p < len(payload)]
    events = parse_all(_split(payload, sorted(valid)))
    assert len(events) == 1
    assert "привет мир 🌍 日本語" in events[0].data


def test_byte_by_byte_is_the_same_as_one_chunk() -> None:
    """The extreme chunking: one byte at a time, every codepoint split."""
    assert parse_all([bytes([b]) for b in STREAM]) == parse_all([STREAM])


def test_multiline_data_is_joined_with_newlines() -> None:
    events = parse_all([b"data: first\ndata: second\n\n"])
    assert events == [SseEvent(data="first\nsecond")]


def test_comments_and_pings_are_not_events() -> None:
    """sse-starlette sends keep-alives as `: ping - <time>` comments; they are not data."""
    events = parse_all([b": ping - 2026-07-21\n\n: another\n\ndata: real\n\n"])
    assert events == [SseEvent(data="real")]


def test_event_and_id_fields_are_carried() -> None:
    events = parse_all([b"event: usage\nid: 42\ndata: payload\n\n"])
    assert events == [SseEvent(data="payload", event="usage", event_id="42")]


def test_one_leading_space_is_stripped_but_only_one() -> None:
    events = parse_all([b"data:  two spaces\n\n"])
    assert events == [SseEvent(data=" two spaces")]


@pytest.mark.parametrize("terminator", [b"\n", b"\r\n", b"\r"])
def test_all_three_line_terminators_work(terminator: bytes) -> None:
    payload = b"data: hello" + terminator + terminator
    assert parse_all([payload]) == [SseEvent(data="hello")]


def test_truncated_event_is_discarded_not_invented() -> None:
    """A stream cut mid-event dispatches nothing for the partial event.

    This is the mid-stream cut case. The caller notices the cut by the absence of [DONE],
    not by receiving a half-built event that would bill for content nobody saw.
    """
    events = parse_all([b'data: {"choices":[{"delta":{"content":"begun'])
    assert events == []


def test_a_blank_line_with_no_data_dispatches_nothing() -> None:
    assert parse_all([b"\n\n\n", b"data: x\n\n"]) == [SseEvent(data="x")]


def test_parser_instance_is_reusable_across_feeds() -> None:
    parser = SseParser()
    assert parser.feed(b"data: par") == []
    assert parser.feed(b"tial\n\n") == [SseEvent(data="partial")]
