"""An SSE parser that is a pure function of the bytes it is fed. No I/O lives here.

The whole point of this module is one invariant: **how the byte stream is chopped into chunks
must not change the events that come out**. A network hands you arbitrary fragments, so a
parser that only works when each chunk happens to be a whole line is a parser that works until
it does not, and then bills the wrong number.

Two things make that invariant hold, and both are easy to get wrong:

1. An incremental UTF-8 decoder. A multi-byte codepoint can be split across a chunk boundary,
   and `chunk.decode()` on each chunk separately raises or, worse, mangles it. `codecs`'
   incremental decoder holds the partial bytes until the rest arrives.
2. A line buffer. A chunk usually ends mid-line, so the tail is held until the newline shows up
   rather than being dispatched as a short line.

The parser is fed and drained explicitly (`feed` returns whatever is complete), so it has no
opinion about where the bytes come from and can be tested with nothing but bytes.
"""

import codecs
from collections.abc import Iterator
from dataclasses import dataclass, field

__all__ = ["SseEvent", "SseParser", "parse_all"]

_DONE = "[DONE]"


@dataclass(frozen=True, slots=True)
class SseEvent:
    """One dispatched event. `data` is the joined data lines, without the trailing newline."""

    data: str
    event: str | None = None
    event_id: str | None = None

    @property
    def is_done(self) -> bool:
        """OpenAI terminates a stream with a literal `data: [DONE]` rather than by closing."""
        return self.data == _DONE


@dataclass
class SseParser:
    _decoder: codecs.IncrementalDecoder = field(
        default_factory=lambda: codecs.getincrementaldecoder("utf-8")(errors="strict")
    )
    _line_buffer: str = ""
    _data_lines: list[str] = field(default_factory=list)
    _event_type: str | None = None
    _event_id: str | None = None

    def feed(self, chunk: bytes) -> list[SseEvent]:
        """Decode and parse a chunk, returning every event completed by it (possibly none)."""
        # final=False: keep any trailing partial codepoint for the next chunk.
        text = self._decoder.decode(chunk, False)
        if not text:
            return []
        return list(self._consume(text))

    def close(self) -> list[SseEvent]:
        """Flush at end of stream.

        A stream that ends without a blank line has an undispatched event in hand. The SSE
        spec says to discard it, and we do: a truncated event is exactly the mid-stream cut
        case, and inventing a final event from half a line would be worse than dropping it.
        What this does return is nothing; the caller learns the stream was cut from the
        absence of a `[DONE]`, not from a synthesised event.
        """
        self._decoder.decode(b"", True)
        self._line_buffer = ""
        self._data_lines.clear()
        return []

    def _consume(self, text: str) -> Iterator[SseEvent]:
        buffer = self._line_buffer + text
        # Normalise CRLF and lone CR to LF: the spec accepts all three as line terminators.
        buffer = buffer.replace("\r\n", "\n").replace("\r", "\n")
        *lines, self._line_buffer = buffer.split("\n")
        for line in lines:
            event = self._handle_line(line)
            if event is not None:
                yield event

    def _handle_line(self, line: str) -> SseEvent | None:
        if line == "":
            return self._dispatch()
        if line.startswith(":"):
            return None  # a comment, which is also how keep-alive pings arrive
        field_name, _, value = line.partition(":")
        # "If value starts with a space, remove it" (one space only, per the spec).
        value = value[1:] if value.startswith(" ") else value
        if field_name == "data":
            self._data_lines.append(value)
        elif field_name == "event":
            self._event_type = value
        elif field_name == "id":
            self._event_id = value
        # Unknown fields (including `retry`, which we do not act on) are ignored.
        return None

    def _dispatch(self) -> SseEvent | None:
        if not self._data_lines:
            # A blank line with no data is a no-op, not an empty event.
            self._event_type = None
            self._event_id = None
            return None
        event = SseEvent(
            data="\n".join(self._data_lines),
            event=self._event_type,
            event_id=self._event_id,
        )
        self._data_lines = []
        self._event_type = None
        self._event_id = None
        return event


def parse_all(chunks: list[bytes]) -> list[SseEvent]:
    """Convenience for tests and offline use: parse a whole stream given as chunks."""
    parser = SseParser()
    events: list[SseEvent] = []
    for chunk in chunks:
        events.extend(parser.feed(chunk))
    events.extend(parser.close())
    return events
