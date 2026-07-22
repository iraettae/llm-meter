"""The relay's cancellation behaviour, proved with anyio and no server.

The mechanic under test is the one that loses money when it is wrong: the consuming task is
cancelled mid-stream (which is what a client closing its tab does), and the finalization must
still run and still see the partial usage.

`test_finalize_runs_even_when_the_consumer_is_cancelled` goes red the moment the shield is
removed from `StreamRelay.finalize`, because the first await inside it re-raises the pending
cancellation instead of writing the ledger.
"""

from collections.abc import AsyncIterator

import anyio
import anyio.lowlevel
import pytest

from llm_meter.streaming import StreamRelay, StreamUsage


def _delta(text: str) -> bytes:
    return f'data: {{"choices":[{{"delta":{{"content":"{text}"}}}}]}}\n\n'.encode()


async def _slow_stream(count: int, *, pause: float = 0.02) -> AsyncIterator[bytes]:
    """A provider that dribbles tokens, so a cancellation lands mid-generation."""
    for i in range(count):
        await anyio.sleep(pause)
        yield _delta(f"token{i} ")


async def _instant_stream(chunks: list[bytes]) -> AsyncIterator[bytes]:
    for chunk in chunks:
        yield chunk


class _Recorder:
    """Stands in for the ledger write. Its await is what the shield has to protect."""

    def __init__(self, *, delay: float = 0.0) -> None:
        self.calls: list[StreamUsage] = []
        self._delay = delay

    async def __call__(self, usage: StreamUsage) -> None:
        if self._delay:
            await anyio.sleep(self._delay)
        # A real finalizer awaits Postgres here; the await is the part that dies unshielded.
        await anyio.lowlevel.checkpoint()
        self.calls.append(usage)


async def test_complete_stream_finalizes_once_with_provider_usage() -> None:
    recorder = _Recorder()
    chunks = [
        _delta("one "),
        b'data: {"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":9}}\n\n',
        b"data: [DONE]\n\n",
    ]
    relay = StreamRelay(chunks=_instant_stream(chunks), finalizer=recorder)

    received = [chunk async for chunk in relay.relay()]

    assert len(received) == 3  # forwarded verbatim, nothing re-encoded
    assert len(recorder.calls) == 1
    assert recorder.calls[0].completed is True
    assert recorder.calls[0].provider_reported is True
    assert recorder.calls[0].completion_tokens == 9


async def test_finalize_runs_even_when_the_consumer_is_cancelled() -> None:
    """THE test. Cancel mid-stream; the ledger write must still happen.

    Reddens without the shield in StreamRelay.finalize: the finalizer's await re-raises the
    active cancellation and the usage is never recorded.
    """
    recorder = _Recorder()
    relay = StreamRelay(chunks=_slow_stream(50), finalizer=recorder)

    async def consume() -> None:
        async for _ in relay.relay():
            pass

    with anyio.move_on_after(0.12):  # cancels the consumer part-way through
        await consume()

    assert len(recorder.calls) == 1, "finalization was lost to the cancellation"
    usage = recorder.calls[0]
    assert usage.completed is False  # no [DONE]: the stream was cut
    assert usage.provider_reported is False  # our own count of what got through
    assert usage.completion_tokens > 0, "tokens were burned and must be charged"


async def test_finalize_is_idempotent() -> None:
    recorder = _Recorder()
    relay = StreamRelay(chunks=_instant_stream([_delta("x ")]), finalizer=recorder)

    async for _ in relay.relay():
        pass
    await relay.finalize()
    await relay.finalize()

    assert len(recorder.calls) == 1


async def test_a_hanging_finalizer_cannot_hang_the_worker_forever() -> None:
    """The shield has a deadline: a stuck ledger write is logged, not waited on forever."""
    from llm_meter.streaming import relay as relay_module

    original = relay_module.FINALIZE_TIMEOUT_SECONDS
    relay_module.FINALIZE_TIMEOUT_SECONDS = 0.05
    try:
        stuck = _Recorder(delay=5.0)
        relay = StreamRelay(chunks=_instant_stream([_delta("x ")]), finalizer=stuck)
        with anyio.fail_after(2):  # the whole thing must finish well inside this
            async for _ in relay.relay():
                pass
        assert stuck.calls == []  # it never completed, and we did not wait for it
    finally:
        relay_module.FINALIZE_TIMEOUT_SECONDS = original


async def test_relay_forwards_bytes_verbatim() -> None:
    """The client asked the provider for a stream; re-encoding it would be a chance to
    change it. Parsing happens alongside, only to count."""
    recorder = _Recorder()
    odd = b'data: {"choices":[{"delta":{"content":"weird \\u00e9 spacing"}}]}\n\n'
    relay = StreamRelay(chunks=_instant_stream([odd]), finalizer=recorder)

    received = b"".join([chunk async for chunk in relay.relay()])

    assert received == odd


@pytest.mark.parametrize("chunk_size", [1, 3, 17])
async def test_arbitrary_upstream_chunking_does_not_change_the_charge(chunk_size: int) -> None:
    """The provider's framing is not our business: any chunking bills the same."""
    payload = _delta("one ") + _delta("two ") + b"data: [DONE]\n\n"
    pieces = [payload[i : i + chunk_size] for i in range(0, len(payload), chunk_size)]
    recorder = _Recorder()
    relay = StreamRelay(chunks=_instant_stream(pieces), finalizer=recorder)

    async for _ in relay.relay():
        pass

    assert recorder.calls[0].completion_tokens == 2
    assert recorder.calls[0].completed is True
