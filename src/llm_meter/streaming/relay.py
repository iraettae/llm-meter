"""Relay the provider's stream to the client without losing the accounting when it is cut.

This is the module the whole streaming release exists for, and the shape is dictated by three
facts measured against a real uvicorn (docs/notes/sse-cancellation.md):

1. **Only `receive()` sees a disconnect.** `send()` after the client is gone returns without
   raising, so "catch the error from writing" detects nothing. The ASGI server's own listener
   task notices and cancels us; our job is to survive that cancellation correctly.

2. **A cancelled generator's `finally` cannot simply `await`.** Cancellation is still active
   inside it, so the first unshielded await re-raises immediately and the finalization is
   lost, which is precisely the money we were trying not to lose. Everything in `finalize`
   runs inside `anyio.CancelScope(shield=True)`, with a hard timeout so a shield cannot become
   a hang.

3. **Relaying needs a real checkpoint per chunk.** Because `send()` returns instantly once the
   client is gone, a loop with no await never yields to the event loop, the disconnect
   listener never gets scheduled, and the worker spins at 100% CPU forever. `anyio.sleep(0)`
   after each chunk is that checkpoint. It looks like a no-op and is not one.

The relay never charges from inside the generator. It accumulates, and `finalize` is called
once by the owner of the response, shielded.
"""

from collections.abc import AsyncIterator, Awaitable, Callable

import anyio
import anyio.lowlevel

from llm_meter.observability import get_logger
from llm_meter.streaming.accounting import StreamAccounting, StreamUsage
from llm_meter.streaming.parser import SseParser

__all__ = ["StreamRelay"]

#: A shield without a deadline is a hang waiting to happen. Finalization is a couple of
#: database round trips; five seconds is generous and still bounded.
FINALIZE_TIMEOUT_SECONDS = 5.0

_log = get_logger("llm_meter.streaming")


class StreamRelay:
    """Wraps an open upstream byte stream: yields it onward, counts it, finalizes once."""

    def __init__(
        self,
        *,
        chunks: AsyncIterator[bytes],
        finalizer: Callable[[StreamUsage], Awaitable[None]],
    ) -> None:
        self._chunks = chunks
        self._finalizer = finalizer
        self._parser = SseParser()
        self._accounting = StreamAccounting()
        self._finalized = False

    async def relay(self) -> AsyncIterator[bytes]:
        """Yield the provider's bytes to the client, counting on the way past.

        Bytes are forwarded verbatim rather than re-serialised from parsed events: the client
        asked the provider for a stream, and re-encoding it would be a chance to change it.
        Parsing happens alongside, only to count.
        """
        try:
            async for chunk in self._chunks:
                for event in self._parser.feed(chunk):
                    self._accounting.feed(event)
                yield chunk
                # The checkpoint from fact 3. Without it a disconnected client means a busy
                # loop that never lets the disconnect listener run.
                await anyio.lowlevel.checkpoint()
        finally:
            await self.finalize()

    async def finalize(self) -> None:
        """Charge for what was streamed. Safe to call twice; runs even under cancellation.

        The shield is the point: at this moment the task is usually already cancelled because
        the client went away, and an unshielded await here would re-raise before the ledger
        was written.
        """
        if self._finalized:
            return
        self._finalized = True
        usage = self._accounting.usage()
        with anyio.CancelScope(shield=True):
            with anyio.move_on_after(FINALIZE_TIMEOUT_SECONDS):
                await self._finalizer(usage)
                return
        # Reaching here means the deadline fired: the ledger write did not complete. Say so
        # loudly, because it is the one case where money moved and the record did not.
        _log.error(
            "stream_finalize_timed_out",
            completion_tokens=usage.completion_tokens,
            provider_reported=usage.provider_reported,
            completed=usage.completed,
        )

    @property
    def usage(self) -> StreamUsage:
        return self._accounting.usage()
