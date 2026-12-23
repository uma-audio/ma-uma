"""One wake at a time over the speaker's native TCP voice stream."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from typing import Any

from google.protobuf.message import DecodeError  # type: ignore[import-untyped]

from ._device import pb
from .errors import AckStatus, CommandRejected, CommandUncertain, NodeUnavailable, UmaError
from .models import SpeakerInfo

_VERSION = 1
_RENEW = 1.0
_TIMEOUT = 3.0
_REQUEST_TIMEOUT = 2.0
_MAX_PACKET = 1056
# Allow a full five-second pre-roll plus a second of live speech at 8 ms per frame.
_MAX_CHUNKS = 750


def _send(writer: asyncio.StreamWriter, **fields: int) -> None:
    data = pb.VoicePacket(version=_VERSION, **fields).SerializeToString()
    writer.write(len(data).to_bytes(4, "little") + data)


async def _receive(reader: asyncio.StreamReader) -> Any:
    size = int.from_bytes(await reader.readexactly(4), "little")
    if not 0 < size <= _MAX_PACKET:
        raise UmaError("Invalid voice frame size")
    packet = pb.VoicePacket.FromString(await reader.readexactly(size))
    if packet.version != _VERSION:
        raise UmaError("Missing or incompatible voice version")
    return packet


class VoiceRun:
    """A wake and its optional 16 kHz mono S16LE stream. Requested wakes have no phrase."""

    def __init__(self, wake_word: str, run_id: int, writer: asyncio.StreamWriter) -> None:
        self.wake_word = wake_word
        self._id = run_id
        self._writer = writer
        self._audio: asyncio.Queue[bytes] = asyncio.Queue(maxsize=_MAX_CHUNKS)
        self._accepted = False
        self._stopped = False

    async def audio(self) -> AsyncIterator[bytes]:
        """Accept on first read and yield raw PCM until capture stops."""
        if self._accepted or self._stopped:
            raise RuntimeError("Voice audio can only be opened once per wake")
        self._accepted = True
        _send(self._writer, run_id=self._id, accept=True)
        while chunk := await self._audio.get():
            yield chunk

    def stop(self) -> None:
        """End microphone capture while keeping the run open for a reply."""
        if self._accepted and not self._stopped:
            _send(self._writer, run_id=self._id, stop=True)
            self._discard_audio()

    def _discard_audio(self) -> None:
        self._stopped = True
        while not self._audio.empty():
            self._audio.get_nowait()
        self._audio.put_nowait(b"")

    def _feed(self, pcm: bytes) -> None:
        if not self._accepted or not 0 < len(pcm) <= 1024 or len(pcm) % 2:
            raise UmaError("Invalid voice audio")
        if not self._stopped:  # Frames already in flight can cross stop.
            if self._audio.full():
                raise UmaError("Voice consumer fell behind")
            self._audio.put_nowait(pcm)


class VoiceSubscription:
    """One speaker connection with at most one outstanding wake request."""

    def __init__(
        self,
        info: SpeakerInfo,
        on_wake: Callable[[VoiceRun], Awaitable[None]],
        current: Callable[[], bool],
    ) -> None:
        self._info = info
        self._on_wake = on_wake
        self._current = current
        self._writer: asyncio.StreamWriter | None = None
        self._run: VoiceRun | None = None
        self._handler: asyncio.Future[None] | None = None
        self._request_id = 0
        self._deadline = 0.0
        self._pending: asyncio.Future[None] | None = None

    async def request_voice_input(self) -> None:
        node_id = self._info.node_id
        if self._writer is None or not self._current():
            raise NodeUnavailable(node_id)
        if self._pending is not None or self._handler is not None:
            raise CommandRejected(node_id, AckStatus.BUSY, detail="Voice input is busy")

        loop = asyncio.get_running_loop()
        self._request_id = self._request_id % 0xFFFFFFFF + 1
        self._pending = loop.create_future()
        self._deadline = loop.time() + _REQUEST_TIMEOUT
        timer = loop.call_at(self._deadline, self._expire_request)
        try:
            _send(self._writer, request_id=self._request_id, request_voice_input=True)
            await self._pending
        except OSError as exc:
            raise NodeUnavailable(node_id) from exc
        finally:
            timer.cancel()
            self._pending = None

    def _expire_request(self) -> None:
        if self._pending is not None and not self._pending.done():
            self._pending.set_exception(
                CommandUncertain(self._info.node_id, detail="Voice input request timed out")
            )

    def _response(self, request_id: int) -> asyncio.Future[None] | None:
        if request_id != self._request_id or self._pending is None or self._pending.done():
            return None
        # A queued frame can run before an overdue timer on a busy event loop.
        if asyncio.get_running_loop().time() >= self._deadline:
            self._expire_request()
            return None
        return self._pending

    def _handle(self, packet: Any) -> None:
        writer = self._writer
        if writer is None or packet.node_id:
            raise UmaError("Invalid voice identity")

        if packet.rejected:
            if not packet.request_id or packet.run_id:
                raise UmaError("Invalid voice input rejection")
            if pending := self._response(packet.request_id):
                pending.set_exception(
                    CommandRejected(
                        self._info.node_id, AckStatus.FAILED, detail="Speaker rejected voice input"
                    )
                )
            return
        if not packet.run_id:
            raise UmaError("Invalid voice identity")

        if packet.HasField("wake"):
            if (
                self._handler is not None
                or bool(packet.wake) == bool(packet.request_id)
                or len(packet.wake.encode()) > 31
            ):
                raise UmaError("Invalid voice wake")
            self._run = VoiceRun(packet.wake, packet.run_id, writer)
            if packet.request_id:
                pending = self._response(packet.request_id)
                if pending is None:
                    # Decline late wakes and retain the ID for a crossing speaker abort.
                    self._run._discard_audio()
                    _send(writer, run_id=packet.run_id, finish=True)
                    return
                pending.set_result(None)
            self._handler = asyncio.ensure_future(self._on_wake(self._run))
        elif packet.request_id or self._run is None or packet.run_id != self._run._id:
            raise UmaError("Unexpected voice run")
        elif packet.pcm:
            self._run._feed(packet.pcm)
        elif packet.finish:
            self._run._discard_audio()
            self._run = None
            if self._handler is not None:
                self._handler.cancel()
        else:
            raise UmaError("Invalid voice payload")

    async def listen(self, host: str, on_connected: Callable[[], None] | None) -> None:
        """Keep reading control frames while a handler consumes audio or plays a reply."""
        loop = asyncio.get_running_loop()
        writer = None
        receiving: asyncio.Task[Any] | None = None
        try:
            async with asyncio.timeout(_TIMEOUT):
                reader, writer = await asyncio.open_connection(host, self._info.voice_port)
            if not self._current():
                raise NodeUnavailable(self._info.node_id)
            renew = loop.time()
            expires = renew + _TIMEOUT
            while True:
                now = loop.time()
                if now >= renew:
                    _send(writer, subscribe=True, node_id=self._info.node_id)
                    async with asyncio.timeout_at(expires):
                        await writer.drain()
                    renew = now + _RENEW

                if receiving is None:
                    receiving = asyncio.create_task(_receive(reader))
                pending: set[asyncio.Future[Any]] = {receiving}
                if self._handler is not None:
                    pending.add(self._handler)
                await asyncio.wait(
                    pending,
                    timeout=min(renew, expires) - loop.time(),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if loop.time() >= expires or not self._current():
                    raise NodeUnavailable(self._info.node_id)
                if receiving.done():
                    packet = receiving.result()
                    receiving = None
                    if packet.subscribe:
                        if (
                            packet.run_id
                            or packet.request_id
                            or packet.node_id != self._info.node_id
                        ):
                            raise UmaError("Invalid voice subscription")
                        if self._writer is None:
                            self._writer = writer
                            if on_connected:
                                on_connected()
                        expires = loop.time() + _TIMEOUT
                    else:
                        self._handle(packet)

                if self._handler is not None and self._handler.done():
                    if self._run is not None:
                        # Keep the stopped ID until the next wake to drain in-flight frames.
                        self._run._discard_audio()
                        _send(writer, run_id=self._run._id, finish=True)
                    if not self._handler.cancelled():
                        self._handler.result()
                    self._handler = None
        except (OSError, asyncio.IncompleteReadError, DecodeError) as exc:
            raise NodeUnavailable(self._info.node_id) from exc
        finally:
            self._writer = None
            if self._pending is not None and not self._pending.done():
                self._pending.set_exception(NodeUnavailable(self._info.node_id))
            if writer is not None:
                writer.close()
            if self._run is not None:
                self._run._discard_audio()
            tasks = [task for task in (receiving, self._handler) if task is not None]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if writer is not None:
                with suppress(OSError):
                    await writer.wait_closed()
