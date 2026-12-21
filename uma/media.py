"""Play Music Assistant streams and local announcements on Uma speakers."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack, aclosing, suppress
from functools import partial
from typing import TYPE_CHECKING
from uuid import uuid4

from aiohttp import web
from music_assistant_models.enums import ContentType, MediaType
from music_assistant_models.errors import PlayerCommandFailed
from music_assistant_models.media_items import AudioFormat

from .py_uma import AckStatus, CommandRejected, MediaState, MediaStatus, UmaError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from music_assistant.mass import MusicAssistant
    from music_assistant_models.player import PlayerMedia

    from .overlays import GroupClip
    from .py_uma import MediaOperation, NodeId, UmaClient


class UmaMedia:
    """Keep music controls tied to the accepting speaker across group changes."""

    def __init__(
        self, mass: MusicAssistant, client: UmaClient, node_id: NodeId, protocol_id: str
    ) -> None:
        self._mass = mass
        self._client = client
        self._node_id = node_id
        self._protocol_id = protocol_id
        self._lock = asyncio.Lock()
        self._routes = ExitStack()
        self._announcement: asyncio.Task[None] | None = None
        self.current_media: PlayerMedia | None = None
        self.status: MediaStatus | None = None

    @property
    def operation(self) -> MediaOperation | None:
        return self.status.operation if self.status else None

    def _clear(self) -> None:
        self._routes.close()
        self.current_media = None
        self.status = None

    async def play_media(self, media: PlayerMedia) -> None:
        """Start a queue, source, or group stream in the protocol's output format."""
        async with self._lock:
            with ExitStack() as routes:
                if media.media_type == MediaType.ANNOUNCEMENT:
                    # MA plays a synchronized group announcement as ordinary music.
                    url = self._clip_url(media, routes, channels=2)
                else:
                    url = await self._mass.streams.resolve_stream_url(
                        self._protocol_id, media
                    )
                # Automatic replacement only covers the same control session.
                await self._command_locked(self._client.stop_media)
                operation = await self._client.play_music(self._node_id, url)
                self._routes = routes.pop_all()
                self.current_media = media
                self.status = MediaStatus(operation, MediaState.ACCEPTED, 0)

    async def _command_locked(
        self, command: Callable[[MediaOperation], Awaitable[MediaStatus]]
    ) -> MediaStatus | None:
        if not (operation := self.operation):
            return None
        try:
            status = await command(operation)
        except CommandRejected as err:
            # The speaker forgets completed operations and loses history on reboot.
            if err.status != AckStatus.FAILED or err.device_error != 261:
                raise
            self._clear()
            return None
        if status.state.terminal:
            self._clear()
        else:
            self.status = status
        return status

    async def poll(self) -> MediaStatus | None:
        """Refresh the music position without queuing polls behind controls."""
        if self._lock.locked():
            return self.status
        async with self._lock:
            return await self._command_locked(
                partial(self._client.media_status, timeout=1.0)
            )

    async def pause(self) -> None:
        async with self._lock:
            await self._command_locked(self._client.pause_music)
            if self.operation is None:
                raise PlayerCommandFailed("Uma music has ended")

    async def play(self) -> None:
        async with self._lock:
            await self._command_locked(self._client.resume_music)
            if self.operation is None:
                raise PlayerCommandFailed("Uma music has ended")

    async def stop(self) -> None:
        async with self._lock:
            await self._command_locked(self._client.stop_media)

    def _clip_url(
        self,
        media: PlayerMedia,
        routes: ExitStack,
        *,
        channels: int,
        clip: GroupClip | None = None,
    ) -> str:
        """Serve the MA chime and clip in the exact WAV format the speaker accepts."""
        if not media.custom_data:
            raise PlayerCommandFailed("Missing announcement data")
        streams = self._mass.streams
        path = f"/uma/{uuid4().hex}.wav"
        fmt = AudioFormat(
            content_type=ContentType.WAV,
            sample_rate=48000,
            bit_depth=16,
            channels=channels,
        )

        async def serve(request: web.Request) -> web.StreamResponse:
            if clip is not None:
                return await clip.serve(self._node_id, request)
            response = web.StreamResponse(headers={"Content-Type": "audio/wav"})
            await response.prepare(request)
            async with aclosing(
                streams.get_stream(media, fmt, self._protocol_id)
            ) as audio:
                async for chunk in audio:
                    await response.write(chunk)
            return response

        routes.callback(streams.register_dynamic_route(path, serve, method="GET"))
        return f"{streams.base_url}{path}"

    async def _announce(
        self, media: PlayerMedia, gain: int, clip: GroupClip | None
    ) -> None:
        with ExitStack() as routes:
            url = self._clip_url(media, routes, channels=1, clip=clip)
            operation = await self._client.announce(self._node_id, url, gain=gain)
            await self._wait_for_clip(operation, clip)

    async def _wait_for_clip(
        self, operation: MediaOperation, clip: GroupClip | None
    ) -> None:
        status = None
        try:
            # Firmware caps an announcement at two minutes.
            async with asyncio.timeout(125):
                while True:
                    status = await self._client.media_status(operation)
                    if status.state.terminal:
                        break
                    await asyncio.sleep(0.2)
        except TimeoutError as err:
            raise PlayerCommandFailed("Uma announcement timed out") from err
        finally:
            # A stop can take multiple UDP retries. Block all staged HTTP
            # responses before waiting for that acknowledgement.
            if clip is not None:
                clip.abort_if_staging()
            if status is None or not status.state.terminal:
                with suppress(UmaError):
                    await self._client.stop_media(operation)
        if status.state != MediaState.FINISHED:
            raise PlayerCommandFailed(
                f"Uma announcement failed: {status.error or status.state}"
            )

    async def play_announcement(
        self, announcement: PlayerMedia, gain: int = 100, clip: GroupClip | None = None
    ) -> None:
        """Wait for this speaker's overlay without replacing the music operation."""
        if self._announcement:
            raise PlayerCommandFailed("Uma announcement already playing")
        self._announcement = asyncio.create_task(
            self._announce(announcement, gain, clip)
        )
        try:
            await self._announcement
        finally:
            self._announcement = None

    async def close(self) -> None:
        """Release active operations and stream routes when the protocol detaches."""
        if task := self._announcement:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        try:
            await self.stop()
        finally:
            self._clear()
