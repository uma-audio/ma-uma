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

from .py_uma import (
    AckStatus,
    Availability,
    CommandRejected,
    CommandUncertain,
    MediaState,
    MediaStatus,
    NodeUnavailable,
    UmaError,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from music_assistant.mass import MusicAssistant
    from music_assistant_models.player import PlayerMedia

    from .py_uma import MediaOperation, NodeId, UmaClient


class _BondStart:
    """Keep the first speaker from playing while another is still accepting the clip."""

    def __init__(self, members: int) -> None:
        self._remaining = members
        self._ready: asyncio.Future[bool] = asyncio.get_running_loop().create_future()

    def accepted(self) -> None:
        self._remaining -= 1
        if not self._remaining and not self._ready.done():
            self._ready.set_result(True)

    def abort(self) -> None:
        if not self._ready.done():
            self._ready.set_result(False)

    async def wait(self) -> bool:
        return await asyncio.shield(self._ready)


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
        start: _BondStart | None = None,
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
            if start and not await start.wait():
                raise web.HTTPServiceUnavailable()
            response = web.StreamResponse(headers={"Content-Type": "audio/wav"})
            try:
                await response.prepare(request)
            except ConnectionError:
                return response
            async with aclosing(
                streams.get_stream(media, fmt, self._protocol_id)
            ) as audio:
                async for chunk in audio:
                    try:
                        await response.write(chunk)
                    except ConnectionError:
                        break
            return response

        routes.callback(streams.register_dynamic_route(path, serve, method="GET"))
        return f"{streams.base_url}{path}"

    def _announcement_targets(self) -> tuple[NodeId, ...]:
        """Address the saved bond, which may be part of a larger playback group."""
        node = self._client.get_node(self._node_id)
        if (
            node is None
            or node.availability is not Availability.ONLINE
            or node.single_speaker is None
        ):
            raise NodeUnavailable(self._node_id)
        bond = node.topology
        if not node.single_speaker and not (bond and bond.representative):
            return (self._node_id,)
        if not bond or bond.representative != self._node_id:
            raise PlayerCommandFailed("Uma bond membership is unavailable")
        for member_id in bond.members:
            member = (
                node if member_id == self._node_id else self._client.get_node(member_id)
            )
            if member is None or member.availability is not Availability.ONLINE:
                raise NodeUnavailable(member_id)
            if (
                not member.single_speaker
                or not member.topology
                or member.topology.status == "pending"
                or member.topology.representative != self._node_id
                or set(member.topology.members) != set(bond.members)
            ):
                raise PlayerCommandFailed(
                    f"Uma node {member_id:016x} has not confirmed the bond"
                )
        return bond.members

    async def _announce(self, media: PlayerMedia, gain: int | None) -> None:
        targets = self._announcement_targets()
        with ExitStack() as routes:
            start = _BondStart(len(targets)) if len(targets) > 1 else None
            if start:
                routes.callback(start.abort)
            url = self._clip_url(media, routes, channels=1, start=start)
            try:
                async with asyncio.TaskGroup() as group:
                    for node_id in targets:
                        group.create_task(self._play_clip(node_id, url, gain, start))
            except ExceptionGroup as errors:
                # MA reports one command error for the logical player.
                raise errors.exceptions[0] from None

    async def _play_clip(
        self, node_id: NodeId, url: str, gain: int | None, start: _BondStart | None
    ) -> None:
        submission = asyncio.create_task(self._client.announce(node_id, url, gain=gain))
        status = None
        try:
            # Keep the operation handle even if a sibling fails during submission.
            operation = await asyncio.shield(submission)
            if start:
                start.accepted()
            # Firmware caps an announcement at two minutes.
            async with asyncio.timeout(125):
                while True:
                    status = await self._client.media_status(operation)
                    if status.state.terminal:
                        break
                    await asyncio.sleep(0.2)
        except (CommandRejected, CommandUncertain) as err:
            if not err.detail:
                raise
            raise PlayerCommandFailed(
                f"Uma announcement failed on {node_id:016x}: {err.detail}"
            ) from err
        except TimeoutError as err:
            raise PlayerCommandFailed("Uma announcement timed out") from err
        finally:
            # A stopped speaker may be waiting for HTTP headers before it can exit.
            if start:
                start.abort()
            if status is None or not status.state.terminal:
                with suppress(UmaError):
                    try:
                        operation = await submission
                    except CommandUncertain as err:
                        operation = err.operation
                    if operation:
                        await self._client.stop_media(operation)
        if status.state != MediaState.FINISHED:
            raise PlayerCommandFailed(
                f"Uma announcement failed on {node_id:016x}: {status.error or status.state}"
            )

    async def play_announcement(
        self, announcement: PlayerMedia, gain: int | None = None
    ) -> None:
        """Wait for all local overlays without replacing the music operation."""
        if self._announcement:
            raise PlayerCommandFailed("Uma announcement already playing")
        self._announcement = asyncio.create_task(self._announce(announcement, gain))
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
