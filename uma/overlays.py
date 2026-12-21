"""Coordinate local announcements while the speakers keep their music streams."""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from typing import TYPE_CHECKING

from aiohttp import web
from music_assistant.models.player_protocol import NativeAnnouncementUnavailable
from music_assistant_models.enums import ContentType
from music_assistant_models.errors import AudioError, PlayerCommandFailed
from music_assistant_models.media_items import AudioFormat

if TYPE_CHECKING:
    from music_assistant.mass import MusicAssistant
    from music_assistant_models.player import PlayerMedia

    from .media import UmaMedia

# A speaker starts once it has 50 ten-millisecond PCM blocks or reaches EOF.
# Include the WAV header in this byte count to stay just below that threshold.
_PREFILL = 48_000
_STAGE_SECONDS = 4
# The two-minute firmware deadline runs from command acceptance. Reserve
# staging time plus a second for local playout lead and the final drain.
_MAX_CLIP_SECONDS = 120 - _STAGE_SECONDS - 1
_MONO = AudioFormat(
    content_type=ContentType.WAV, sample_rate=48000, bit_depth=16, channels=1
)


class GroupClip:
    """Stage an identical WAV on each speaker and release the final block together."""

    def __init__(self, audio: bytearray, count: int) -> None:
        self.audio = audio
        self._count = count
        self._fetching: set[int] = set()
        self._ready = asyncio.Event()
        self._release = asyncio.Event()
        self.started = False

    def abort_if_staging(self) -> None:
        if not self.started:
            self._release.set()

    async def serve(self, node_id: int, request: web.Request) -> web.StreamResponse:
        if node_id in self._fetching or self._release.is_set():
            raise web.HTTPGone()
        self._fetching.add(node_id)
        response = web.StreamResponse(headers={"Content-Type": "audio/wav"})
        response.content_length = len(self.audio)
        await response.prepare(request)
        split = min(_PREFILL, len(self.audio) - 1)
        await response.write(memoryview(self.audio)[:split])
        self._count -= 1
        if not self._count:
            self._ready.set()
        try:
            # Stay under the firmware's two-second HTTP read timeout.
            async with asyncio.timeout(1.5):
                await self._release.wait()
        except TimeoutError:
            self._release.set()
        if not self.started:
            # A truncated fixed-length response is an error, never a clean EOF
            # that could start a short clip after another member failed.
            if request.transport:
                request.transport.abort()
            return response
        # Queue the trigger block for every socket before any large tail.
        tail = memoryview(self.audio)[split:]
        await response.write(tail[:1024])
        if len(tail) > 1024:
            await asyncio.sleep(0)
            await response.write(tail[1024:])
        return response

    async def play(self, media: PlayerMedia, outputs: dict[UmaMedia, int]) -> None:
        failures: list[BaseException] = []

        async def play_one(output: UmaMedia, gain: int) -> None:
            try:
                await output.play_announcement(media, gain, self)
            except (Exception, asyncio.CancelledError) as err:
                if (
                    isinstance(err, asyncio.CancelledError)
                    and asyncio.current_task().cancelling()
                ):
                    raise
                if self.started:
                    # Do not cut off healthy rooms because one speaker failed.
                    failures.append(err)
                    return
                raise PlayerCommandFailed("Uma speaker left before playback") from err
            if not self.started:
                raise PlayerCommandFailed("Uma playback ended before release")

        try:
            async with asyncio.TaskGroup() as tasks:
                for output, gain in outputs.items():
                    tasks.create_task(play_one(output, gain))
                async with asyncio.timeout(_STAGE_SECONDS):
                    await self._ready.wait()
                # Let the final client's prefill drain onto the LAN before the
                # small write that tips all speakers into local rendering.
                await asyncio.sleep(0.06)
                if self._release.is_set():
                    raise TimeoutError
                self.started = True
                self._release.set()
        except ExceptionGroup as err:
            if not self.started:
                raise NativeAnnouncementUnavailable(
                    "Could not stage every Uma overlay"
                ) from err
            raise PlayerCommandFailed(
                "An Uma group overlay failed during playback"
            ) from err
        finally:
            self._release.set()
        if failures:
            raise PlayerCommandFailed(
                "Uma overlay failed in one or more rooms"
            ) from failures[0]


class _Batch:
    """MA dispatches one call per logical group member under a shared group lock."""

    def __init__(self, members: set[str]) -> None:
        self.members = members
        self.outputs: dict[UmaMedia, int] = {}
        self.ready = asyncio.Event()
        self.task: asyncio.Task[None] | None = None
        self.clip: GroupClip | None = None
        self.detached = False

    async def play(self, mass: MusicAssistant, media: PlayerMedia) -> None:
        try:
            async with asyncio.timeout(5):
                await self.ready.wait()
            if self.detached:
                raise NativeAnnouncementUnavailable("Uma speaker detached")
            audio = bytearray()
            async with (
                asyncio.timeout(30),
                aclosing(mass.streams.get_stream(media, _MONO)) as stream,
            ):
                async for chunk in stream:
                    audio.extend(chunk)
                    if len(audio) > _MAX_CLIP_SECONDS * _MONO.pcm_sample_size:
                        raise NativeAnnouncementUnavailable(
                            "Clip exceeds the Uma overlay limit"
                        )
        except (AudioError, OSError) as err:
            raise NativeAnnouncementUnavailable(
                "Could not prepare the Uma group announcement"
            ) from err
        if not audio:
            raise NativeAnnouncementUnavailable("No audio for Uma group announcement")
        if self.detached:
            raise NativeAnnouncementUnavailable("Uma speaker detached")
        self.clip = GroupClip(audio, len(self.outputs))
        await self.clip.play(media, self.outputs)


class GroupOverlays:
    """Gather the physical speakers for one MA group announcement or stereo pair."""

    def __init__(self, mass: MusicAssistant) -> None:
        self.mass = mass
        self._groups: dict[str, _Batch] = {}

    def detach(self, output: UmaMedia) -> None:
        # A player can detach before the render finishes, when there is
        # no local announcement task for UmaMedia.close() to cancel yet.
        for batch in self._groups.values():
            if output in batch.outputs:
                batch.detached = True
                batch.ready.set()
                if batch.clip:
                    batch.clip.abort_if_staging()

    async def play(
        self,
        group_id: str | None,
        player_id: str,
        media: PlayerMedia,
        outputs: dict[UmaMedia, int],
    ) -> None:
        key = group_id or player_id
        if (batch := self._groups.get(key)) is None:
            if group_id:
                group = self.mass.players.get_player(group_id)
                if not group:
                    raise NativeAnnouncementUnavailable(
                        "Uma announcement group disappeared"
                    )
                members = {
                    p.player_id for p in self.mass.players.iter_group_members(group)
                }
            else:
                members = {player_id}
            if player_id not in members:
                raise NativeAnnouncementUnavailable("Uma announcement group changed")
            batch = self._groups[key] = _Batch(members)
            batch.task = asyncio.create_task(batch.play(self.mass, media))
        if player_id not in batch.members:
            raise PlayerCommandFailed("Duplicate Uma announcement member")
        batch.members.remove(player_id)
        batch.outputs.update(outputs)
        if not batch.members:
            batch.ready.set()
        try:
            # Cancellation of any member before release cancels the entire clip.
            assert batch.task is not None
            await batch.task
        finally:
            if self._groups.get(key) is batch:
                del self._groups[key]
