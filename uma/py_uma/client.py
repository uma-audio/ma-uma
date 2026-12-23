"""Async provider interface for one controller installation."""

from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Self
from uuid import uuid4

from zeroconf import Zeroconf
from zeroconf.asyncio import AsyncZeroconf

from ._nodes import NodeDirectory
from ._runtime import ClientConfig, Media, Player, Runtime, open_runtime
from ._speaker import SpeakerControl
from .diagnostics import Diagnostics
from .models import (
    Artwork,
    CodecSettings,
    Endpoint,
    GroupChange,
    MediaOperation,
    MediaStatus,
    NodeId,
    NodeSettings,
    NodeSnapshot,
    PlayerAction,
    PlayerState,
    Source,
    SourceAction,
    SpeakerCatalog,
    SpeakerInfo,
    SpeakerResult,
    SpeakerSnapshot,
)
from .voice import VoiceRun

_MAX_NODE_ID = (1 << 64) - 1


class UmaClient:
    """Control speakers from a single event loop inside an async context."""

    def __init__(
        self,
        *,
        installation_id: NodeId | None = None,
        discover: bool = True,
        endpoints: Iterable[Endpoint] = (),
        zeroconf: AsyncZeroconf | Zeroconf | None = None,
    ) -> None:
        if installation_id is None:
            installation_id = uuid4().int & _MAX_NODE_ID
        if not 1 <= installation_id <= _MAX_NODE_ID:
            raise ValueError("installation ID must be a nonzero unsigned 64-bit integer")
        self._config = ClientConfig(installation_id, discover, tuple(endpoints), zeroconf)
        self._directory = NodeDirectory()
        self._context: AbstractAsyncContextManager[Runtime] | None = None
        self._runtime: Runtime | None = None

    @property
    def installation_id(self) -> NodeId:
        """Persist this ID to identify the same controller after a process restart."""
        return self._config.installation_id

    def _open_runtime(self) -> AbstractAsyncContextManager[Runtime]:
        return open_runtime(self._config, self._directory)

    async def __aenter__(self) -> Self:
        if self._context is not None:
            raise RuntimeError("UmaClient can only be entered once")
        self._context = self._open_runtime()
        try:
            self._runtime = await self._context.__aenter__()
        except BaseException:
            self._directory.close()
            raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._runtime = None
        self._directory.close()
        if self._context is not None:
            await self._context.__aexit__(exc_type, exc, traceback)

    def _active(self) -> Runtime:
        if self._runtime is None:
            raise RuntimeError("UmaClient must be used inside an async context")
        return self._runtime

    def nodes(self) -> tuple[NodeSnapshot, ...]:
        """Return the latest snapshots in node ID order."""
        self._active()
        return self._directory.snapshots()

    def get_node(self, node_id: NodeId) -> NodeSnapshot | None:
        """Look up the latest snapshot of a physical node."""
        self._active()
        return self._directory.lookup(node_id)

    def watch_nodes(self) -> AsyncGenerator[tuple[NodeSnapshot, ...]]:
        """Yield the current snapshots and the latest view after changes."""
        self._active()
        return self._directory.changes()

    async def connect(
        self,
        endpoint: Endpoint,
        *,
        expected_node_id: NodeId | None = None,
        timeout: float = 8.0,
    ) -> NodeSnapshot:
        """Connect to a manual endpoint and wait for its initial snapshot."""
        discovery = self._active().discovery
        if discovery is None:
            raise NotImplementedError("Uma discovery is not implemented")
        return await discovery.connect(endpoint, expected_node_id=expected_node_id, timeout=timeout)

    def _player(self) -> Player:
        player = self._active().player
        if player is None:
            raise NotImplementedError("Uma player controls are not implemented")
        return player

    async def join(
        self, node_id: NodeId, leader_id: NodeId, *, timeout: float = 8.0
    ) -> GroupChange:
        """Join a standalone speaker or a bond representative to a playback leader."""
        return await self._player().join(node_id, leader_id, timeout=timeout)

    async def leave(self, node_id: NodeId, *, timeout: float = 8.0) -> GroupChange:
        """Detach a follower or dissolve the selected leader's group."""
        return await self._player().leave(node_id, timeout=timeout)

    async def unpair(self, node_id: NodeId, *, timeout: float = 8.0) -> NodeSnapshot:
        """Release a saved bond on its representative."""
        return await self._player().unpair(node_id, timeout=timeout)

    async def release_orphan(self, node_id: NodeId, *, timeout: float = 8.0) -> NodeSnapshot:
        """Explicitly recover an orphan whose representative is unreachable."""
        return await self._player().release_orphan(node_id, timeout=timeout)

    async def set_single_speaker(
        self, leader_id: NodeId, enabled: bool, *, timeout: float = 8.0
    ) -> NodeSnapshot:
        """Enable or disable single-speaker mode and confirm the leader's state."""
        return await self._player().set_single_speaker(leader_id, enabled, timeout=timeout)

    async def set_volume(
        self,
        node_id: NodeId,
        *,
        level: float | None = None,
        muted: bool | None = None,
        timeout: float = 3.0,
    ) -> NodeSnapshot:
        """Adjust the speaker's level or mute, shared in single-speaker mode."""
        return await self._player().set_volume(node_id, level=level, muted=muted, timeout=timeout)

    async def set_group_volume(
        self, node_id: NodeId, level: float, *, timeout: float = 3.0
    ) -> NodeSnapshot:
        """Scale group volumes or set the absolute level in single-speaker mode."""
        return await self._player().set_group_volume(node_id, level, timeout=timeout)

    def active_source(self, node_id: NodeId) -> Source | None:
        """Return the publisher's current source when verified by the latest snapshots."""
        return self._player().active_source(node_id)

    async def source_action(
        self, node_id: NodeId, action: SourceAction, *, timeout: float = 3.0
    ) -> NodeSnapshot:
        """Control the active source according to its reported capabilities."""
        return await self._player().source_action(node_id, action, timeout=timeout)

    async def set_source_priority(
        self, node_id: NodeId, source_id: int, priority: int, *, timeout: float = 3.0
    ) -> NodeSnapshot:
        return await self._player().set_source_priority(
            node_id, source_id, priority, timeout=timeout
        )

    async def set_codec(
        self, node_id: NodeId, settings: CodecSettings, *, timeout: float = 3.0
    ) -> NodeSnapshot:
        return await self._player().set_codec(node_id, settings, timeout=timeout)

    async def set_settings(
        self, node_id: NodeId, settings: NodeSettings, *, timeout: float = 3.0
    ) -> NodeSnapshot:
        return await self._player().set_settings(node_id, settings, timeout=timeout)

    async def flush(self, node_id: NodeId, *, timeout: float = 3.0) -> NodeSnapshot:
        return await self._player().flush(node_id, timeout=timeout)

    def _speaker(self) -> SpeakerControl:
        speaker = self._active().speaker
        if speaker is None:
            raise NotImplementedError("native speaker control is not implemented")
        return speaker

    async def speaker_info(self, node_id: NodeId, *, timeout: float = 3.0) -> SpeakerInfo:
        """Read the addressed speaker's player capabilities and catalog revision."""
        return await self._speaker().info(node_id, timeout=timeout)

    async def speaker_catalog(self, node_id: NodeId, *, timeout: float = 5.0) -> SpeakerCatalog:
        """Read the current speaker info and all features, reusing unchanged pages."""
        return await self._speaker().catalog(node_id, timeout=timeout)

    def watch_speaker(
        self, node_id: NodeId, *, timeout: float = 5.0
    ) -> AsyncGenerator[SpeakerSnapshot]:
        """Subscribe to complete speaker samples and refresh their catalog as needed.

        Close the generator when done. A denied feed or a full timeout without a
        fresh valid sample raises NodeUnavailable.
        """
        return self._speaker().watch(node_id, timeout=timeout)

    async def listen_voice(
        self,
        node_id: NodeId,
        on_wake: Callable[[VoiceRun], Awaitable[None]],
        *,
        on_connected: Callable[[], None] | None = None,
    ) -> None:
        """Subscribe to local and requested wakes until cancelled or disconnected.

        Read run.audio() to accept a wake. Return after any reply has finished.
        A speaker abort or disconnection cancels the in-progress handler.
        """
        await self._speaker().listen_voice(node_id, on_wake, on_connected)

    async def request_voice_input(self, node_id: NodeId) -> None:
        """Ask the subscribed speaker to wake and wait up to two seconds for confirmation.

        A confirmed wake goes to the existing listen_voice handler with an empty
        wake word. The handler decides whether to accept the audio as usual.
        """
        await self._speaker().request_voice_input(node_id)

    async def set_feature(
        self,
        node_id: NodeId,
        key: str,
        choice: str | int,
        *,
        catalog: SpeakerCatalog | None = None,
        timeout: float = 5.0,
    ) -> SpeakerResult:
        """Queue a selector token or index. Confirm the applied choice in watch_speaker."""
        return await self._speaker().set_feature(
            node_id, key, choice, catalog=catalog, timeout=timeout
        )

    async def player_state(self, node_id: NodeId, *, timeout: float = 3.0) -> PlayerState:
        """Read only the native player, including buffering and announcements."""
        return await self._speaker().player_state(node_id, timeout=timeout)

    async def player_command(
        self,
        node_id: NodeId,
        action: PlayerAction,
        *,
        volume: float | None = None,
        muted: bool | None = None,
        url: str | None = None,
        timeout: float = 3.0,
    ) -> SpeakerResult:
        """Send a native action to this speaker, without a provider operation ID."""
        return await self._speaker().player_command(
            node_id, action, volume=volume, muted=muted, url=url, timeout=timeout
        )

    def _media(self) -> Media:
        media = self._active().media
        if media is None:
            raise NotImplementedError("Uma media is not implemented")
        return media

    async def play_music(
        self,
        node_id: NodeId,
        url: str,
        *,
        operation_id: str | None = None,
        timeout: float = 3.0,
    ) -> MediaOperation:
        """Submit a URL to the selected node's current leader."""
        return await self._media().play_music(
            node_id, url, operation_id=operation_id, timeout=timeout
        )

    async def announce(
        self,
        node_id: NodeId,
        url: str,
        *,
        operation_id: str | None = None,
        gain: int | None = None,
        timeout: float = 3.0,
    ) -> MediaOperation:
        """Play an announcement on the selected physical speaker."""
        return await self._media().announce(
            node_id, url, operation_id=operation_id, gain=gain, timeout=timeout
        )

    async def media_status(self, operation: MediaOperation, *, timeout: float = 3.0) -> MediaStatus:
        """Query the physical node recorded in the operation handle."""
        return await self._media().media_status(operation, timeout=timeout)

    async def stop_media(self, operation: MediaOperation, *, timeout: float = 3.0) -> MediaStatus:
        """Stop an operation and confirm terminal state on its accepting node."""
        return await self._media().stop_media(operation, timeout=timeout)

    async def pause_music(self, operation: MediaOperation, *, timeout: float = 3.0) -> MediaStatus:
        return await self._media().pause_music(operation, timeout=timeout)

    async def resume_music(self, operation: MediaOperation, *, timeout: float = 3.0) -> MediaStatus:
        return await self._media().resume_music(operation, timeout=timeout)

    @property
    def diagnostics(self) -> Diagnostics:
        """Access optional diagnostics on the client's shared speaker connection."""
        diagnostics = self._active().diagnostics
        if diagnostics is None:
            raise NotImplementedError("Uma diagnostics are not implemented")
        return diagnostics

    async def fetch_artwork(
        self, node_id: NodeId, source_id: int, artwork: Artwork, *, timeout: float = 5.0
    ) -> bytes:
        """Fetch an image served in chunks by the speaker."""
        return await self.diagnostics.fetch_artwork(node_id, source_id, artwork, timeout=timeout)
