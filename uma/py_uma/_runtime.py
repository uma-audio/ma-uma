"""Private assembly point and operation contracts for the async facade."""

from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from zeroconf import Zeroconf
from zeroconf.asyncio import AsyncZeroconf

from ._nodes import NodeDirectory
from .diagnostics import Diagnostics
from .errors import AckStatus
from .models import (
    CodecSettings,
    Endpoint,
    GroupChange,
    MediaOperation,
    MediaStatus,
    NodeId,
    NodeSettings,
    NodeSnapshot,
    Source,
    SourceAction,
)

if TYPE_CHECKING:
    from ._speaker import SpeakerControl


@dataclass(frozen=True, slots=True)
class ClientConfig:
    installation_id: NodeId
    discover: bool
    endpoints: tuple[Endpoint, ...]
    zeroconf: AsyncZeroconf | Zeroconf | None


@dataclass(frozen=True, slots=True)
class CommandAck:
    request_id: int
    status: AckStatus
    revision: int | None
    application: bytes
    watch: tuple[int, int] | None = None
    sent_at: float | None = None


class Transport(Protocol):
    async def command(
        self,
        node_id: NodeId,
        endpoint: Endpoint,
        request: tuple[int, bytes],
        *,
        timeout: float,
        expected_watch: tuple[int, int] | None = None,
        retry_busy_until: float | None = None,
    ) -> CommandAck: ...


class Discovery(Protocol):
    async def connect(
        self, endpoint: Endpoint, *, expected_node_id: NodeId | None, timeout: float
    ) -> NodeSnapshot: ...


class Player(Protocol):
    async def join(self, node_id: NodeId, leader_id: NodeId, *, timeout: float) -> GroupChange: ...

    async def leave(self, node_id: NodeId, *, timeout: float) -> GroupChange: ...

    async def unpair(self, node_id: NodeId, *, timeout: float) -> NodeSnapshot: ...

    async def release_orphan(self, node_id: NodeId, *, timeout: float) -> NodeSnapshot: ...

    async def set_single_speaker(
        self, leader_id: NodeId, enabled: bool, *, timeout: float
    ) -> NodeSnapshot: ...

    async def set_volume(
        self, node_id: NodeId, *, level: float | None, muted: bool | None, timeout: float
    ) -> NodeSnapshot: ...

    async def set_group_volume(
        self, node_id: NodeId, level: float, *, timeout: float
    ) -> NodeSnapshot: ...

    def active_source(self, node_id: NodeId) -> Source | None: ...

    async def source_action(
        self, node_id: NodeId, action: SourceAction, *, timeout: float
    ) -> NodeSnapshot: ...

    async def set_source_priority(
        self, node_id: NodeId, source_id: int, priority: int, *, timeout: float
    ) -> NodeSnapshot: ...

    async def set_codec(
        self, node_id: NodeId, settings: CodecSettings, *, timeout: float
    ) -> NodeSnapshot: ...

    async def set_settings(
        self, node_id: NodeId, settings: NodeSettings, *, timeout: float
    ) -> NodeSnapshot: ...

    async def flush(self, node_id: NodeId, *, timeout: float) -> NodeSnapshot: ...


class Media(Protocol):
    async def play_music(
        self, node_id: NodeId, url: str, *, operation_id: str | None, timeout: float
    ) -> MediaOperation: ...

    async def announce(
        self,
        node_id: NodeId,
        url: str,
        *,
        operation_id: str | None,
        gain: int | None,
        timeout: float,
    ) -> MediaOperation: ...

    async def media_status(self, operation: MediaOperation, *, timeout: float) -> MediaStatus: ...

    async def stop_media(self, operation: MediaOperation, *, timeout: float) -> MediaStatus: ...

    async def pause_music(self, operation: MediaOperation, *, timeout: float) -> MediaStatus: ...

    async def resume_music(self, operation: MediaOperation, *, timeout: float) -> MediaStatus: ...


@dataclass(frozen=True, slots=True)
class Runtime:
    transport: Transport | None = None
    discovery: Discovery | None = None
    player: Player | None = None
    media: Media | None = None
    diagnostics: Diagnostics | None = None
    speaker: "SpeakerControl | None" = None


@asynccontextmanager
async def open_runtime(config: ClientConfig, nodes: NodeDirectory) -> AsyncIterator[Runtime]:
    """Open the shared transport and attach its event-loop consumers."""
    from ._diagnostics import DiagnosticsController
    from ._discovery import open_discovery
    from ._media import DeviceMedia
    from ._player import PlayerControl
    from ._speaker import SpeakerControl
    from ._transport import AsyncTransport

    async with AsyncExitStack() as stack:
        transport = await stack.enter_async_context(AsyncTransport.open(config.installation_id))
        player = PlayerControl(transport, nodes)
        discovery = await stack.enter_async_context(
            open_discovery(config, nodes, transport, attach=player.attach)
        )
        diagnostics = DiagnosticsController(transport, nodes, discovery)
        stack.callback(diagnostics.close)
        yield Runtime(
            transport=transport,
            discovery=discovery,
            player=player,
            media=DeviceMedia(transport, nodes, discovery.current_watch),
            diagnostics=diagnostics,
            speaker=SpeakerControl(transport, nodes, discovery.current_watch, diagnostics),
        )
