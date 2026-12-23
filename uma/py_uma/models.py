"""Immutable state reported by Uma nodes or by a media operation."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntFlag, StrEnum

type NodeId = int


@dataclass(frozen=True, slots=True)
class Endpoint:
    """Control address and optional audio port used when a follower joins."""

    host: str
    control_port: int = 4011
    audio_port: int | None = None

    def __post_init__(self) -> None:
        if not self.host or any(character.isspace() for character in self.host):
            raise ValueError("host must be an IPv4 address or hostname")
        if not 1 <= self.control_port <= 65535:
            raise ValueError("control port must be between 1 and 65535")
        if self.audio_port is not None and not 1 <= self.audio_port <= 65535:
            raise ValueError("audio port must be between 1 and 65535")


class Availability(StrEnum):
    UNKNOWN = "unknown"
    ONLINE = "online"
    STALE = "stale"
    OFFLINE = "offline"


class Role(StrEnum):
    STANDALONE = "standalone"
    LEADER = "leader"
    FOLLOWER = "follower"


class SourceCapability(IntFlag):
    PLAY = 1
    PAUSE = 2
    NEXT = 4
    PREVIOUS = 8
    METADATA = 16
    ARTWORK = 32


class SourceAction(StrEnum):
    PLAY = "play"
    PAUSE = "pause"
    NEXT = "next"
    PREVIOUS = "previous"


class SourceKind(StrEnum):
    OTHER = "other"
    BLUETOOTH = "bluetooth"


class PlaybackState(StrEnum):
    STOPPED = "stopped"
    PAUSED = "paused"
    PLAYING = "playing"


class Codec(StrEnum):
    FLAC = "flac"
    OPUS = "opus"


class ChannelSelection(StrEnum):
    MONO = "mono"
    LEFT = "left"
    RIGHT = "right"


class ClockSyncMode(StrEnum):
    BEATLOCK_FLOAT = "beatlock_float"
    BEATLOCK_FIXED = "beatlock_fixed"
    BOTH = "both"


@dataclass(frozen=True, slots=True)
class CodecSettings:
    codec: Codec
    bitrate_kbps: int | None = None
    complexity: int | None = None
    loss_percent: int | None = None
    fallback: bool | None = None


@dataclass(frozen=True, slots=True)
class NodeSettings:
    latency_ms: int | None = None
    channel_selection: ChannelSelection | None = None
    clock_sync: ClockSyncMode | None = None


@dataclass(frozen=True, slots=True)
class Volume:
    """Volume as a fraction between 0 and 1 and the current mute state."""

    level: float
    muted: bool


@dataclass(frozen=True, slots=True)
class Source:
    source_id: int
    name: str
    kind: SourceKind
    priority: int
    active: bool
    capabilities: SourceCapability
    latency_ms: int


@dataclass(frozen=True, slots=True)
class GroupMember:
    node_id: NodeId
    volume: Volume | None = None


@dataclass(frozen=True, slots=True)
class Artwork:
    revision: int
    url: str | None = None
    size: int | None = None
    content_type: str | None = None


@dataclass(frozen=True, slots=True)
class NowPlaying:
    state: PlaybackState
    source_id: int | None = None
    title: str | None = None
    artist: str | None = None
    album: str | None = None
    duration_ms: int | None = None
    position_ms: int | None = None
    artwork: Artwork | None = None


@dataclass(frozen=True, slots=True)
class GroupPeer:
    node_id: NodeId
    representative: NodeId | None


@dataclass(frozen=True, slots=True)
class GroupTopology:
    """Saved bond, playback route, owner-published names and last membership operation."""

    revision: int
    representative: NodeId | None
    members: tuple[NodeId, ...]
    leader_id: NodeId | None
    leader_instance: int
    capacity: int
    free_slots: int
    operation: int
    status: str
    playback: tuple[GroupPeer, ...]
    group_name: str | None = None
    bond_name: str | None = None

    @property
    def has_bonds(self) -> bool:
        return bool(self.representative or any(peer.representative for peer in self.playback))


@dataclass(frozen=True, slots=True)
class NodeSnapshot:
    """Latest state for a stable node ID, including last-known offline state.

    Optional state remains None until the node provides it. An empty members
    tuple represents a reported empty group. A follower's leader_id can refer
    to a node that has not been discovered.
    """

    node_id: NodeId
    name: str | None = None
    endpoint: Endpoint | None = None
    availability: Availability = Availability.UNKNOWN
    role: Role | None = None
    leader_id: NodeId | None = None
    members: tuple[GroupMember, ...] | None = None
    subscribed_to_leader: bool | None = None
    volume: Volume | None = None
    selected_source_id: int | None = None
    sources: tuple[Source, ...] | None = None
    playing: bool | None = None
    now_playing: NowPlaying | None = None
    codec: CodecSettings | None = None
    stream_codec: Codec | None = None
    settings: NodeSettings | None = None
    publisher_id: NodeId | None = None
    publisher_instance: int | None = None
    publisher_source: int | None = None
    single_speaker: bool | None = None
    leader_instance: int | None = None
    topology: GroupTopology | None = None


@dataclass(frozen=True, slots=True)
class GroupChange:
    """Readbacks confirming the change, plus IDs from any dissolved group."""

    node: NodeSnapshot
    leader: NodeSnapshot | None = None
    former_member_ids: tuple[NodeId, ...] = ()


class MediaKind(StrEnum):
    MUSIC = "music"
    ANNOUNCEMENT = "announcement"


class MediaState(StrEnum):
    ACCEPTED = "accepted"
    BUFFERING = "buffering"
    RENDERING = "rendering"
    PAUSED = "paused"
    STOPPING = "stopping"
    FINISHED = "finished"
    CANCELLED = "cancelled"
    FAILED = "failed"

    @property
    def terminal(self) -> bool:
        return self in (self.FINISHED, self.CANCELLED, self.FAILED)


@dataclass(frozen=True, slots=True)
class MediaOperation:
    """An operation ID scoped to the physical node that accepted it."""

    node_id: NodeId
    operation_id: str
    kind: MediaKind


@dataclass(frozen=True, slots=True)
class MediaStatus:
    operation: MediaOperation
    state: MediaState
    position_frames: int
    error: str | None = None


class PlayerAction(StrEnum):
    """Native actions on the addressed speaker, independent of provider operation IDs."""

    PLAY = "play"
    PAUSE = "pause"
    STOP = "stop"
    STOP_ANNOUNCEMENT = "stop_announcement"
    SET_VOLUME = "set_volume"
    VOLUME_UP = "volume_up"
    VOLUME_DOWN = "volume_down"
    SET_MUTED = "set_muted"
    PLAY_URL = "play_url"
    ANNOUNCE = "announce"


class SpeakerPlayback(StrEnum):
    UNKNOWN = "unknown"
    IDLE = "idle"
    BUFFERING = "buffering"
    PLAYING = "playing"
    PAUSED = "paused"
    ANNOUNCING = "announcing"


class SpeakerResult(StrEnum):
    ACCEPTED = "accepted"
    INVALID = "invalid"
    CONFLICT = "conflict"
    UNSUPPORTED = "unsupported"
    UNAVAILABLE = "unavailable"
    STALE_CATALOG = "stale_catalog"


class FeatureKind(StrEnum):
    NUMBER = "number"
    TEXT = "text"
    SELECT = "select"


class Quantity(StrEnum):
    TEMPERATURE = "temperature"
    HUMIDITY = "humidity"
    ILLUMINANCE = "illuminance"
    VOLTAGE = "voltage"
    CURRENT = "current"
    DURATION = "duration"


@dataclass(frozen=True, slots=True)
class MediaFormat:
    format: str
    sample_rate_hz: int
    channels: int
    bits_per_sample: int
    announcement: bool


@dataclass(frozen=True, slots=True)
class SpeakerInfo:
    node_id: NodeId
    manufacturer: str
    model: str
    player_actions: tuple[PlayerAction, ...]
    formats: tuple[MediaFormat, ...]
    catalog_revision: int
    voice_port: int = 0


@dataclass(frozen=True, slots=True)
class Feature:
    """One advertised sensor or selector. Identity is the node ID and stable key."""

    id: int
    key: str
    kind: FeatureKind
    unit: str
    decimals: int
    measurement: bool
    diagnostic: bool
    choices: tuple[str, ...]
    quantity: Quantity | None


@dataclass(frozen=True, slots=True)
class SpeakerCatalog:
    info: SpeakerInfo
    features: Mapping[str, Feature]

    @property
    def catalog_revision(self) -> int:
        return self.info.catalog_revision


@dataclass(frozen=True, slots=True)
class PlayerState:
    """Playback and the local volume fraction and mute state."""

    playback: SpeakerPlayback
    volume: float
    muted: bool


@dataclass(frozen=True, slots=True)
class SpeakerSnapshot:
    """A complete sample. Missing readings are None, unsupported keys are absent."""

    node_id: NodeId
    catalog: SpeakerCatalog
    player: PlayerState
    values: Mapping[str, float | str | None]
    received_at: float
    microphone_privacy: bool | None = None
