"""Project validated Conductor State packets to the public immutable model."""

from dataclasses import replace
from typing import Any

from . import conductor
from .models import (
    Artwork,
    ChannelSelection,
    ClockSyncMode,
    Codec,
    CodecSettings,
    GroupMember,
    NodeSettings,
    NodeSnapshot,
    NowPlaying,
    PlaybackState,
    Role,
    Source,
    SourceCapability,
    SourceKind,
    Volume,
)

pb = conductor.pb


def _now_playing(playing: Any) -> NowPlaying:
    artwork = None
    if playing.HasField("artwork"):
        image = playing.artwork
        artwork = Artwork(
            revision=image.revision,
            url=image.url or None,
            size=image.size or None,
            content_type=image.content_type or None,
        )
    return NowPlaying(
        state=PlaybackState(conductor.PLAYBACK_STATES[playing.state]),
        source_id=playing.source or None,
        title=playing.title or None,
        artist=playing.artist or None,
        album=playing.album or None,
        duration_ms=playing.duration_ms if playing.HasField("duration_ms") else None,
        position_ms=playing.position_ms if playing.HasField("position_ms") else None,
        artwork=artwork,
    )


def project_state(snapshot: NodeSnapshot, payload: bytes) -> NodeSnapshot:
    state = pb.State.FromString(payload)
    members = None
    if state.HasField("group"):
        members = tuple(
            GroupMember(
                member.id,
                Volume(member.volume.level / conductor.LEVEL_SCALE, member.volume.muted)
                if member.HasField("volume")
                else None,
            )
            for member in state.group.followers
        )
    sources = None
    if state.HasField("sources"):
        sources = tuple(
            Source(
                source.id,
                source.name,
                SourceKind.BLUETOOTH
                if source.kind == pb.SOURCE_KIND_BLUETOOTH
                else SourceKind.OTHER,
                source.priority,
                source.active,
                SourceCapability(source.capabilities),
                source.latency_ms or None,
            )
            for source in state.sources.sources
        )
    snapshot = replace(
        snapshot,
        members=members,
        sources=sources,
        now_playing=_now_playing(state.now_playing) if state.HasField("now_playing") else None,
    )
    if not state.HasField("node"):
        return replace(
            snapshot,
            role=None,
            leader_id=None,
            single_speaker=None,
            publisher_id=None,
            publisher_instance=None,
            publisher_source=None,
            subscribed_to_leader=None,
            volume=None,
            selected_source_id=next(
                (source.id for source in state.sources.sources if source.selected), None
            ),
            playing=None,
            codec=None,
            stream_codec=None,
            settings=None,
        )

    node = state.node
    # On audio v4 Node.latency_ms belongs to the publisher's running segment.
    latencies = {source.latency_ms for source in sources or ()}
    latency_ms = node.latency_ms or None
    if snapshot.audio_version == 4 or latencies - {None}:
        latency_ms = latencies.pop() if len(latencies) == 1 else None
    role = Role.FOLLOWER if node.role == pb.ROLE_FOLLOWER else Role.LEADER
    if role is Role.LEADER and members == () and not node.single_speaker:
        role = Role.STANDALONE
    codec = None
    if node.HasField("codec"):
        wire = node.codec
        codec = CodecSettings(
            Codec(conductor.CODECS[wire.codec]),
            wire.opus_bitrate_kbps,
            wire.opus_complexity,
            wire.opus_loss_percent,
            wire.fallback,
        )
    return replace(
        snapshot,
        role=role,
        leader_id=node.leader_id or None,
        single_speaker=node.single_speaker if node.HasField("single_speaker") else None,
        publisher_id=node.publisher_id or None,
        publisher_instance=node.publisher_instance or None,
        publisher_source=node.publisher_source or None,
        subscribed_to_leader=node.subscribed,
        volume=Volume(node.level / conductor.LEVEL_SCALE, node.muted),
        selected_source_id=node.selected_source or None,
        playing=node.playing,
        codec=codec,
        stream_codec=Codec(conductor.CODECS[node.stream_codec]),
        settings=NodeSettings(
            latency_ms,
            ChannelSelection(conductor.CHANNEL_SELECTIONS[node.channel_selection])
            if node.sink_channels == 1
            else None,
            ClockSyncMode(conductor.CLOCK_SYNC_MODES[node.clock_sync_preference]),
        ),
    )
