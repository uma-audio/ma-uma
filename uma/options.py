"""Music Assistant options backed by the local speaker's reported settings."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

from music_assistant_models.errors import PlayerCommandFailed
from music_assistant_models.player import (
    PlayerOption,
    PlayerOptionEntry,
    PlayerOptionType,
)

from .py_uma import (
    Availability,
    ChannelSelection,
    ClockSyncMode,
    Codec,
    NodeSettings,
    NodeUnavailable,
    Role,
)

if TYPE_CHECKING:
    from music_assistant_models.player import PlayerOptionValueType

    from .py_uma import NodeSnapshot, UmaClient


SOURCE_NAMES = {"usb": "USB", "http": "HTTP", "bluetooth": "Bluetooth"}


def _choice(key: str, name: str, value: str, choices: dict[str, str]) -> PlayerOption:
    return PlayerOption(
        key=key,
        name=name,
        type=PlayerOptionType.STRING,
        value=str(value),
        options=[
            PlayerOptionEntry(str(token), label, PlayerOptionType.STRING, str(token))
            for token, label in choices.items()
        ],
    )


def _integer(key: str, name: str, value: int, low: int, high: int) -> PlayerOption:
    return PlayerOption(
        key=key,
        name=name,
        type=PlayerOptionType.INTEGER,
        value=value,
        min_value=low,
        max_value=high,
        step=1,
    )


def player_options(node: NodeSnapshot) -> list[PlayerOption]:
    """Offer controls on the physical speaker that applies each setting."""
    options = []
    if settings := node.settings:
        if settings.channel_selection is not None:
            options.append(
                _choice(
                    "channel_selection",
                    "Speaker channel",
                    settings.channel_selection,
                    {"mono": "Mono", "left": "Left", "right": "Right"},
                )
            )
        if settings.clock_sync in (
            ClockSyncMode.BEATLOCK_FIXED,
            ClockSyncMode.BEATLOCK_FLOAT,
        ):
            options.append(
                _choice(
                    "clock_sync",
                    "Clock preference",
                    settings.clock_sync,
                    {
                        "beatlock_fixed": "BeatLock Fixed",
                        "beatlock_float": "BeatLock Float",
                    },
                )
            )
        sources = node.sources or ()
        latencies = {
            source.source_id: source.latency_ms
            for source in sources
            if source.latency_ms is not None
        }
        if node.audio_version != 3 and latencies and len(latencies) == len(sources):
            name = "Latency for all local inputs (ms)"
            latency = settings.latency_ms
            if latency is None:
                name = "Latency for all local inputs (ms, mixed)"
                latency = latencies.get(
                    node.selected_source_id or 0, latencies[sources[0].source_id]
                )
            options.append(_integer("latency_ms", name, latency, 50, 1270))
        elif (
            node.audio_version != 4
            and not latencies
            and node.role in (Role.LEADER, Role.STANDALONE)
            and settings.latency_ms is not None
        ):
            options.append(
                _integer(
                    "latency_ms", "Group latency (ms)", settings.latency_ms, 50, 1270
                )
            )
    # The publisher can be a follower. Codec changes affect its outgoing group
    # stream, independently of the FLAC/WAV stream received from MA.
    if (codec := node.codec) and node.publisher_id in (None, node.node_id):
        options.append(
            _choice(
                "group_codec",
                "Group codec",
                codec.codec,
                {"flac": "FLAC", "opus": "Opus"},
            )
        )
        if codec.bitrate_kbps is not None:
            options.append(
                _integer(
                    "opus_bitrate", "Opus bitrate (kbps)", codec.bitrate_kbps, 64, 320
                )
            )
        if codec.fallback is not None:
            options.append(
                PlayerOption(
                    key="opus_fallback",
                    name="Allow FLAC to fall back to Opus",
                    type=PlayerOptionType.BOOLEAN,
                    value=codec.fallback,
                )
            )
    for source in node.sources or ():
        name = SOURCE_NAMES.get(source.name, source.name)
        options.append(
            _integer(
                f"priority_{source.source_id}",
                f"{name} priority",
                source.priority,
                0,
                255,
            )
        )
    return options


async def write_option(
    client: UmaClient, node_id: int, key: str, value: PlayerOptionValueType
) -> NodeSnapshot:
    """Validate against the latest snapshot, including changes made outside MA."""
    node = client.get_node(node_id)
    if node is None or node.availability is not Availability.ONLINE:
        raise NodeUnavailable(node_id)
    option = next((opt for opt in player_options(node) if opt.key == key), None)
    if option is None or type(value) is not type(option.value):
        raise PlayerCommandFailed(f"Invalid Uma setting or type for {key}")
    if isinstance(value, str) and option.options:
        if not any(choice.value == value for choice in option.options):
            raise PlayerCommandFailed(f"Unknown choice for {key}")
        if key == "channel_selection":
            settings = NodeSettings(channel_selection=ChannelSelection(value))
        elif key == "clock_sync":
            settings = NodeSettings(clock_sync=ClockSyncMode(value))
        elif key == "group_codec" and node.codec:
            return await client.set_codec(
                node_id, replace(node.codec, codec=Codec(value))
            )
        else:
            raise PlayerCommandFailed(f"Unknown Uma setting {key}")
        return await client.set_settings(node_id, settings)
    if isinstance(value, bool) and key == "opus_fallback" and node.codec:
        return await client.set_codec(node_id, replace(node.codec, fallback=value))
    if (
        isinstance(value, int)
        and option.min_value is not None
        and option.max_value is not None
    ):
        if not option.min_value <= value <= option.max_value:
            raise PlayerCommandFailed(f"Value outside the supported range for {key}")
        if key == "latency_ms":
            return await client.set_settings(node_id, NodeSettings(latency_ms=value))
        if key == "opus_bitrate" and node.codec:
            return await client.set_codec(
                node_id, replace(node.codec, bitrate_kbps=value)
            )
        if key.startswith("priority_"):
            return await client.set_source_priority(
                node_id, int(key.removeprefix("priority_")), value
            )
    raise PlayerCommandFailed(f"Unknown Uma setting {key}")
