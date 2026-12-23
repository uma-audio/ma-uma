"""Synchronous Conductor control v1 API for bench tools and operator clients.

The packets are protobuf messages (proto/conductor_control.proto) after the 16-byte `CNDR`
header. The generated binding and the pinned Conductor source are recorded in
`_generated/source-pins.toml`.

Three layers:

- the packet codec (`encode_*`, `decode_*`): the header and the control packets, each decoded
  into a plain dict;
- `ControlClient`: one UDP socket that subscribes to any number of nodes (cookie round trip,
  keepalive every second, to chosen topics), keeps each node's latest state, debug, resource
  monitor and device samples, hands on its log, sends commands with the command retry schedule
  and fetches artwork in chunks;
- helpers to build each command kind, the application's own (`command_application`) among them.

"""

from __future__ import annotations

import os
import random
import socket
import struct
import threading
import time
from dataclasses import dataclass, field
from math import isfinite
from typing import Any, Callable, Optional

from google.protobuf.message import DecodeError, Message  # type: ignore[import-untyped]

from ._generated import conductor_control_pb2
from .device_state import BRIDGE_DEVICE_SCHEMA, parse_device_state
from .models import GroupPeer, GroupTopology

pb: Any = conductor_control_pb2  # protoc constructs the symbols at runtime

MAGIC = b"CNDR"
VERSION = 1  # control channel, TXT `cv`
AUDIO_VERSION = 4  # audio channel, TXT `v`
DEFAULT_PORT = 4011
HEADER = struct.Struct("<4sBBBBQ")  # magic, version, type, flags, reserved, sender
MAX_DATAGRAM = 1384
MAX_AUDIO_DATAGRAM = 1400
MAX_PAYLOAD = MAX_DATAGRAM - HEADER.size

# Packet types.
SUBSCRIBE, SUBSCRIBE_REPLY, UNSUBSCRIBE, STATE, COMMAND, ACK, ARTWORK_REQUEST, ARTWORK_CHUNK, MONITOR, DEBUG,\
    DEVICE, LOG, GROUP_INPUTS, GROUP_TOPOLOGY = range(0x30, 0x3E)
_AUDIO_TYPES = frozenset((*range(0x01, 0x04), *range(0x10, 0x1F), 0x20, 0x21, 0x22, 0x23))
_MANDATORY_CAPABILITIES = pb.CAPABILITY_PLAY | pb.CAPABILITY_PAUSE


def _enum_names(enum, prefix: str) -> list[Optional[str]]:
    """The names of a schema enum by number, lower case without `prefix`; None where a number has
    no value (a reserved one)."""
    names = {value.number: value.name.removeprefix(prefix).lower() for value in enum.DESCRIPTOR.values}
    return [names.get(number) for number in range(max(names) + 1)]


def _flag_names(enum, prefix: str) -> list[str]:
    """The names of a schema enum of bits by bit position, lower case without `prefix`."""
    names = {value.number.bit_length() - 1: value.name.removeprefix(prefix).lower()
             for value in enum.DESCRIPTOR.values if value.number != 0}
    return [names[bit] for bit in range(max(names) + 1)]


# The schema's enums, so that a value it adds has its name here at once.
# Subscription topics.
TOPICS = {name: 1 << bit for bit, name in enumerate(_flag_names(pb.Topic, "TOPIC_"))}
STATE_TOPICS = 0x0F  # what State carries
PLAYER_TOPICS = STATE_TOPICS | TOPICS["group_topology"]
DEFAULT_TOPICS = 0x1F  # State and Debug

SUBSCRIBE_STATUS = _enum_names(pb.SubscribeStatus, "SUBSCRIBE_STATUS_")
GROUP_ACTIONS = _enum_names(pb.GroupAction, "GROUP_ACTION_")
GROUP_NAME_SCOPES = _enum_names(pb.GroupNameScope, "GROUP_NAME_SCOPE_")
GROUP_OPERATIONS = _enum_names(pb.GroupOperation, "GROUP_OPERATION_")
ACK_STATUS = _enum_names(pb.AckStatus, "ACK_STATUS_")
# A command's kind is its field number in Command's oneof.
COMMAND_KINDS = {field.name: field.number for field in pb.Command.DESCRIPTOR.oneofs_by_name["kind"].fields}
MAX_APPLICATION_COMMAND = 1280  # bytes of an application command's body (conductor_control.options)
PLAYBACK_ACTIONS = _enum_names(pb.PlaybackAction, "PLAYBACK_ACTION_")
ROLES = _enum_names(pb.Role, "ROLE_")
CHANNEL_SELECTIONS = _enum_names(pb.ChannelSelection, "CHANNEL_SELECTION_")  # what a mono sink plays
CODECS = _enum_names(pb.Codec, "CODEC_")  # the stream a leader sends
CLOCK_SYNC_MODES = _enum_names(pb.ClockSyncMode, "CLOCK_SYNC_MODE_")
SYNC_STATES = _enum_names(pb.SyncState, "SYNC_STATE_")
CLOCK_STATES = _enum_names(pb.ClockState, "CLOCK_STATE_")
LAST_REPLY = _enum_names(pb.LeaderReply, "LEADER_REPLY_")
PLAYBACK_STATES = _enum_names(pb.PlaybackState, "PLAYBACK_STATE_")
SOURCE_KINDS = _enum_names(pb.SourceKind, "SOURCE_KIND_")
CAPABILITIES = _flag_names(pb.Capability, "CAPABILITY_")
COUNTER_NAMES = _enum_names(pb.Counter, "COUNTER_")  # Debug's `counters`, by index
CONTROL_COUNTER_NAMES = _enum_names(pb.ControlCounter, "CONTROL_COUNTER_")  # Debug's `control`
MEMORY_KINDS = _enum_names(pb.MemoryKind, "MEMORY_KIND_")  # Monitor
TASK_STATES = _enum_names(pb.TaskState, "TASK_STATE_")
LOG_LEVELS = _enum_names(pb.LogLevel, "LOG_LEVEL_")  # Log

LEVEL_SCALE = 65535
KEEPALIVE = 1.0
STALE_AFTER = 3.0
OFFLINE_AFTER = 8.0
RETRY_SCHEDULE = (0.15, 0.3, 0.6, 1.0, 1.0)  # 150, 300, 600 ms, then every second
COMMAND_TIMEOUT = 3.0
ARTWORK_CHUNK_BYTES = 1024
ARTWORK_WINDOW = 4
ARTWORK_RETRY = 0.3
ARTWORK_TIMEOUT = 5.0
ARTWORK_MAX_BYTES = 64 * 1024
MAX_DEVICE_PARTS = 8
_LIVENESS = -1

# nanopb's options and streaming bounds also apply to incoming Python packets.
_FIELD_LIMITS = {
    "Node.name": 31,
    "Source.name": 16,
    "Sources.sources": 8,
    "Group.followers": 10,
    "NowPlaying.title": 128,
    "NowPlaying.artist": 128,
    "NowPlaying.album": 128,
    "Artwork.url": 255,
    "Artwork.content_type": 31,
    "Counters.values": 24,
    "Monitor.core_load": 4,
    "Monitor.memory": 4,
    "Monitor.tasks": 42,
    "Task.name": 15,
    "Device.schema": 47,
    "Device.body": 1280,
    "LogLine.unit": 7,
    "LogLine.tag": 15,
    "LogLine.text": 191,
    "Log.lines": 32,
    "Ack.application": 256,
    "ArtworkChunk.data": ARTWORK_CHUNK_BYTES,
}

_VALUE_LIMITS = {
    "Node.level": LEVEL_SCALE,
    "Node.http_port": 65535,
    "Node.latency_ms": 65535,
    "Source.priority": 255,
    "Volume.level": LEVEL_SCALE,
    "Endpoint.port": 65535,
    "Device.parts": MAX_DEVICE_PARTS,
    "Monitor.core_load": 10_000,
    "Task.cpu": 10_000,
}


# Codec --------------------------------------------------------------------------------------


def encode(sender: int, packet_type: int, payload: bytes) -> bytes:
    if not SUBSCRIBE <= packet_type <= GROUP_TOPOLOGY:
        raise ValueError("invalid control packet type")
    if len(payload) > MAX_PAYLOAD:
        raise ValueError(f"control datagram exceeds {MAX_DATAGRAM} bytes")
    if not sender:
        raise ValueError("control sender ID must be nonzero")
    return HEADER.pack(MAGIC, VERSION, packet_type, 0, 0, sender) + payload


def _decode_header(datagram: bytes, *, audio: bool) -> Optional[tuple[int, int, bytes]]:
    if not HEADER.size <= len(datagram) <= (MAX_AUDIO_DATAGRAM if audio else MAX_DATAGRAM):
        return None
    magic, version, packet_type, flags, reserved, sender = HEADER.unpack_from(datagram)
    if magic != MAGIC or flags or reserved or not sender:
        return None
    if audio:
        if version != AUDIO_VERSION or packet_type not in _AUDIO_TYPES:
            return None
    elif version != VERSION or not SUBSCRIBE <= packet_type <= GROUP_TOPOLOGY:
        return None
    return packet_type, sender, datagram[HEADER.size:]


def decode_header(datagram: bytes) -> Optional[tuple[int, int, bytes]]:
    """Return the type, sender and payload for a valid control header."""
    return _decode_header(datagram, audio=False)


def decode_audio_header(datagram: bytes) -> Optional[tuple[int, int, bytes]]:
    """Return the type, sender and payload for a valid audio header."""
    return _decode_header(datagram, audio=True)


def _valid_fields(message: Message) -> bool:
    for descriptor, value in message.ListFields():
        key = f"{message.DESCRIPTOR.name}.{descriptor.name}"
        limit = _FIELD_LIMITS.get(key)
        if limit is not None:
            size = len(value.encode("utf-8")) if isinstance(value, str) else len(value)
            if size > limit:
                return False
        values = value if descriptor.is_repeated else (value,)
        maximum = _VALUE_LIMITS.get(key)
        if maximum is not None and any(number > maximum for number in values):
            return False
        if descriptor.message_type is not None:
            if any(not _valid_fields(part) for part in values):
                return False
        elif descriptor.enum_type is not None and key != "Source.kind":
            if any(number not in descriptor.enum_type.values_by_number for number in values):
                return False
    return True


def _parse(message_class, payload: bytes):
    if len(payload) > MAX_PAYLOAD:
        return None
    message = message_class()
    try:
        message.ParseFromString(payload)
    except (DecodeError, UnicodeDecodeError):
        return None
    return message if _valid_fields(message) else None


def encode_subscribe(sender: int, cookie: int, session: int, topics: int = DEFAULT_TOPICS) -> bytes:
    """Cookie and topics are always sent, also when 0."""
    if not session:
        raise ValueError("subscription session must be nonzero")
    return encode(sender, SUBSCRIBE,
                  pb.Subscribe(cookie=cookie, session=session, topics=topics).SerializeToString())


def topics_of(names: str) -> int:
    """'node,monitor' -> the topic bits; raises KeyError for an unknown name."""
    bits = 0
    for name in filter(None, (part.strip() for part in names.split(","))):
        bits |= TOPICS[name]
    return bits


def topic_names(bits: int) -> list[str]:
    return [name for name, bit in TOPICS.items() if bits & bit]


def decode_subscribe_reply(payload: bytes) -> Optional[dict]:
    """`topics` is the granted ones with `accepted`, else None."""
    reply = _parse(pb.SubscribeReply, payload)
    if reply is None or not reply.session or not 0 <= reply.status < len(SUBSCRIBE_STATUS):
        return None
    status = SUBSCRIBE_STATUS[reply.status]
    if status != "full" and not reply.cookie:
        return None
    return {"status": status, "session": reply.session, "cookie": reply.cookie,
            "topics": reply.topics if status == "accepted" else None}


def encode_unsubscribe(sender: int, session: int) -> bytes:
    return encode(sender, UNSUBSCRIBE, pb.Unsubscribe(session=session).SerializeToString())


def encode_command(sender: int, request_id: int, kind: int, arguments: bytes) -> bytes:
    """`arguments` is the serialized message of the oneof field `kind`; written by hand, so that a
    kind this schema does not know can be sent too."""
    if not request_id:
        raise ValueError("command request ID must be nonzero")
    if not 1 <= kind < 2**29 or kind == pb.Command.DESCRIPTOR.fields_by_name["request_id"].number:
        raise ValueError("invalid command field number")
    if kind == COMMAND_KINDS["application"] and len(arguments) > MAX_APPLICATION_COMMAND:
        raise ValueError(f"application command exceeds {MAX_APPLICATION_COMMAND} bytes")
    field = _varint(kind << 3 | 2) + _varint(len(arguments)) + arguments
    return encode(sender, COMMAND, pb.Command(request_id=request_id).SerializeToString() + field)


def _varint(value: int) -> bytes:
    out = bytearray()
    while value > 0x7F:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def decode_ack(payload: bytes) -> Optional[dict]:
    ack = _parse(pb.Ack, payload)
    if ack is None or not ack.request_id or not 0 <= ack.status < len(ACK_STATUS) or ACK_STATUS[ack.status] is None:
        return None
    result = {"request_id": ack.request_id, "status": ACK_STATUS[ack.status], "revision": ack.revision}
    if ack.application:
        result["application"] = ack.application
    return result


def encode_artwork_request(sender: int, source: int, length: int, revision: int, offset: int) -> bytes:
    if not 1 <= length <= ARTWORK_CHUNK_BYTES:
        raise ValueError(f"artwork request length must be 1..{ARTWORK_CHUNK_BYTES}")
    request = pb.ArtworkRequest(source=source, revision=revision, offset=offset, length=length)
    return encode(sender, ARTWORK_REQUEST, request.SerializeToString())


def decode_artwork_chunk(payload: bytes) -> Optional[dict]:
    chunk = _parse(pb.ArtworkChunk, payload)
    if chunk is None:
        return None
    return {"source": chunk.source, "revision": chunk.revision, "offset": chunk.offset,
            "total_size": chunk.total_size, "bytes": chunk.data}


def level_to_wire(level: float) -> int:
    return int(round(min(1.0, max(0.0, level)) * LEVEL_SCALE))


# Command builders: each returns (kind, arguments), the arguments serialized.

def command_set_volume(level: Optional[float] = None, muted: Optional[bool] = None) -> tuple[int, bytes]:
    message = pb.SetVolume()
    if level is not None:
        message.level = level_to_wire(level)
    if muted is not None:
        message.muted = muted
    return COMMAND_KINDS["set_volume"], message.SerializeToString()


def command_set_group_volume(level: float) -> tuple[int, bytes]:
    return COMMAND_KINDS["set_group_volume"], pb.SetGroupVolume(level=level_to_wire(level)).SerializeToString()


def command_playback(action: str) -> tuple[int, bytes]:
    return COMMAND_KINDS["playback"], pb.Playback(action=PLAYBACK_ACTIONS.index(action)).SerializeToString()


def command_set_source_priority(source: int, priority: int) -> tuple[int, bytes]:
    return COMMAND_KINDS["set_source_priority"],\
        pb.SetSourcePriority(source=source, priority=priority).SerializeToString()


def command_set_source_latency(source: int, latency_ms: int) -> tuple[int, bytes]:
    return COMMAND_KINDS["set_source_latency"],\
        pb.SetSourceLatency(source=source, latency_ms=latency_ms).SerializeToString()


def command_set_group_input_order(revision: int, inputs: list[tuple[int, int]]) -> tuple[int, bytes]:
    """Encode the ordered (node ID, source ID) pairs in the pinned Command schema."""
    order = pb.SetGroupInputOrder(revision=revision)
    for node, source in inputs:
        order.nodes.append(node)
        order.sources.append(source)
    return COMMAND_KINDS["set_group_input_order"], order.SerializeToString()


def command_set_single_speaker(enabled: bool) -> tuple[int, bytes]:
    if not isinstance(enabled, bool):
        raise ValueError("enabled must be a boolean")
    return COMMAND_KINDS["set_single_speaker"], pb.SetSingleSpeaker(enabled=enabled).SerializeToString()


def command_edit_group(action: str, operation: int, revision: int, *,
                       address: str | None = None, port: int = 0, leader_id: int = 0,
                       leader_instance: int = 0) -> tuple[int, bytes]:
    """One room operation. A join names the verified destination clock."""
    if not operation or not revision:
        raise ValueError("nonzero operation and topology revision required")
    edit = pb.GroupEdit(action=GROUP_ACTIONS.index(action), operation=operation, revision=revision)
    if action == "join":
        if not address or not 1 <= port <= 65535 or not leader_id or not leader_instance:
            raise ValueError("join requires a playback leader, instance and endpoint")
        edit.leader.CopyFrom(pb.Endpoint(address=int.from_bytes(socket.inet_pton(socket.AF_INET, address), "big"),
                                         port=port))
        edit.leader_id = leader_id
        edit.leader_instance = leader_instance
    elif address is not None or port or leader_id or leader_instance:
        raise ValueError("only a join takes a destination")
    return COMMAND_KINDS["edit_group"], edit.SerializeToString()


# Unicode White_Space plus U+FEFF. Python's default strip also removes U+001C … U+001F.
_NAME_WHITESPACE = (
    "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006"
    "\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
)


def _group_name(name: str) -> str | None:
    if not isinstance(name, str):
        return None
    name = name.strip(_NAME_WHITESPACE)
    if (any(ord(c) < 32 or c in "\x7f\ufffe\uffff" or "\ud800" <= c <= "\udfff" for c in name)
            or len(name.encode("utf-8")) > 31):
        return None
    return name


def command_set_group_name(scope: str, revision: int, name: str) -> tuple[int, bytes]:
    """Name playback or a bond at the owner's topology revision. Blank clears the name."""
    if scope not in ("playback", "bond"):
        raise ValueError("scope must be playback or bond")
    if type(revision) is not int or not 1 <= revision <= 0xFFFFFFFF:
        raise ValueError("a nonzero 32-bit topology revision is required")
    trimmed = _group_name(name)
    if trimmed is None:
        raise ValueError("group names must be valid speaker text of at most 31 UTF-8 bytes")
    setting = pb.SetGroupName(scope=GROUP_NAME_SCOPES.index(scope), revision=revision, name=trimmed)
    return COMMAND_KINDS["set_group_name"], setting.SerializeToString()


def command_join(address: str, port: int) -> tuple[int, bytes]:
    leader = pb.Endpoint(address=int.from_bytes(socket.inet_aton(address), "big"), port=port)
    return COMMAND_KINDS["join"], pb.Join(leader=leader).SerializeToString()


def command_leave() -> tuple[int, bytes]:
    return COMMAND_KINDS["leave"], b""


def command_flush() -> tuple[int, bytes]:
    return COMMAND_KINDS["flush"], b""


def command_set_settings(*, channel_selection: Optional[str] = None,
                         clock_sync: Optional[str] = None) -> tuple[int, bytes]:
    """Any subset; `channel_selection` only on a node with a mono sink (else `not_supported`)."""
    message = pb.SetSettings()
    if channel_selection:
        message.channel_selection = CHANNEL_SELECTIONS.index(channel_selection)
    if clock_sync:
        message.clock_sync = CLOCK_SYNC_MODES.index(clock_sync)
    return COMMAND_KINDS["set_settings"], message.SerializeToString()


def command_application(body: bytes) -> tuple[int, bytes]:
    """The application's own command, `body` in its schema; the Ack's `application` carries the
    reply."""
    if len(body) > MAX_APPLICATION_COMMAND:
        raise ValueError(f"application command exceeds {MAX_APPLICATION_COMMAND} bytes")
    return COMMAND_KINDS["application"], bytes(body)


def command_set_codec(codec: str, bitrate_kbps: int = 256, complexity: int = 5,
                      loss_percent: int = 20, fallback: bool = True) -> tuple[int, bytes]:
    """The stream the node sends while it leads; the Opus settings are always sent. With
    FLAC, `fallback` lets the leader send Opus while its link cannot carry FLAC."""
    settings = pb.CodecSettings(codec=CODECS.index(codec), opus_bitrate_kbps=bitrate_kbps,
                                opus_complexity=complexity, opus_loss_percent=loss_percent, fallback=fallback)
    return COMMAND_KINDS["set_codec"], pb.SetCodec(codec=settings).SerializeToString()


def _name(table: list[str | None], index: int, fallback: Optional[str] = None) -> str:
    name = table[index] if 0 <= index < len(table) else None
    return name if name is not None else (fallback if fallback is not None else f"unknown({index})")


def _ipv4(endpoint) -> str:
    return f"{socket.inet_ntoa(endpoint.address.to_bytes(4, 'big'))}:{endpoint.port}"


def _volume(volume) -> dict:
    return {"level": volume.level / LEVEL_SCALE, "muted": volume.muted}


def _decode_node(node, state: dict) -> None:
    codec = node.codec
    state.update({
        "name": node.name, "role": _name(ROLES, node.role), "latency_ms": node.latency_ms,
        "publisher_id": f"{node.publisher_id:016x}", "publisher_instance": node.publisher_instance,
        "publisher_source": node.publisher_source,
        "single_speaker": node.single_speaker,
        "sink_channels": node.sink_channels, "channel_selection": _name(CHANNEL_SELECTIONS, node.channel_selection),
        "codec": {"codec": _name(CODECS, codec.codec), "opus_bitrate_kbps": codec.opus_bitrate_kbps,
                  "opus_complexity": codec.opus_complexity, "opus_loss_percent": codec.opus_loss_percent,
                  "fallback": codec.fallback},
        "stream_codec": _name(CODECS, node.stream_codec),
        "volume": {"level": node.level / LEVEL_SCALE, "muted": node.muted}, "http_port": node.http_port,
    })
    state["leader"].update({"instance": node.leader_instance, "playing": node.playing,
                            "selected_source": node.selected_source, "free_slots": node.free_slots})
    state["follower"].update({
        "leader": _ipv4(node.leader), "leader_id": f"{node.leader_id:016x}",
        "subscribed": node.subscribed, "last_reply": _name(LAST_REPLY, node.last_reply),
    })
    state["clock"].update({"mode": _name(CLOCK_SYNC_MODES, node.clock_sync_mode),
                           "preference": _name(CLOCK_SYNC_MODES, node.clock_sync_preference),
                           "state": _name(CLOCK_STATES, node.clock_state),
                           "sync_state": _name(SYNC_STATES, node.sync_state)})


def _decode_source(source) -> dict:
    return {"id": source.id, "name": source.name, "priority": source.priority, "active": source.active,
            "selected": source.selected, "kind": _name(SOURCE_KINDS, source.kind, "other"),
            "latency_ms": source.latency_ms,
            "capabilities": [c for i, c in enumerate(CAPABILITIES) if source.capabilities & (1 << i)]}


def _decode_follower(follower) -> dict:
    return {"id": f"{follower.id:016x}",
            "volume": _volume(follower.volume) if follower.HasField("volume") else None}


def _decode_now_playing(playing) -> dict:
    artwork = None
    if playing.HasField("artwork"):
        image = playing.artwork
        artwork = {"kind": "url" if image.url else "bytes", "revision": image.revision, "size": image.size,
                   "content_type": image.content_type or None, "url": image.url or None}
    return {
        "source": playing.source, "state": _name(PLAYBACK_STATES, playing.state), "title": playing.title or None,
        "artist": playing.artist or None, "album": playing.album or None,
        "duration_ms": playing.duration_ms if playing.HasField("duration_ms") else None,
        "position_ms": playing.position_ms if playing.HasField("position_ms") else None,
        "artwork_url": artwork["url"] if artwork and artwork["kind"] == "url" else None, "artwork": artwork,
    }


def decode_group_topology(sender: int, payload: bytes) -> tuple[int, GroupTopology] | None:
    message = _parse(pb.GroupTopology, payload)
    if (message is None or not message.revision or not 1 <= message.capacity <= 11
            or message.free_slots >= message.capacity or not 0 <= message.status < len(GROUP_OPERATIONS)
            or bool(message.operation) != bool(message.status)):
        return None
    members = tuple(message.members)
    rooms = {peer.id: peer.representative for peer in message.playback}
    if (not sender or len(members) > message.capacity or len(set(members)) != len(members)
            or 0 in members or len(members) == 1 or len(rooms) != len(message.playback)
            or 0 in rooms or bool(members) != bool(message.representative)
            or (members and (sender not in members or message.representative not in members))):
        return None
    if message.leader_id == sender:
        # Only the playback leader reports reserved places. Representatives must
        # belong to their own room, and the sender's saved list must agree.
        if (not message.leader_instance or len(rooms) + message.free_slots != message.capacity
                or rooms.get(sender) != message.representative
                or any(rep and rooms.get(rep) != rep for rep in rooms.values())
                or {peer for peer, rep in rooms.items() if rep == sender} != set(members)):
            return None
    elif rooms or message.free_slots:
        return None
    if message.HasField("group_name") and (
        message.leader_id != sender or not any((rep or peer) != sender for peer, rep in rooms.items())
        or not message.group_name or _group_name(message.group_name) != message.group_name
    ):
        return None
    if message.HasField("bond_name") and (
        message.representative != sender
        or not message.bond_name or _group_name(message.bond_name) != message.bond_name
    ):
        return None
    return message.sequence, GroupTopology(
        message.revision, message.representative or None, members, message.leader_id or None,
        message.leader_instance, message.capacity, message.free_slots, message.operation,
        _name(GROUP_OPERATIONS, message.status),
        tuple(GroupPeer(peer.id, peer.representative or None) for peer in message.playback),
        message.group_name or None, message.bond_name or None,
    )


def decode_state(sender: int, payload: bytes, *, _granted: int | None = None) -> Optional[dict]:
    """A `State` as a dict shaped like the node's status: `name`, `role`, `volume`, `leader`,
    `follower`, `clock` (the mode the node runs, the preference apps chose, state and sync_state),
    `sources`, `now_playing`, plus `sequence` and
    `revision`. Sections of topics not subscribed to are missing or empty. `counters`, `control`
    and the rest of `clock` come with Debug (`merge_debug`). None when the packet is malformed."""
    message = _parse(pb.State, payload)
    if message is None:
        return None
    if message.HasField("node") and not message.node.HasField("single_speaker"):
        return None
    source_ids: set[int] = set()
    for source in message.sources.sources:
        if (not 1 <= source.id <= 65535 or source.id in source_ids
                or not 50 <= source.latency_ms <= 65535
                or source.capabilities & _MANDATORY_CAPABILITIES != _MANDATORY_CAPABILITIES):
            return None
        source_ids.add(source.id)
    if _granted is not None:
        for section in ("node", "sources", "group"):
            if message.HasField(section) != bool(_granted & TOPICS[section]):
                return None
        if message.HasField("now_playing") and not _granted & TOPICS["now_playing"]:
            return None
    state: dict = {"id": f"{sender:016x}", "sequence": message.sequence, "revision": message.revision,
                   "now_playing": None, "leader": {"followers": []}, "follower": {}, "clock": {}, "sources": [],
                   "counters": {}, "control": {}}
    if message.HasField("node"):
        _decode_node(message.node, state)
    if message.HasField("now_playing"):
        state["now_playing"] = _decode_now_playing(message.now_playing)
    if message.HasField("sources"):
        state["sources"] = [_decode_source(source) for source in message.sources.sources]
    if message.HasField("group"):
        state["leader"]["followers"] = [_decode_follower(follower) for follower in message.group.followers]
    return state


def _counters(counters, names: list[str | None]) -> dict:
    return {_name(names, i, f"counter_{i}"): value for i, value in enumerate(counters.values)}


def decode_debug(sender: int, payload: bytes) -> Optional[dict]:
    """A `Debug` as a dict: `sequence`, `clock` (state, mode, offset_ns, raw_offset_ns, skew_ppm, rate_ppm,
    rtt_ns, min_rtt_ns, phase_error_ns, samples, rejected, reanchors), `missing_blocks`,
    `counters` and `control` by name. None when malformed."""
    message = _parse(pb.Debug, payload)
    if message is None:
        return None
    clock = message.clock
    return {"id": f"{sender:016x}", "sequence": message.sequence,
            "clock": {"state": _name(CLOCK_STATES, clock.state), "mode": _name(CLOCK_SYNC_MODES, clock.mode),
                      "offset_ns": clock.offset_ns, "skew_ppm": clock.skew_ppm, "rate_ppm": clock.rate_ppm,
                      "raw_offset_ns": clock.raw_offset_ns if clock.HasField("raw_offset_ns") else None,
                      "rtt_ns": clock.rtt_ns, "min_rtt_ns": clock.min_rtt_ns, "phase_error_ns": clock.phase_error_ns,
                      "samples": clock.samples, "rejected": clock.rejected, "reanchors": clock.reanchors,
                      "sync_state": _name(SYNC_STATES, clock.sync_state), "sync_diff_ns": clock.sync_diff_ns,
                      "one_way_samples": clock.one_way_samples, "one_way_rejected": clock.one_way_rejected,
                      "last_one_way_sample_ns": (clock.last_one_way_sample_ns
                                                 if clock.HasField("last_one_way_sample_ns") else None)},
            "missing_blocks": clock.missing_blocks,
            "counters": _counters(message.counters, COUNTER_NAMES),
            "control": _counters(message.control, CONTROL_COUNTER_NAMES)}


def merge_debug(state: dict, debug: dict) -> dict:
    """A copy of `state` with the Debug sample merged in.
    The clock's `mode` and `state` stay the State's when it carried its node section: a State is
    pushed as soon as they change, while the Debug sample can be a second old, and a State whose
    revision an ack names must show the command's result."""
    clock = dict(state.get("clock", {}), **debug["clock"])
    if "role" in state:  # the node section, which carries the clock's mode and state
        clock.update(mode=state["clock"]["mode"], state=state["clock"]["state"],
                     sync_state=state["clock"]["sync_state"])
    merged = dict(state, clock=clock, counters=debug["counters"], control=debug["control"])
    merged["follower"] = dict(state.get("follower", {}), missing_blocks=debug["missing_blocks"])
    return merged


def decode_monitor(sender: int, payload: bytes) -> Optional[dict]:
    """A `Monitor` as a dict: `sequence`, `uptime_ms`, `interval_ms`, `sample_us`, `cores`
    (load per core, 0 … 1), `memory` (by kind: total, free, min_free, largest_free in bytes),
    `tasks` (id, name, core or None, priority, state, external_stack, cpu 0 … 1 of one core,
    stack_free in bytes) and `total_tasks`. None when malformed."""
    message = _parse(pb.Monitor, payload)
    if message is None:
        return None
    memory = {_name(MEMORY_KINDS, region.kind): {"total": region.total, "free": region.free,
                                                 "min_free": region.min_free, "largest_free": region.largest_free}
              for region in message.memory}
    tasks = [{"id": task.id, "name": task.name, "core": task.core if task.HasField("core") else None,
              "priority": task.priority, "state": _name(TASK_STATES, task.state),
              "external_stack": task.external_stack, "cpu": task.cpu / 10_000, "stack_free": task.stack_free}
             for task in message.tasks]
    return {"id": f"{sender:016x}", "sequence": message.sequence, "uptime_ms": message.uptime_ms,
            "interval_ms": message.interval_ms, "sample_us": message.sample_us,
            "cores": [load / 10_000 for load in message.core_load], "memory": memory, "tasks": tasks,
            "total_tasks": message.total_tasks}


def decode_device(payload: bytes) -> Optional[dict]:
    """One `Device` part: `sequence`, `part`, `parts`, `schema` and the `body`, a message of
    that schema. None when malformed."""
    message = _parse(pb.Device, payload)
    if message is None or not message.schema or message.part >= message.parts:
        return None
    if message.schema == BRIDGE_DEVICE_SCHEMA:
        try:
            parse_device_state(message.body)
        except ValueError:
            return None
    return {"sequence": message.sequence, "part": message.part, "parts": message.parts, "schema": message.schema,
            "body": message.body}


def merge_device(device: dict, message):
    """`message`, an empty instance of the device's schema, with the newest body of every part
    merged into it in order (protobuf merge). Into an empty one, so that a field back at its
    default, which proto3 leaves off the wire, reads as such."""
    for index in sorted(device["parts"]):
        message.MergeFromString(device["parts"][index])
    return message


def decode_log(payload: bytes) -> Optional[dict]:
    """A `Log`: `first_line`, `dropped` and `lines` (unit, tag, level, uptime_us or None,
    text). None when malformed."""
    message = _parse(pb.Log, payload)
    if message is None:
        return None
    return {"first_line": message.first_line, "dropped": message.dropped,
            "lines": [{"unit": line.unit, "tag": line.tag, "level": _name(LOG_LEVELS, line.level),
                       "uptime_us": line.uptime_us if line.HasField("uptime_us") else None, "text": line.text}
                      for line in message.lines]}


def _random(bits: int) -> int:
    """A random nonzero value of @p bits bits: a session or the first request ID of one."""
    return random.getrandbits(bits) or 1


def _older(sequence: int, last: Optional[int]) -> bool:
    """Whether `sequence` came before `last` (reordered), modulo 2^32."""
    return last is not None and (sequence - last) % 2**32 >= 2**31


# Client -------------------------------------------------------------------------------------


@dataclass
class Subscription:
    """One node the client follows, keyed by its control endpoint."""

    address: str
    port: int
    cookie: int = 0
    session: int = field(default_factory=lambda: _random(32))  # this client's session with the node
    state: Optional[dict] = None  # the latest State, with the latest Debug merged in
    last_state: float = 0.0
    last_reply: str = ""
    subscribed: bool = False
    next_keepalive: float = 0.0
    watched: float = 0.0  # when watch() first asked for the node
    heard: Optional[float] = None  # when the latest datagram of any type came from the node
    # Whether the next cookie_required is answered at once; each keepalive allows one more.
    cookie_retry: bool = True
    sequence: Optional[int] = None  # of the last State applied; None takes the next one as is
    topics: int = DEFAULT_TOPICS  # requested mask
    granted: Optional[int] = None  # what the node said it sends; None until accepted
    debug: Optional[dict] = None  # the latest Debug sample
    debug_sequence: Optional[int] = None
    topology: GroupTopology | None = None
    topology_sequence: int | None = None
    monitor: Optional[dict] = None  # the latest Monitor sample
    device: Optional[dict] = None  # {"sequence", "schema", "parts": {index: body}}
    expected_node_id: int | None = None
    node_id: int | None = None
    generation: int = 0  # nonzero for an event-loop-owned watch
    epoch: int = 0  # changes when the node's sequence and request state may have been reset
    availability: str = "unknown"
    revision: int | None = None
    device_sequences: dict[int, int] = field(default_factory=dict)
    device_part_count: int = 0
    _sent_topics: int | None = field(default=None, init=False, repr=False)
    _device_schema_floor: int | None = field(default=None, init=False, repr=False)
    _last_topology: float = field(default=0.0, init=False, repr=False)

    @property
    def endpoint(self) -> tuple[str, int]:
        return self.address, self.port

    def error(self, now: float) -> str:
        """'' while the node answers; otherwise why it does not."""
        if self.last_reply == "full":
            return self.last_reply
        if self.heard is None:
            return "no state yet" if now - self.watched < STALE_AFTER else "unreachable"
        age = now - self.heard
        if age >= STALE_AFTER:
            return "stale" if age < OFFLINE_AFTER else "unreachable"
        return "no state yet" if self.state is None and self.topics & STATE_TOPICS else ""

    def restart(self) -> None:
        """A new subscription: the node may have restarted, and its sequences with it, so the
        next packets count whatever their numbers."""
        self.state = None
        self.last_state = 0.0
        self.sequence = None
        self.revision = None
        self.debug_sequence = None
        self.topology = None
        self.topology_sequence = None
        self._last_topology = 0.0
        self.debug = None
        self.monitor = None
        self.device = None
        self.device_sequences.clear()
        self.device_part_count = 0
        self._device_schema_floor = None
        self.epoch += 1


@dataclass
class _Pending:
    request_id: int
    event: threading.Event = field(default_factory=threading.Event)
    ack: Optional[dict] = None
    expected_node_id: int | None = None
    deadline: float = 0.0
    attempts: int = 0
    interrupted: str = "closed"
    ignore_busy: bool = False


@dataclass
class _Rpc:
    call_lock: threading.Lock = field(default_factory=threading.Lock)
    pending: Optional[_Pending] = None
    next_request: int = field(default_factory=lambda: _random(31))  # grows by one per RPC, skipping 0


class _Dispatch:
    """Decide whether cancellation or the worker reaches the first send."""

    def __init__(self, expected_watch: tuple[int, int] | None = None) -> None:
        self.expected_watch = expected_watch
        self._lock = threading.Lock()
        self._started = False
        self._cancelled = False
        self.deadline: float | None = None
        self.first_sent_at: float | None = None
        self.watch: tuple[int, int] | None = None

    def admit(self) -> bool:
        with self._lock:
            if self._cancelled:
                return False
            self._started = True
            return True

    def cancel_if_queued(self) -> bool:
        with self._lock:
            if self._started:
                return False
            self._cancelled = True
            return True


class ControlClient:
    """One UDP socket for every node; a receive thread and a keepalive thread. The callbacks run
    on the receive thread: `on_state`, `on_monitor` and `on_device` with the Subscription,
    `on_log` with the Subscription and the decoded Log."""

    def __init__(self, client_id: Optional[int] = None, on_state: Optional[Callable[[Subscription], None]] = None,
                 bind_address: str = "0.0.0.0",
                 on_monitor: Optional[Callable[[Subscription], None]] = None,
                 on_device: Optional[Callable[[Subscription], None]] = None,
                 on_log: Optional[Callable[[Subscription, dict], None]] = None,
                 *,
                 _on_update: Callable[[Subscription, int, bytes, float], None] | None = None) -> None:
        self.client_id = client_id or int.from_bytes(os.urandom(8), "little") or 1
        self.on_state = on_state
        self.on_monitor = on_monitor
        self.on_device = on_device
        self.on_log = on_log
        self._on_update = _on_update
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self._socket.bind((bind_address, 0))
            self._socket.settimeout(0.2)
        except BaseException:
            self._socket.close()
            raise
        self._lock = threading.Lock()
        self._close_lock = threading.Lock()
        self._subscriptions: dict[tuple[str, int], Subscription] = {}
        self._unsubscribes: list[tuple[tuple[str, int], int]] = []
        self._rpcs: dict[tuple[str, int], _Rpc] = {}
        self._artwork_lock = threading.Lock()
        self._artwork_requests: dict[tuple[tuple[str, int], int, int, int], int] = {}
        self._chunks: dict[tuple[tuple[str, int], int, int, int], tuple[int, bytes]] = {}
        self._chunk_event = threading.Event()
        self._callback_error: Optional[Exception] = None  # the first a callback raised
        self._running = True
        self._closed = False
        self._stopped = threading.Event()
        self._threads = [threading.Thread(target=self._receive_loop, daemon=True),
                         threading.Thread(target=self._keepalive_loop, daemon=True)]
        for thread in self._threads:
            thread.start()

    @property
    def local_port(self) -> int:
        return self._socket.getsockname()[1]

    def close(self) -> None:
        self._request_close()
        with self._close_lock:
            if self._closed:
                return
            with self._lock:
                for subscription in self._subscriptions.values():
                    self._unsubscribes.append((subscription.endpoint, subscription.session))
                self._unsubscribe_queued()
            self._socket.close()
            self._closed = True
        for thread in self._threads:
            if thread is not threading.current_thread():
                thread.join(timeout=1.0)

    def _request_close(self) -> None:
        with self._lock:
            self._running = False
            self._stopped.set()
            for rpc in self._rpcs.values():
                if rpc.pending is not None:
                    rpc.pending.event.set()
            self._chunk_event.set()

    # Subscriptions

    def watch(self, address: str, port: int = DEFAULT_PORT, topics: Optional[int] = None,
              *, expected_node_id: int | None = None) -> Subscription:
        """Subscribes to `topics`, by default State and Debug. Watching again changes them."""
        endpoint = (socket.gethostbyname(address), port)
        topics = DEFAULT_TOPICS if topics is None else topics
        return self._watch_endpoint(endpoint, topics, expected_node_id)

    def _watch_endpoint(self, endpoint: tuple[str, int], topics: int,
                        expected_node_id: int | None, generation: int = 0) -> Subscription:
        if not 0 <= topics <= 0xFFFFFFFF:
            raise ValueError("topic mask must fit in 32 bits")
        with self._lock:
            if not self._running:
                raise RuntimeError("control client is closed")
            subscription = self._subscriptions.get(endpoint)
            if subscription is not None and (
                subscription.generation != generation or subscription.expected_node_id != expected_node_id
            ):
                self._remove_watch(subscription)
                subscription = None
            if subscription is None:
                now = time.monotonic()
                subscription = Subscription(*endpoint, next_keepalive=now, watched=now, topics=topics,
                                            expected_node_id=expected_node_id, generation=generation)
                self._subscriptions[endpoint] = subscription
            elif subscription.topics == topics:
                return subscription
            subscription.topics = topics
            if not topics & TOPICS["group_topology"]:
                subscription.topology = None
            if not topics & TOPICS["debug"]:
                subscription.debug = None  # no longer merged into the states to come
            if generation:
                subscription.next_keepalive = 0.0
            else:
                self._send_subscribe(subscription)
            return subscription

    def _unwatch_endpoint(self, endpoint: tuple[str, int], generation: int) -> None:
        with self._lock:
            subscription = self._subscriptions.get(endpoint)
            if subscription is not None and subscription.generation == generation:
                self._remove_watch(subscription)

    def _remove_watch(self, subscription: Subscription) -> None:
        del self._subscriptions[subscription.endpoint]
        self._unsubscribes.append((subscription.endpoint, subscription.session))
        self._interrupt_rpc(subscription.endpoint)
        self._chunk_event.set()

    def subscription(self, address: str, port: int = DEFAULT_PORT) -> Optional[Subscription]:
        address = socket.gethostbyname(address)
        with self._lock:
            return self._subscriptions.get((address, port))

    def state(self, address: str, port: int = DEFAULT_PORT) -> Optional[dict]:
        """The node's latest State. Raises the first exception a callback raised."""
        self._raise_callback_error()
        subscription = self.subscription(address, port)
        return subscription.state if subscription else None

    def wait_for_state(self, address: str, port: int = DEFAULT_PORT, timeout: float = 3.0,
                       predicate: Optional[Callable[[dict], bool]] = None) -> Optional[dict]:
        """The node's state once it is known (and `predicate` holds), or None after `timeout`.
        Raises the first exception a callback raised, as state() does."""
        deadline = time.monotonic() + timeout
        while not self._stopped.is_set() and time.monotonic() < deadline:
            state = self.state(address, port)
            if state is not None and (predicate is None or predicate(state)):
                return state
            self._stopped.wait(0.02)
        return None

    # Commands

    def command(self, address: str, port: int, kind: int, arguments: bytes,
                timeout: float = COMMAND_TIMEOUT, *, expected_node_id: int | None = None,
                _generation: int = 0, _dispatch: _Dispatch | None = None, retry_busy: bool = False) -> dict:
        """One outstanding RPC per node, across all kinds. Concurrent calls wait their turn;
        `timeout` starts when the call becomes active. Retries use the same request ID, and the
        first Ack for it is the answer. Neither `stale` nor `busy` ran the command: after `stale`
        the client starts a new session with the node, and the command may be sent again once
        the node accepted it; after `busy`, once the node's running command has finished.
        With retry_busy, retry the same RPC on busy while the next send fits in the deadline.
        After a retry, wait for a non-busy reply or report a timeout.
        A call that close() ends is `closed`. Raises the first exception a callback raised."""
        self._raise_callback_error()
        # Use the same canonical address as recvfrom(), including for hostname/IP aliases.
        endpoint = (address if _generation else socket.gethostbyname(address), port)
        with self._lock:
            rpc = self._rpcs.get(endpoint)
            if rpc is None:
                rpc = self._rpcs[endpoint] = _Rpc()
        with rpc.call_lock:
            with self._lock:
                if not self._running:
                    return {"status": "closed"}
                subscription = self._subscriptions.get(endpoint)
                if (subscription is not None or _generation or expected_node_id is not None) and not self._can_send(
                    subscription, expected_node_id, _generation
                ):
                    return {"status": "unavailable"}
                request_id = rpc.next_request
                datagram = encode_command(self.client_id, request_id, kind, arguments)
                rpc.next_request = rpc.next_request % 0xFFFFFFFF + 1
                pending = rpc.pending = _Pending(request_id)
                pending.expected_node_id = subscription.node_id if subscription else expected_node_id
                pending.deadline = time.monotonic() + timeout
                if _dispatch is not None and _dispatch.deadline is not None:
                    pending.deadline = min(pending.deadline, _dispatch.deadline)
            try:
                retries = iter(RETRY_SCHEDULE)
                while True:
                    with self._lock:
                        if pending.ack is not None:
                            return pending.ack
                        if not self._running or pending.event.is_set():
                            status = pending.interrupted
                            break
                        remaining = pending.deadline - time.monotonic()
                        if remaining <= 0:
                            status = "timeout"
                            break
                        if _dispatch is not None:
                            expected_watch = _dispatch.expected_watch
                            if expected_watch is not None and (
                                subscription is None
                                or self._subscriptions.get(endpoint) is not subscription
                                or (subscription.generation, subscription.epoch) != expected_watch
                            ):
                                status = "unavailable"
                                break
                            if not _dispatch.admit():
                                return {"status": "cancelled"}
                        delay = next(retries, RETRY_SCHEDULE[-1])
                        sent_at = time.monotonic() if _dispatch is not None else None
                        if self._send(endpoint, datagram):
                            if _dispatch is not None and not pending.attempts and subscription:
                                _dispatch.first_sent_at = sent_at
                                _dispatch.watch = subscription.generation, subscription.epoch
                            pending.attempts += 1
                            # Retransmissions share an ID. A delayed or duplicate busy
                            # can belong to any copy, even if a later copy executed.
                            # Only a single send with no retry can prove a refusal.
                            pending.ignore_busy = retry_busy and (
                                remaining > delay or pending.attempts > 1
                            )
                    pending.event.wait(min(remaining, delay))
                if _generation:
                    return {"status": status, "request_id": request_id, "dispatched": bool(pending.attempts)}
                return {"status": "timeout" if status == "unavailable" else status, "request_id": request_id}
            finally:
                with self._lock:
                    rpc.pending = None

    def artwork(self, address: str, port: int, source: int, revision: int, size: int,
                timeout: float = ARTWORK_TIMEOUT, *, expected_node_id: int | None = None,
                _generation: int = 0, _deadline: float | None = None,
                _cancelled: threading.Event | None = None) -> Optional[bytes]:
        """Fetches bounded image bytes; None when oversized, changed, malformed or timed out."""
        if size <= 0 or size > ARTWORK_MAX_BYTES:
            return None
        if not isfinite(timeout) or timeout <= 0:
            raise ValueError("artwork timeout must be finite and positive")
        deadline = time.monotonic() + min(timeout, ARTWORK_TIMEOUT)
        if _deadline is not None:
            deadline = min(deadline, _deadline)
        endpoint = (address if _generation else socket.gethostbyname(address), port)
        # Include time queued behind another transfer in the caller's budget.
        if not self._artwork_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            return None
        try:
            return self._read_artwork(
                endpoint, source, revision, size, deadline, expected_node_id, _generation, _cancelled,
            )
        finally:
            with self._lock:
                self._artwork_requests.clear()
                self._chunks.clear()
            self._artwork_lock.release()

    def _read_artwork(self, endpoint: tuple[str, int], source: int, revision: int, size: int,
                      deadline: float, expected_node_id: int | None, generation: int,
                      cancelled: threading.Event | None) -> Optional[bytes]:
        with self._lock:
            subscription = self._subscriptions.get(endpoint)
            epoch = subscription.epoch if subscription is not None else None
            if (generation or expected_node_id is not None) and not self._can_send(
                subscription, expected_node_id, generation
            ):
                return None
        offsets = list(range(0, size, ARTWORK_CHUNK_BYTES))
        received: dict[int, bytes] = {}
        sent_at: dict[int, float] = {}
        while len(received) < len(offsets):
            now = time.monotonic()
            if now >= deadline or (cancelled is not None and cancelled.is_set()):
                return None
            in_flight = [o for o in offsets if o not in received and now - sent_at.get(o, -1.0) < ARTWORK_RETRY]
            with self._lock:
                if not self._running or self._subscriptions.get(endpoint) is not subscription or (
                    subscription is not None and subscription.epoch != epoch
                ):
                    return None
                for offset in offsets:
                    if len(in_flight) >= ARTWORK_WINDOW:
                        break
                    if offset in received or offset in in_flight:
                        continue
                    length = min(ARTWORK_CHUNK_BYTES, size - offset)
                    self._artwork_requests[(endpoint, source, revision, offset)] = size
                    self._send(endpoint, encode_artwork_request(self.client_id, source, length, revision, offset))
                    sent_at[offset] = now
                    in_flight.append(offset)
            self._chunk_event.wait(min(0.05, max(0.0, deadline - time.monotonic())))
            self._chunk_event.clear()
            with self._lock:
                if not self._running or self._subscriptions.get(endpoint) is not subscription or (
                    subscription is not None and subscription.epoch != epoch
                ):
                    return None
                for offset in offsets:
                    key = (endpoint, source, revision, offset)
                    chunk = self._chunks.pop(key, None)
                    if chunk is None:
                        continue
                    self._artwork_requests.pop(key, None)
                    total, data = chunk
                    if total != size or not data:
                        return None  # the image changed under us
                    received[offset] = data
        if len(received) < len(offsets):
            return None
        return b"".join(received[o] for o in offsets)

    # Internals

    def _send_subscribe(self, subscription: Subscription) -> None:
        datagram = encode_subscribe(
            self.client_id, subscription.cookie, subscription.session, topics=subscription.topics,
        )
        if self._send(subscription.endpoint, datagram):
            subscription._sent_topics = subscription.topics

    def _raise_callback_error(self) -> None:
        if self._callback_error is not None:
            raise self._callback_error

    def _can_send(self, subscription: Subscription | None, node_id: int | None, generation: int) -> bool:
        return (
            subscription is not None
            and subscription.generation == generation
            and node_id in (None, subscription.node_id)
            and subscription.subscribed
            and (not (subscription.granted or 0) & STATE_TOPICS or subscription.state is not None)
            and subscription.heard is not None
            and time.monotonic() - subscription.heard < STALE_AFTER
        )

    def _send(self, endpoint: tuple[str, int], datagram: bytes) -> bool:
        try:
            self._socket.sendto(datagram, endpoint)
        except OSError:
            return False
        return True

    def _unsubscribe_queued(self) -> None:
        for endpoint, session in self._unsubscribes:
            self._send(endpoint, encode_unsubscribe(self.client_id, session))
        self._unsubscribes.clear()

    def _interrupt_rpc(self, endpoint: tuple[str, int]) -> None:
        rpc = self._rpcs.get(endpoint)
        if rpc is not None and rpc.pending is not None and rpc.pending.ack is None:
            rpc.pending.interrupted = "unavailable"
            rpc.pending.event.set()

    def _emit(self, subscription: Subscription, packet_type: int, now: float, payload: bytes = b"") -> None:
        if self._on_update is not None:
            self._on_update(subscription, packet_type, payload, now)

    def _liveness(self, subscription: Subscription, availability: str, now: float) -> None:
        if availability != subscription.availability:
            subscription.availability = availability
            self._emit(subscription, _LIVENESS, now)

    def _heard(self, subscription: Subscription, sender: int, now: float) -> None:
        subscription.node_id = sender
        subscription.heard = now
        self._liveness(subscription, "online", now)

    def _lose_subscription(self, subscription: Subscription, status: str, now: float) -> None:
        if subscription.subscribed or subscription.sequence is not None:
            subscription.restart()
        subscription.subscribed = False
        subscription.granted = None
        subscription.last_reply = status
        self._interrupt_rpc(subscription.endpoint)
        self._chunk_event.set()
        self._emit(subscription, SUBSCRIBE_REPLY, now)

    def _recover_sequence(self, subscription: Subscription, last: float, now: float) -> None:
        # A delayed pre-reboot packet can put the sequence ahead of the live stream.
        # Require a fresh grant instead of trusting an old packet after a long gap.
        if now - last >= STALE_AFTER:
            subscription.session = _random(32)
            self._lose_subscription(subscription, "lost", now)
            subscription.next_keepalive = 0.0

    def _keepalive_loop(self) -> None:
        while not self._stopped.wait(0.05):
            now = time.monotonic()
            with self._lock:
                if not self._running:
                    return
                self._unsubscribe_queued()
                for subscription in self._subscriptions.values():
                    heard = subscription.watched if subscription.heard is None else subscription.heard
                    age = now - heard
                    if age >= STALE_AFTER and subscription.availability in ("online", "unknown"):
                        self._liveness(subscription, "stale", now)
                        if subscription.generation and subscription.subscribed:
                            self._lose_subscription(subscription, "lost", now)
                    if age >= OFFLINE_AFTER and subscription.availability != "offline":
                        if subscription.generation:
                            subscription.session = _random(32)
                            subscription.cookie = 0
                        self._liveness(subscription, "offline", now)
                    if now >= subscription.next_keepalive:
                        slow = subscription.last_reply == "full" or age >= OFFLINE_AFTER
                        subscription.next_keepalive = now + (5.0 if slow else KEEPALIVE)
                        subscription.cookie_retry = True
                        self._send_subscribe(subscription)

    def _receive_loop(self) -> None:
        while self._running:
            try:
                datagram, source = self._socket.recvfrom(MAX_DATAGRAM + 1)
            except socket.timeout:
                continue
            except OSError:
                return
            header = decode_header(datagram)
            if header is None:
                continue
            packet_type, sender, payload = header
            now = time.monotonic()
            with self._lock:
                if not self._running:
                    return
                subscription = self._subscriptions.get(source)
                if subscription is not None:
                    # A fresh session after offline can establish a new unknown peer at this
                    # address. Only its SubscribeReply can replace a previously verified ID.
                    replaceable = (subscription.generation and subscription.expected_node_id is None
                                   and subscription.availability == "offline"
                                   and packet_type == SUBSCRIBE_REPLY)
                    if subscription.expected_node_id not in (None, sender) or (
                        subscription.node_id not in (None, sender) and not replaceable
                    ):
                        continue
                if packet_type == SUBSCRIBE_REPLY and subscription is not None:
                    self._receive_subscribe(subscription, sender, payload, now)
                    continue
                if packet_type == ACK:
                    self._receive_ack(source, subscription, sender, payload, now)
                    continue
                if packet_type == ARTWORK_CHUNK:
                    self._receive_chunk(source, subscription, sender, payload, now)
                    continue
                if subscription is None or not subscription.subscribed:
                    continue
                callback, arguments = self._receive_sample(subscription, packet_type, sender, payload, now)
            if callback is not None:
                try:
                    callback(subscription, *arguments)
                except Exception as error:  # other callbacks and receives can continue
                    if self._callback_error is None:
                        self._callback_error = error

    def _receive_subscribe(self, subscription: Subscription, sender: int, payload: bytes, now: float) -> None:
        reply = decode_subscribe_reply(payload)
        if reply is None or reply["session"] != subscription.session:
            return
        status = reply["status"]
        if status == "accepted" and reply["topics"] & ~subscription.topics:
            return  # a delayed reply for a different topic request
        self._heard(subscription, sender, now)
        if status == "accepted":
            if ((subscription.granted or 0) ^ reply["topics"]) & STATE_TOPICS:
                subscription.state = None
                subscription.last_state = 0.0
            if not reply["topics"] & TOPICS["group_topology"]:
                subscription.topology = None
            subscription.last_reply = status
            subscription.cookie = reply["cookie"]
            subscription.granted = reply["topics"]
            subscription.subscribed = True
            self._emit(subscription, SUBSCRIBE_REPLY, now, payload)
        else:
            self._lose_subscription(subscription, status, now)
            if status == "full":
                subscription.next_keepalive = now + 5.0
            elif status == "cookie_required":
                subscription.cookie = reply["cookie"]
                # Bound the immediate answer to one per keepalive period.
                if subscription.cookie_retry:
                    subscription.cookie_retry = False
                    self._send_subscribe(subscription)

    def _receive_ack(self, endpoint: tuple[str, int], subscription: Subscription | None,
                     sender: int, payload: bytes, now: float) -> None:
        ack = decode_ack(payload)
        rpc = self._rpcs.get(endpoint)
        pending = rpc.pending if rpc is not None else None
        if (ack is None or pending is None or pending.request_id != ack["request_id"]
                or pending.expected_node_id not in (None, sender) or now >= pending.deadline
                or not pending.attempts or (pending.event.is_set() and pending.ack is None)):
            return
        first = pending.ack is None
        status = ack["status"]
        if first and not (status == "busy" and pending.ignore_busy):
            if subscription is not None and subscription.generation and pending.attempts > 1 and status in (
                "not_subscribed", "stale"
            ):
                # A retransmission after losing the slot says nothing about prior execution.
                ack["uncertain"] = True
            pending.ack = ack
            pending.event.set()
        if subscription is None:
            return
        self._heard(subscription, sender, now)
        if status == "not_subscribed":
            subscription.cookie = 0
            self._lose_subscription(subscription, status, now)
            subscription.next_keepalive = 0.0
        elif status == "stale" and first:
            assert rpc is not None
            subscription.session = _random(32)
            self._lose_subscription(subscription, status, now)
            subscription.next_keepalive = 0.0
            rpc.next_request = _random(31)

    def _receive_chunk(self, endpoint: tuple[str, int], subscription: Subscription | None,
                       sender: int, payload: bytes, now: float) -> None:
        chunk = decode_artwork_chunk(payload)
        if chunk is None or (subscription is not None and subscription.generation and not subscription.subscribed):
            return
        key = (endpoint, chunk["source"], chunk["revision"], chunk["offset"])
        size = self._artwork_requests.get(key)
        if size is None or key in self._chunks:
            return
        expected = min(ARTWORK_CHUNK_BYTES, size - chunk["offset"])
        if chunk["total_size"] == size and len(chunk["bytes"]) != expected:
            return
        self._chunks[key] = (chunk["total_size"], chunk["bytes"])
        self._chunk_event.set()
        if subscription is not None:
            self._heard(subscription, sender, now)

    def _receive_sample(self, subscription: Subscription, packet_type: int, sender: int,
                        payload: bytes, now: float) -> tuple[Callable[..., None] | None, tuple]:
        topics = subscription.topics & (subscription.granted or 0)
        callback: Callable[..., None] | None = None
        arguments: tuple = ()
        if packet_type == STATE and topics & STATE_TOPICS:
            state = decode_state(sender, payload, _granted=topics)
            if state is None:
                return None, ()
            if (state["sequence"] == subscription.sequence
                    or _older(state["sequence"], subscription.sequence)
                    or _older(state["revision"], subscription.revision)):
                self._recover_sequence(subscription, subscription.last_state, now)
                return None, ()
            subscription.sequence = state["sequence"]
            subscription.revision = state["revision"]
            subscription.state = merge_debug(state, subscription.debug) if subscription.debug else state
            subscription.last_state = now
            callback = self.on_state
        elif packet_type == GROUP_TOPOLOGY and topics & TOPICS["group_topology"]:
            topology = decode_group_topology(sender, payload)
            if topology is None:
                return None, ()
            if topology[0] == subscription.topology_sequence or _older(topology[0], subscription.topology_sequence):
                self._recover_sequence(subscription, subscription._last_topology, now)
                return None, ()
            subscription.topology_sequence, subscription.topology = topology
            subscription._last_topology = now
        elif packet_type == DEBUG and topics & TOPICS["debug"]:
            debug = decode_debug(sender, payload)
            if debug is None or debug["sequence"] == subscription.debug_sequence or _older(
                debug["sequence"], subscription.debug_sequence
            ):
                return None, ()
            subscription.debug_sequence = debug["sequence"]
            subscription.debug = debug
            if subscription.state is not None:
                subscription.state = merge_debug(subscription.state, debug)
        elif packet_type == MONITOR and topics & TOPICS["monitor"]:
            monitor = decode_monitor(sender, payload)
            if monitor is None:
                return None, ()
            if subscription.monitor is not None:
                last = subscription.monitor["sequence"]
                if monitor["sequence"] == last or _older(monitor["sequence"], last):
                    return None, ()
            subscription.monitor = monitor
            callback = self.on_monitor
        elif packet_type == DEVICE and topics & TOPICS["device"]:
            part = decode_device(payload)
            if part is None or not self._retain_device_part(subscription, part):
                return None, ()
            callback = self.on_device
        elif packet_type == LOG and topics & TOPICS["log"]:
            log = decode_log(payload)
            if log is None or not log["lines"]:
                return None, ()
            callback = self.on_log
            arguments = (log,)
        else:
            return None, ()
        self._heard(subscription, sender, now)
        self._emit(subscription, packet_type, now, payload)
        return callback, arguments

    def _retain_device_part(self, subscription: Subscription, part: dict) -> bool:
        device = subscription.device
        sequence = part["sequence"]
        index, count = part["part"], part["parts"]
        if device is None or device["schema"] != part["schema"]:
            if device is not None:
                if sequence == device["sequence"] or _older(sequence, device["sequence"]):
                    return False
                # Reusing a schema name cannot revive bodies from its previous use.
                subscription._device_schema_floor = sequence
            device = subscription.device = {"sequence": sequence, "schema": part["schema"], "parts": {}}
            subscription.device_sequences.clear()
            newest = True
        else:
            if _older(sequence, subscription._device_schema_floor):
                return False
            previous = subscription.device_sequences.get(index)
            if sequence == previous or _older(sequence, previous):
                return False
            latest = device["sequence"]
            if sequence == latest and subscription.device_part_count != count:
                return False
            newest = sequence != latest and not _older(sequence, latest)
            if not newest and index >= subscription.device_part_count:
                return False

        if newest:
            device["sequence"] = sequence
            subscription.device_part_count = count
            # A newer shape makes excluded indices absent, even ones whose
            # bodies never arrived. A later expansion cannot restore old data.
            for excluded in range(count, MAX_DEVICE_PARTS):
                device["parts"].pop(excluded, None)
                subscription.device_sequences[excluded] = sequence
        device["parts"][index] = part["body"]
        subscription.device_sequences[index] = sequence
        return True
