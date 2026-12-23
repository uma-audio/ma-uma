# SPDX-FileCopyrightText: 2026 x-tech UG (haftungsbeschränkt)
# SPDX-License-Identifier: Apache-2.0

"""Bridge DeviceState access for operator tools and hardware-in-the-loop callers.

The state-to-dict conversion is adapted from firmware tools/hil/hil/__init__.py
at 3d26eaeaecad7ae9a33a1241ec08d3eff3357b45.
"""

from collections.abc import Mapping
from typing import Any
from urllib.request import urlopen

from google.protobuf.message import DecodeError, Message  # type: ignore[import-untyped]

from ._generated import bridge_device_pb2

pb: Any = bridge_device_pb2  # public bridge schema for bench and wire-fixture callers
DeviceState: Any = pb.DeviceState
BRIDGE_DEVICE_SCHEMA = DeviceState.DESCRIPTOR.full_name


def parse_device_state(body: bytes) -> Message:
    """Parse a bridge state body, preserving protobuf field presence."""
    try:
        return DeviceState.FromString(body)
    except DecodeError as exc:
        raise ValueError(f"the state does not decode as bridge.DeviceState: {exc}") from exc


def merge_device_state(parts: Mapping[int, bytes]) -> Message:
    """Merge the newest bodies by part index into a fresh bridge state message."""
    state = DeviceState()
    for index in sorted(parts):
        state.MergeFrom(parse_device_state(parts[index]))
    return state


def _fields(message: Message) -> dict[str, Any]:
    def plain(field: Any, value: Any) -> Any:
        if field.message_type is not None:
            return _fields(value)
        if field.enum_type is not None and value in field.enum_type.values_by_number:
            return field.enum_type.values_by_number[value].name
        return value

    values = {}
    for field in message.DESCRIPTOR.fields:
        value = getattr(message, field.name)
        values[field.name] = (
            [plain(field, item) for item in value] if field.is_repeated else plain(field, value)
        )
    return values


def device_state_dict(state: Message) -> dict[str, Any]:
    """Return the bridge JSON shape with default values and integer precision."""
    values = _fields(state)
    # Other parts of a multipart sample carry no player or hardware readings.
    if not state.HasField("speaker"):
        del values["speaker"]
    elif not state.speaker.HasField("microphone_privacy"):
        del values["speaker"]["microphone_privacy"]
    firmware = values.pop("firmware")
    memory, log = values["memory"], values["log"]
    values.update(
        target=firmware["target"], firmware=firmware["version"],
        build_date=firmware["build_date"], idf=firmware["idf"],
        free_heap=memory.pop("free_heap"), min_free_heap=memory.pop("min_free_heap"),
    )
    log["levels"] = {tag["tag"]: tag["level"] for tag in log["tags"]}
    log["tags"] = [tag["tag"] for tag in log["tags"]]
    values["clock"]["now_ns"] = str(values["clock"]["now_ns"])
    return values


def decode_state(body: bytes) -> dict[str, Any]:
    """Decode the protobuf body returned by the bridge's GET /api/system/state."""
    return device_state_dict(parse_device_state(body))


def read_http_state(address: str, *, port: int = 80, timeout: float = 3.0) -> dict[str, Any]:
    """Read a bridge's debug HTTP state from a synchronous bench caller."""
    with urlopen(f"http://{address}:{port}/api/system/state", timeout=timeout) as response:
        return decode_state(response.read())
