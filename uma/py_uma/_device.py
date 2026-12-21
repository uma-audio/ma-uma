"""Private codec for firmware device commands and replies."""

import re
from typing import Any, TypedDict, Unpack
from urllib.parse import urlsplit

from google.protobuf.json_format import MessageToDict  # type: ignore[import-untyped]

from . import conductor as cc
from ._generated import bridge_device_pb2
from .models import PlayerAction, SpeakerResult

pb: Any = bridge_device_pb2


SPEAKER_ACTIONS = ("speaker-info", "feature-page", "set-feature", "player-state", "player-command")


class SpeakerArguments(TypedDict, total=False):
    catalog_revision: int | None
    cursor: int | None
    feature_id: int | None
    choice: int | None
    player_action: PlayerAction | str | None
    volume: float | None
    muted: bool | None


def _uint(value: int | None, name: str, bits: int, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value < 1 << bits:
        raise ValueError(f"{name} must be an integer in [{minimum}, {2**bits - 1}]")
    return value


def _speaker_request(
    action: str,
    *,
    catalog_revision: int | None = None,
    cursor: int | None = None,
    feature_id: int | None = None,
    choice: int | None = None,
    player_action: PlayerAction | str | None = None,
    volume: float | None = None,
    muted: bool | None = None,
    url: str | None = None,
) -> Any:
    message = pb.DeviceCommand()
    if action != "player-command" and any(
        item is not None for item in (player_action, volume, muted, url)
    ):
        raise ValueError("player arguments require player-command")
    if action != "set-feature" and (feature_id is not None or choice is not None):
        raise ValueError("a feature ID and choice require set-feature")
    if action != "feature-page" and cursor is not None:
        raise ValueError("a cursor requires feature-page")
    if action in ("feature-page", "set-feature"):
        revision = _uint(catalog_revision, "catalog revision", 64, 1)
        if action == "feature-page":
            message.feature_page.catalog_revision = revision
            message.feature_page.cursor = 0 if cursor is None else _uint(cursor, "cursor", 32)
        else:
            message.set_feature.catalog_revision = revision
            message.set_feature.id = _uint(feature_id, "feature ID", 32, 1)
            message.set_feature.choice = _uint(choice, "choice", 32)
    elif catalog_revision is not None:
        raise ValueError("a catalog revision requires feature-page or set-feature")
    elif action == "player-command":
        try:
            kind = PlayerAction(player_action or "")
        except ValueError:
            raise ValueError("invalid native player action") from None
        command = message.player_command
        command.action = pb.PlayerCommand.Action.Value(kind.name)
        if (
            (volume is not None) != (kind is PlayerAction.SET_VOLUME)
            or ((muted is not None) != (kind is PlayerAction.SET_MUTED))
            or (url is not None) != (kind in (PlayerAction.PLAY_URL, PlayerAction.ANNOUNCE))
        ):
            raise ValueError("supply only the matching player argument")
        if volume is not None:
            if type(volume) not in (int, float) or not 0 <= volume <= 1:
                raise ValueError("volume must be a finite number in [0, 1]")
            command.volume = volume
        if muted is not None:
            if type(muted) is not bool:
                raise ValueError("muted must be a boolean")
            command.muted = muted
        if url is not None:
            command.url = validate_url(url)
    else:
        getattr(message, action.replace("-", "_")).SetInParent()
    return message


def speaker_result(reply: Any) -> SpeakerResult | None:
    if reply is None or reply.WhichOneof("result") != "speaker_result":
        return None
    try:
        name = pb.SpeakerResult.Name(reply.speaker_result).removeprefix("SPEAKER_")
        return SpeakerResult[name]
    except (ValueError, KeyError):
        return None


def valid_speaker_reply(action: str, reply: Any) -> bool:
    if reply is None or reply.error:
        return False
    if action in ("player-command", "set-feature"):
        return speaker_result(reply) is SpeakerResult.ACCEPTED
    field = action.replace("-", "_")
    if reply.WhichOneof("result") != field:
        return False
    if action == "player-state":
        return 0 <= reply.player_state.volume <= 1
    if action == "feature-page":
        return bool(reply.feature_page.catalog_revision and reply.feature_page.features)
    return bool(reply.speaker_info.catalog_revision)


MEDIA_SUBMIT = ("play-music", "play-announcement")
MEDIA_ACTIONS = (*MEDIA_SUBMIT, "media-status", "media-stop", "media-pause", "media-resume")
ACTIONS = (
    "pairing-on",
    "pairing-off",
    "devices",
    "forget",
    "forget-all",
    "restart",
    "wifi-clear",
    "stm32-log-levels",
    "esp-log-level",
    "stm32-log-level",
    "check-for-updates",
    "factory-reset",
    "set-name",
    *MEDIA_ACTIONS,
    *SPEAKER_ACTIONS,
)
STM32_LOG_MODULES = (
    "all",
    "application",
    "audio",
    "comms",
    "boot",
    "diagnostics",
    "dsp",
    "amplifier",
    "uart",
)
STM32_LOG_LEVELS = ("trace", "debug", "info", "warning", "error", "critical", "off")
MEDIA_ERRORS = {259: "conflict", 261: "not_found", 262: "unavailable"}
_OPERATION_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_AUTHORITY = re.compile(r"(?:[A-Za-z0-9._-]+|\[[0-9A-Fa-f:.]+\])(?::[0-9]+)?")


def validate_operation_id(operation: str | None) -> str:
    if operation is None or _OPERATION_ID.fullmatch(operation) is None:
        raise ValueError("media operation ID must contain 1–64 ASCII letters, digits, _ or -")
    return operation


def validate_url(url: str | None) -> str:
    error = "media URL must be a direct HTTP(S) URL of at most 1200 ASCII bytes"
    if (
        not isinstance(url, str)
        or not url
        or len(url) > 1200
        or not url.startswith(("http://", "https://"))
        or any(not 33 <= ord(character) <= 126 for character in url)
        or "#" in url
    ):
        raise ValueError(error)
    try:
        parsed = urlsplit(url)
        if _AUTHORITY.fullmatch(parsed.netloc) is None or parsed.port == 0:
            raise ValueError(error)
    except ValueError:
        raise ValueError(error) from None
    return url


def request(
    action: str,
    *,
    address: str | None = None,
    tag: str = "*",
    level: str = "info",
    module: int = 0,
    name: str | None = None,
    operation: str | None = None,
    url: str | None = None,
    gain: int | None = None,
    **speaker: Unpack[SpeakerArguments],
) -> Any:
    if action in SPEAKER_ACTIONS:
        if operation is not None or gain is not None:
            raise ValueError("native speaker commands take no operation ID or gain")
        return _speaker_request(action, url=url, **speaker)
    if any(value is not None for value in speaker.values()):
        raise ValueError("speaker arguments require a speaker command")
    message = pb.DeviceCommand()
    if action in MEDIA_ACTIONS:
        operation = validate_operation_id(operation)
        field = action.replace("-", "_")
        if action in MEDIA_SUBMIT:
            submit = getattr(message, field)
            submit.id, submit.url = operation, validate_url(url)
            if action == "play-announcement" and gain is not None:
                if type(gain) is not int or not 0 <= gain <= 100:
                    raise ValueError("announcement gain must be between 0 and 100")
                submit.gain = gain
        else:
            setattr(message, field, operation)
    elif action.startswith("pairing-") and action in ACTIONS:
        message.bluetooth_pairing = action == "pairing-on"
    elif action == "set-name":
        if (
            not name
            or not name.strip(" ")
            or len(name.encode()) > 31
            or any(ord(c) < 32 or c in "\x7f\ufffe\uffff" for c in name)
        ):
            raise ValueError(
                "set-name requires a nonblank name of at most 31 UTF-8 bytes without control characters"
            )
        message.set_name = name
    elif action == "forget":
        try:
            raw = bytes.fromhex((address or "").replace(":", "").replace("-", ""))
        except ValueError as exc:
            raise ValueError("forget requires a six-byte Bluetooth address") from exc
        if len(raw) != 6:
            raise ValueError("forget requires a six-byte Bluetooth address")
        message.bluetooth_forget.address = raw
    elif action == "esp-log-level":
        if len(tag.encode()) > 31 or level not in (
            "none",
            "error",
            "warn",
            "info",
            "debug",
            "verbose",
        ):
            raise ValueError("invalid ESP tag or level")
        message.esp_log_level.tag, message.esp_log_level.level = tag, level
    elif action == "stm32-log-level":
        if module not in range(len(STM32_LOG_MODULES)) or level not in STM32_LOG_LEVELS:
            raise ValueError("invalid STM32 module or level")
        message.stm32_log_level.module = module
        message.stm32_log_level.level = STM32_LOG_LEVELS.index(level)
    else:
        admin_field = {
            "stm32-log-levels": "stm32_log_levels",
            "check-for-updates": "check_for_updates",
            "devices": "bluetooth_devices",
            "forget-all": "bluetooth_forget_all",
            "restart": "restart",
            "wifi-clear": "wifi_clear",
            "factory-reset": "factory_reset",
        }.get(action)
        if admin_field is None:
            raise ValueError(f"unknown device action: {action}")
        getattr(message, admin_field).SetInParent()
    return message


def media_command(
    action: str, *, operation: str, url: str | None = None, gain: int | None = None
) -> tuple[int, bytes]:
    if action not in MEDIA_ACTIONS:
        raise ValueError(f"unknown media action: {action}")
    message = request(action, operation=operation, url=url, gain=gain)
    return cc.command_application(message.SerializeToString())


def admin_reply(reply: Any) -> dict:
    result = {
        "error": reply.error,
        "wifi_cleared": reply.wifi_cleared,
        "factory_reset": reply.factory_reset,
        "devices": [
            {"address": ":".join(f"{b:02x}" for b in device.address), "connected": device.connected}
            for device in reply.devices
        ],
    }
    field = reply.WhichOneof("result")
    if field == "speaker_result":
        reason = speaker_result(reply)
        result[field] = reason.value if reason is not None else "unknown"
    elif field:
        result[field] = MessageToDict(
            getattr(reply, field),
            preserving_proto_field_name=True,
            always_print_fields_with_no_presence=field
            in (
                "stm32_log_level",
                "stm32_log_levels",
                "speaker_info",
                "feature_page",
                "player_state",
            ),
        )
        if field in ("speaker_info", "feature_page"):
            result[field]["catalog_revision"] = getattr(reply, field).catalog_revision
    return result
