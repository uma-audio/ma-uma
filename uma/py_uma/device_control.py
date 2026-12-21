"""Synchronous bridge device commands for operator tools and bench automation."""

import socket
import time
from typing import Unpack
from uuid import uuid4

from google.protobuf.message import DecodeError  # type: ignore[import-untyped]

from . import _device, conductor

ACTIONS = _device.ACTIONS
MEDIA_ACTIONS = _device.MEDIA_ACTIONS
MEDIA_SUBMIT = _device.MEDIA_SUBMIT
SPEAKER_ACTIONS = _device.SPEAKER_ACTIONS
STM32_LOG_LEVELS = _device.STM32_LOG_LEVELS
STM32_LOG_MODULES = _device.STM32_LOG_MODULES
media_command = _device.media_command


class DeviceControlError(RuntimeError):
    """The operator command failed or the bridge returned an unusable reply."""

    def __init__(
        self,
        status: str,
        error: int = 0,
        reply: dict | None = None,
        *,
        ack_status: str | None = None,
    ) -> None:
        operation = reply.get("id") if reply is not None else None
        detail = f", operation {operation}" if operation is not None else ""
        super().__init__(f"device command: {status} (error {error}{detail})")
        self.status, self.error = status, error
        self.reply = reply
        self.ack_status = ack_status


def command(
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
    **speaker: Unpack[_device.SpeakerArguments],
) -> tuple[int, bytes]:
    """Encode an operator action for use with an existing bench connection."""
    request = _device.request(
        action,
        address=address,
        tag=tag,
        level=level,
        module=module,
        name=name,
        operation=operation,
        url=url,
        gain=gain,
        **speaker,
    )
    return conductor.command_application(request.SerializeToString())


def media_result(ack: dict) -> dict:
    """Decode a media Ack into the operator result fields."""
    status = ack["status"]
    try:
        reply = _device.pb.DeviceReply.FromString(ack.get("application", b""))
    except DecodeError:
        return {"status": "invalid_media_reply" if status == "ok" else status, "device_error": 0}
    if status == "failed":
        status = _device.MEDIA_ERRORS.get(reply.error, status)
    result = {"status": status, "device_error": reply.error}
    if reply.HasField("media_status"):
        operation = reply.media_status
        result.update(
            state=operation.state, position_frames=operation.position_frames, error=operation.error
        )
    elif status == "ok":
        result["status"] = "invalid_media_reply"
    return result


def decode_reply(action: str, ack: dict, *, operation: str | None = None) -> dict:
    """Decode an operator Ack and raise on a transport or device refusal."""
    status = ack["status"]
    if action in MEDIA_ACTIONS:
        result = media_result(ack)
        result["id"] = operation
        if result["status"] != "ok" or result["device_error"]:
            raise DeviceControlError(
                result["status"], result["device_error"], result, ack_status=status
            )
        return result
    try:
        reply = _device.pb.DeviceReply.FromString(ack.get("application", b""))
    except DecodeError:
        raise DeviceControlError(
            "invalid_device_reply" if status == "ok" else status, ack_status=status
        ) from None
    result = _device.admin_reply(reply)
    if action in SPEAKER_ACTIONS:
        reason = _device.speaker_result(reply)
        if status != "ok" or reply.error:
            raise DeviceControlError(
                reason.value if reason else status, reply.error, result, ack_status=status
            )
        if not _device.valid_speaker_reply(action, reply):
            raise DeviceControlError("invalid_speaker_reply", reply.error, ack_status=status)
        return result
    if status != "ok" or reply.error:
        raise DeviceControlError(status, reply.error, result, ack_status=status)
    if action == "check-for-updates" and (
        reply.WhichOneof("result") != "update_check"
        or reply.update_check.status
        not in (_device.pb.UPDATE_CHECK_UPDATING, _device.pb.UPDATE_CHECK_NO_NEW_UPDATE)
    ):
        raise DeviceControlError("invalid_update_check_reply", ack_status=status)
    return result


def run(
    host: str,
    action: str,
    *,
    address: str | None = None,
    port: int = 4011,
    expected_node: str | None = None,
    timeout: float = 5.0,
    tag: str = "*",
    level: str = "info",
    module: int = 0,
    name: str | None = None,
    operation: str | None = None,
    url: str | None = None,
    gain: int | None = None,
    **speaker: Unpack[_device.SpeakerArguments],
) -> dict:
    """Verify a UDP subscription, dispatch an operator command, and decode its reply."""
    if action in MEDIA_SUBMIT and operation is None:
        operation = uuid4().hex
    request = command(
        action,
        address=address,
        tag=tag,
        level=level,
        module=module,
        name=name,
        operation=operation,
        url=url,
        gain=gain,
        **speaker,
    )
    if action == "check-for-updates":
        timeout = max(timeout, 65.0)
    host = socket.gethostbyname(host)
    client = conductor.ControlClient()
    try:
        subscription = client.watch(host, port, topics=conductor.TOPICS["node"])
        deadline = time.monotonic() + timeout
        while True:
            if subscription.subscribed:
                if (
                    subscription.granted is not None
                    and not subscription.granted & conductor.TOPICS["node"]
                ):
                    raise DeviceControlError("node_topic_denied")
                state = subscription.state
                if state is not None:
                    break
            if time.monotonic() >= deadline:
                raise DeviceControlError("subscription_timeout")
            time.sleep(0.01)
        node_id = int(state["id"], 16)
        if expected_node is not None and node_id != int(expected_node, 16):
            raise DeviceControlError("wrong_node")
        ack = client.command(
            host,
            port,
            *request,
            timeout=timeout,
            expected_node_id=node_id,
            retry_busy=action in SPEAKER_ACTIONS,
        )
        return decode_reply(action, ack, operation=operation)
    finally:
        client.close()
