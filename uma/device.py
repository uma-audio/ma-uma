"""One-shot speaker settings over the provider's existing Conductor subscription."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from music_assistant_models.errors import ActionUnavailable

from .py_uma import Availability, UmaError, device_control

if TYPE_CHECKING:
    from .py_uma import UmaClient


async def device_command(
    client: UmaClient, node_id: int, action: str, **arguments: str
) -> dict:
    """Dispatch an operator command on the same per-speaker lane as playback."""
    request = device_control.command(action, **arguments)
    # The pinned async facade has no operator methods. Reuse its transport so a
    # settings page never needs another subscription slot on the speaker.
    try:
        runtime = client._active()
    except RuntimeError as err:
        raise ActionUnavailable("Uma provider is offline") from err
    node = client.get_node(node_id)
    watch = runtime.discovery.current_watch(node_id)
    if (
        node is None
        or node.availability is not Availability.ONLINE
        or node.endpoint is None
        or watch is None
    ):
        raise ActionUnavailable("Uma speaker is offline")
    try:
        deadline = asyncio.get_running_loop().time() + 4
        async with asyncio.timeout_at(deadline):
            ack = await runtime.transport.command(
                node_id,
                node.endpoint,
                request,
                timeout=4,
                expected_watch=watch,
                retry_busy_until=deadline,
            )
        return device_control.decode_reply(
            action, {"status": ack.status.value, "application": ack.application}
        )
    except device_control.DeviceControlError as err:
        raise ActionUnavailable(f"Uma refused {action} ({err.status})") from err
    except (UmaError, OSError) as err:
        raise ActionUnavailable(
            f"Could not confirm {action} on the Uma speaker"
        ) from err
