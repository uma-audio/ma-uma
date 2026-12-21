"""Manage individual Bluetooth pairings from a speaker's settings."""

from __future__ import annotations

import asyncio
import re
from typing import TYPE_CHECKING

from music_assistant_models.config_entries import ConfigActionResult, ConfigEntry
from music_assistant_models.enums import ConfigEntryType
from music_assistant_models.errors import ActionUnavailable

from .device import device_command

if TYPE_CHECKING:
    from .py_uma import UmaClient

_OPEN = "uma_pairing_open"
_CLOSE = "uma_pairing_close"
_LIST = "uma_paired_devices"
_FORGET = "uma_forget_"


def _button(
    key: str,
    label: str,
    caption: str,
    *,
    description: str | None = None,
    destructive: bool = False,
) -> ConfigEntry:
    return ConfigEntry(
        key=key,
        type=ConfigEntryType.ACTION,
        action=key,
        label=label,
        action_label=caption,
        description=description,
        destructive=destructive,
    )


class BluetoothSettings:
    """Keep the last requested list in memory only, scoped to this speaker."""

    def __init__(self, client: UmaClient, node_id: int) -> None:
        self._client = client
        self._node_id = node_id
        self._lock = asyncio.Lock()
        self._devices: dict[str, bool] | None = None

    def clear(self) -> None:
        self._devices = None

    def entries(self) -> list[ConfigEntry]:
        entries = [
            _button(
                _OPEN,
                "Bluetooth pairing",
                "Start pairing",
                description="Disconnects the current phone and allows pairing for up to three minutes.",
            ),
            _button(_CLOSE, "Bluetooth pairing", "Stop pairing"),
            _button(
                _LIST,
                "Paired Bluetooth devices",
                "Refresh devices",
                description="No paired devices."
                if self._devices == {}
                else "Show paired addresses and connection status.",
            ),
        ]
        for address, connected in (self._devices or {}).items():
            status = "connected" if connected else "disconnected"
            entries.append(
                _button(
                    _FORGET + address,
                    f"Bluetooth {address} ({status})",
                    "Forget device",
                    destructive=True,
                    description=f"Remove {address} from this speaker. To reconnect, pair it again.",
                )
            )
        return entries

    async def handle(
        self, action: str
    ) -> ConfigActionResult | list[ConfigEntry] | None:
        if action not in (_OPEN, _CLOSE, _LIST) and not action.startswith(_FORGET):
            return None
        async with self._lock:
            if action in (_OPEN, _CLOSE):
                opening = action == _OPEN
                await device_command(
                    self._client,
                    self._node_id,
                    "pairing-on" if opening else "pairing-off",
                )
                if self._devices is not None:
                    # Clear stale connection status and remove the old Forget
                    # buttons from the open settings form as well.
                    self.clear()
                    return self.entries()
                return ConfigActionResult(
                    message="Bluetooth pairing opened for up to three minutes."
                    if opening
                    else "Bluetooth pairing closed."
                )
            if action == _LIST:
                self.clear()
                reply = await device_command(self._client, self._node_id, "devices")
                devices = {d["address"]: d["connected"] for d in reply["devices"]}
                if any(
                    not re.fullmatch(r"(?:[a-f0-9]{2}:){5}[a-f0-9]{2}", addr)
                    for addr in devices
                ):
                    raise ActionUnavailable(
                        "Invalid Bluetooth address from Uma speaker"
                    )
                self._devices = devices
            else:
                address = action.removeprefix(_FORGET)
                if not self._devices or address not in self._devices:
                    raise ActionUnavailable("Refresh paired Bluetooth devices first")
                await device_command(
                    self._client, self._node_id, "forget", address=address
                )
                if self._devices is not None:
                    self._devices.pop(address, None)
            # MA re-renders the complete settings page for any list result.
            return self.entries()
