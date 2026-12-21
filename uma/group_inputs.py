"""Rank every input of a native Uma group on the leader's existing connection."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from google.protobuf.message import DecodeError
from music_assistant_models.errors import PlayerCommandFailed
from music_assistant_models.player import (
    PlayerOption,
    PlayerOptionEntry,
    PlayerOptionType,
)

from .py_uma import AckStatus, Availability, CommandRejected, Role, conductor

if TYPE_CHECKING:
    from .py_uma import NodeSnapshot, UmaClient

type Watch = tuple[int, int]
type Key = tuple[int, int]
GROUP_INPUT = "group_input"
_TOPIC = conductor.TOPICS["group_inputs"]
_CHANGED = "The group inputs changed. Check the latest order and try again."


@contextmanager
def watch_inputs(
    client: UmaClient, on_page: Callable[[int, Watch, bytes, float], None]
) -> Iterator[None]:
    """Extend just this pinned py-uma receiver until its async API exposes GroupInputs.

    A second control socket would compete with Home Assistant for the two subscriber
    slots per address. Keep the existing identity checks, cookie, epoch and RPC lane.
    """
    loop = asyncio.get_running_loop()
    wire = client._active().transport._client
    send = wire._send_subscribe
    receive = wire._receive_sample
    active = True

    def subscribe(sub: conductor.Subscription) -> None:
        if (
            sub.state
            and sub.state.get("role") == "leader"
            and sub.state["leader"]["followers"]
        ):
            sub.topics |= _TOPIC
        else:
            sub.topics &= ~_TOPIC
        send(sub)
        # py-uma matches diagnostic grants against its own requested topic mask.
        if sub._sent_topics is not None:
            sub._sent_topics &= ~_TOPIC

    def deliver(sender: int, watch: Watch, payload: bytes, now: float) -> None:
        # A page may still be queued on the event loop after the client closes.
        if active:
            on_page(sender, watch, payload, now)

    def sample(
        sub: conductor.Subscription, kind: int, sender: int, payload: bytes, now: float
    ) -> tuple[Callable | None, tuple]:
        if kind != conductor.GROUP_INPUTS:
            return receive(sub, kind, sender, payload, now)
        if sub.subscribed and (sub.granted or 0) & _TOPIC:
            watch = (sub.generation, sub.epoch)
            loop.call_soon_threadsafe(deliver, sender, watch, payload, now)
        return None, ()

    with wire._lock:
        wire._send_subscribe = subscribe
        wire._receive_sample = sample
    try:
        yield
    finally:
        active = False
        with wire._lock:
            del wire._send_subscribe, wire._receive_sample


@dataclass(frozen=True)
class _Input:
    key: Key
    label: str


@dataclass(frozen=True)
class _Order:
    watch: Watch
    revision: int
    custom: bool
    inputs: tuple[_Input, ...]

    def value(self, key: Key | None = None) -> str:
        # A stale UI selection must never silently re-rank a newly formed group.
        suffix = f"{key[0]:016x}_{key[1]}" if key else "local"
        return f"{self.watch[0]}_{self.watch[1]}_{self.revision}_{suffix}"

    def option(self) -> PlayerOption:
        choices = [
            PlayerOptionEntry(
                key="local",
                name="Use speaker priorities",
                type=PlayerOptionType.STRING,
                value=self.value(),
            )
        ]
        for item in self.inputs:
            choices.append(
                PlayerOptionEntry(
                    key=f"input_{item.key[0]:016x}_{item.key[1]}",
                    name=item.label,
                    type=PlayerOptionType.STRING,
                    value=self.value(item.key),
                )
            )
        return PlayerOption(
            key=GROUP_INPUT,
            name="Preferred group input",
            type=PlayerOptionType.STRING,
            value=self.value(self.inputs[0].key if self.custom else None),
            options=choices,
        )


class GroupInputs:
    """Collect complete, current pages and confirm edits against the leader."""

    def __init__(
        self,
        client: UmaClient,
        node_id: int,
        publish: Callable[[PlayerOption | None], None],
    ) -> None:
        self._client = client
        self._node_id = node_id
        self._publish = publish
        self._order: _Order | None = None
        self._watch: Watch | None = None
        self._sequence: int | None = None
        self._parts: dict[int, _Input] = {}
        self._header: tuple[int, int, bool, bool] | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._updated = asyncio.Event()
        self._received = 0.0

    def clear(self) -> None:
        """Withdraw a stale option. Only a newer sequence may replace it."""
        self._parts.clear()
        self._header = None
        if self._timer:
            self._timer.cancel()
            self._timer = None
        if self._order:
            self._order = None
            self._publish(None)
        self._updated.set()

    def _current(self, watch: Watch) -> NodeSnapshot | None:
        runtime = self._client._active()
        node = self._client.get_node(self._node_id)
        if (
            node
            and node.availability is Availability.ONLINE
            and node.role is Role.LEADER
            and node.members
            and node.endpoint
            and runtime.discovery.current_watch(self._node_id) == watch
            and self._client._directory.observe(self._node_id).watch == watch
        ):
            return node
        return None

    def receive(self, watch: Watch, payload: bytes, now: float) -> None:
        """Accept out-of-order pages within one sequence, including across uint32 wrap."""
        node = self._current(watch)
        if not node or time.monotonic() - now >= conductor.STALE_AFTER:
            return
        try:
            page = conductor.pb.GroupInputs.FromString(payload)
        except DecodeError:
            return
        if watch != self._watch:
            self.clear()
            self._watch = watch
            self._sequence = None
        header = (page.revision, page.total, page.complete, page.custom)
        if page.sequence != self._sequence:
            if (
                self._sequence is not None
                and (page.sequence - self._sequence) % 2**32 >= 2**31
            ):
                return
            self._sequence = page.sequence
            self._parts.clear()
            self._header = header
        if self._header is None:
            return  # already consumed or discarded this sequence
        if (
            self._header != header
            or not page.complete
            or not page.revision
            or not 1 <= page.total <= 88
            or not 1 <= len(page.inputs) <= 16
            or page.offset + len(page.inputs) > page.total
        ):
            self.clear()
            return
        members = {self._node_id, *(member.node_id for member in node.members)}
        for index, item in enumerate(page.inputs, page.offset):
            room = item.node_name or f"Uma {item.node:016x}"
            name = {"usb": "USB", "http": "HTTP", "bluetooth": "Bluetooth"}.get(
                item.name, item.name
            )
            entry = _Input((item.node, item.source), f"{room} · {name or item.source}")
            if (
                item.node not in members
                or not 1 <= item.source <= 65535
                or len(item.node_name.encode()) > 31
                or len(item.name.encode()) > 16
                or self._parts.get(index, entry) != entry
            ):
                self.clear()
                return
            self._parts[index] = entry
        if len(self._parts) != page.total:
            return
        items = tuple(self._parts[i] for i in range(page.total))
        if len({item.key for item in items}) != page.total:
            self.clear()
            return
        order = _Order(watch, page.revision, page.custom, items)
        self._header = None
        self._received = now
        if self._timer:
            self._timer.cancel()
        self._timer = asyncio.get_running_loop().call_later(
            conductor.STALE_AFTER - (time.monotonic() - now), self.clear
        )
        if self._order != order:
            self._order = order
            self._publish(order.option())
        self._updated.set()

    async def prefer(self, value: str) -> None:
        """Move one input to the top without dropping idle inputs, or restore local priorities."""
        before = self._order
        if (
            not before
            or not (leader := self._current(before.watch))
            or time.monotonic() - self._received >= conductor.STALE_AFTER
            or (self._header and self._header[0] != before.revision)
        ):
            raise PlayerCommandFailed(_CHANGED)
        keys = [item.key for item in before.inputs]
        if value == before.value():
            ordered = []
        else:
            selected = next((key for key in keys if value == before.value(key)), None)
            if selected is None:
                raise PlayerCommandFailed(_CHANGED)
            ordered = [selected, *(key for key in keys if key != selected)]
        request = conductor.command_set_group_input_order(before.revision, ordered)
        transport = self._client._active().transport
        ack = await transport.command(
            self._node_id,
            leader.endpoint,
            request,
            timeout=3.0,
            expected_watch=before.watch,
            retry_busy_until=asyncio.get_running_loop().time() + 3.0,
        )
        if ack.status in (
            AckStatus.STALE_REVISION,
            AckStatus.INCOMPLETE,
            AckStatus.NOT_LEADER,
        ):
            if self._order == before:
                self.clear()
            raise PlayerCommandFailed(_CHANGED)
        if ack.status is not AckStatus.OK:
            raise CommandRejected(self._node_id, ack.status)
        if ack.sent_at is None or ack.watch != before.watch:
            raise PlayerCommandFailed(_CHANGED)
        # The Ack's revision belongs to State. Only a fresh GroupInputs confirms this order.
        try:
            async with asyncio.timeout(3.0):
                while True:
                    self._updated.clear()
                    current = self._order
                    if (
                        not current
                        or current.watch != before.watch
                        or not self._current(before.watch)
                    ):
                        raise PlayerCommandFailed(_CHANGED)
                    if self._received >= ack.sent_at and current.custom == bool(
                        ordered
                    ):
                        actual = [item.key for item in current.inputs]
                        if actual == ordered or (
                            not ordered and set(actual) == set(keys)
                        ):
                            return
                    await self._updated.wait()
        except TimeoutError:
            raise PlayerCommandFailed(
                "Uma did not confirm the group input order"
            ) from None
