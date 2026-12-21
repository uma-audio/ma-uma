"""Collect authenticated diagnostic updates on the client's event loop."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from math import isfinite
from types import MappingProxyType

from . import conductor
from ._nodes import NodeDirectory
from ._transport import AsyncTransport, GrantUpdate, LivenessUpdate, SampleUpdate, TransportUpdate
from .diagnostics import (
    ArtworkUnavailable,
    DebugClock,
    DebugSample,
    DevicePart,
    DeviceSample,
    DiagnosticGrant,
    DiagnosticSnapshot,
    DiagnosticSubscription,
    DiagnosticTopic,
    DiagnosticUpdate,
    LogLine,
    LogPacket,
    MonitorMemory,
    MonitorSample,
    MonitorTask,
)
from .errors import NodeUnavailable, UnknownNode
from .models import Artwork, Availability, Endpoint, NodeId

_HISTORY_LIMIT = 256
_TOPIC_MASK = sum(DiagnosticTopic)
_SEQUENCE_MASK = 0xFFFFFFFF


def _delta(sequence: int, previous: int) -> int:
    return (sequence - previous) & _SEQUENCE_MASK


@dataclass(slots=True)
class _Feed:
    route: tuple[Endpoint, int] | None = None
    requested_route: tuple[Endpoint, int] | None = None
    epoch: int | None = None
    requested: DiagnosticTopic = DiagnosticTopic(0)
    granted: DiagnosticTopic | None = None
    confirmed: DiagnosticTopic = DiagnosticTopic(0)
    leases: set[_Lease] = field(default_factory=set)
    debug: DebugSample | None = None
    monitor: MonitorSample | None = None
    device: DeviceSample | None = None
    logs: deque[LogPacket] = field(default_factory=lambda: deque(maxlen=_HISTORY_LIMIT))
    evicted_logs: int = 0

    def discard(self, topics: DiagnosticTopic) -> None:
        if topics & DiagnosticTopic.DEBUG:
            self.debug = None
        if topics & DiagnosticTopic.MONITOR:
            self.monitor = None
        if topics & DiagnosticTopic.DEVICE:
            self.device = None
        if topics & DiagnosticTopic.LOG:
            self.logs.clear()
            self.evicted_logs = 0

    def reset(self) -> None:
        self.granted = None
        self.confirmed = DiagnosticTopic(0)
        self.discard(DiagnosticTopic(_TOPIC_MASK))
        for lease in self.leases:
            lease._grant_changed()

    def grant_for(self, topics: DiagnosticTopic) -> DiagnosticGrant | None:
        if self.granted is not None and topics & self.confirmed == topics:
            return DiagnosticGrant(topics, topics & self.granted)
        return None

    def snapshot(self, topics: DiagnosticTopic) -> DiagnosticSnapshot:
        log = bool(topics & DiagnosticTopic.LOG)
        return DiagnosticSnapshot(
            self.route[0] if self.route else None,
            self.grant_for(topics),
            self.debug if topics & DiagnosticTopic.DEBUG else None,
            self.monitor if topics & DiagnosticTopic.MONITOR else None,
            self.device if topics & DiagnosticTopic.DEVICE else None,
            tuple(self.logs) if log else (),
            self.evicted_logs if log else 0,
        )


class _Lease:
    def __init__(self, feed: _Feed, topics: DiagnosticTopic, sync: Callable[[], bool]) -> None:
        self._feed = feed
        self.topics = topics
        self._sync = sync
        self._updates: deque[DiagnosticUpdate] = deque(maxlen=_HISTORY_LIMIT)
        self._changed = asyncio.Event()
        self._last_grant: DiagnosticGrant | None = None
        self._closed = False
        self.evicted_updates = 0

    @property
    def snapshot(self) -> DiagnosticSnapshot:
        if not self._closed:
            self._sync()
        return self._feed.snapshot(self.topics)

    def close(self) -> None:
        self._closed = True
        self._changed.set()

    def _wake(self) -> None:
        self._changed.set()
        self._changed = asyncio.Event()

    def _emit(self, update: DiagnosticUpdate) -> None:
        if len(self._updates) == self._updates.maxlen:
            self.evicted_updates += 1
        self._updates.append(update)
        self._wake()

    def _grant_changed(self) -> None:
        grant = self._feed.grant_for(self.topics)
        if grant != self._last_grant:
            self._last_grant = grant
            if grant is not None:
                self._emit(grant)
            else:
                self._wake()

    async def wait_for_grant(self, *, timeout: float = 5.0) -> DiagnosticGrant:
        if not isfinite(timeout) or timeout <= 0:
            raise ValueError("grant timeout must be finite and positive")
        async with asyncio.timeout(timeout):
            while not self._closed:
                self._sync()
                grant = self._feed.grant_for(self.topics)
                if grant is not None:
                    return grant
                await self._changed.wait()
        raise RuntimeError("diagnostic subscription is closed")

    async def updates(self) -> AsyncIterator[DiagnosticUpdate]:
        while not self._closed:
            if self._updates:
                yield self._updates.popleft()
            else:
                await self._changed.wait()


class DiagnosticsController:
    def __init__(
        self, transport: AsyncTransport, nodes: NodeDirectory,
        accepts: Callable[[TransportUpdate], bool],
    ) -> None:
        self._transport = transport
        self._nodes = nodes
        self._accepts = accepts
        self._feeds: dict[NodeId, _Feed] = {}
        self._detach = transport.subscribe(self._update)

    def close(self) -> None:
        self._detach()
        for feed in self._feeds.values():
            for lease in feed.leases:
                lease.close()
        self._feeds.clear()

    @asynccontextmanager
    async def subscribe(self, node_id: NodeId, *topics: DiagnosticTopic) -> AsyncIterator[DiagnosticSubscription]:
        mask = 0
        for topic in topics:
            mask |= int(topic)
        if not mask or mask & ~_TOPIC_MASK:
            raise ValueError("request at least one supported diagnostic topic")
        self._nodes.resolve(node_id)
        feed = self._feeds.setdefault(node_id, _Feed())
        lease = _Lease(feed, DiagnosticTopic(mask), lambda: self._sync_route(node_id, feed))
        feed.leases.add(lease)
        try:
            self._request(node_id, feed)
            lease._grant_changed()
            yield lease
        finally:
            lease.close()
            feed.leases.remove(lease)
            if self._feeds.get(node_id) is feed:
                self._request(node_id, feed)
                if not feed.leases:
                    del self._feeds[node_id]

    def _request(self, node_id: NodeId, feed: _Feed) -> None:
        previous = feed.requested
        feed.requested = DiagnosticTopic(0)
        for lease in feed.leases:
            feed.requested |= lease.topics
        removed = previous & ~feed.requested
        feed.confirmed &= ~removed
        feed.discard(removed)
        changed = self._sync_route(node_id, feed)
        if not changed and feed.requested_route is not None and feed.requested != previous:
            self._set_topics(feed.requested_route, feed.requested)

    def _set_topics(self, route: tuple[Endpoint, int], topics: DiagnosticTopic) -> None:
        endpoint, generation = route
        self._transport.set_topics(endpoint, generation=generation, topics=conductor.STATE_TOPICS | topics)

    def _sync_route(self, node_id: NodeId, feed: _Feed) -> bool:
        try:
            endpoint = self._nodes.resolve(node_id)
        except (NodeUnavailable, UnknownNode):
            route = None
        else:
            generation = self._transport.watch_generation(endpoint)
            route = (endpoint, generation) if generation is not None else None
        if feed.route != route:
            feed.route = route
            feed.epoch = None
            feed.reset()
        # An offline discovered peer may keep the same engine watch. Keep the
        # requested mask there for its retry, even while it has no verified route.
        if route is None or route == feed.requested_route:
            return False
        if feed.requested_route is not None:
            self._set_topics(feed.requested_route, DiagnosticTopic(0))
        feed.requested_route = route
        self._set_topics(route, feed.requested)
        return True

    def _update(self, update: TransportUpdate) -> None:
        node_id = update.node_id
        if node_id is None or (feed := self._feeds.get(node_id)) is None:
            return
        self._sync_route(node_id, feed)
        if feed.route != (update.endpoint, update.generation):
            return
        if isinstance(update, LivenessUpdate):
            if update.availability != Availability.ONLINE:
                feed.reset()
            return
        if isinstance(update, GrantUpdate) and update.status != "accepted":
            feed.reset()
            return
        if not self._accepts(update):
            return
        if feed.epoch != update.epoch:
            feed.epoch = update.epoch
            feed.reset()
        if isinstance(update, GrantUpdate):
            self._grant(feed, update)
        elif isinstance(update, SampleUpdate):
            topic = DiagnosticTopic[update.kind.upper()]
            if feed.requested & topic:
                sample = self._sample(node_id, feed, update)
                if sample is not None:
                    for lease in feed.leases:
                        if lease.topics & topic:
                            lease._emit(sample)

    @staticmethod
    def _grant(feed: _Feed, update: GrantUpdate) -> None:
        if update.requested_topics != (conductor.STATE_TOPICS | feed.requested):
            return
        feed.granted = DiagnosticTopic(update.topics or 0) & feed.requested
        feed.confirmed = feed.requested
        feed.discard(feed.requested & ~feed.granted)
        for lease in feed.leases:
            lease._grant_changed()

    @staticmethod
    def _sample(
        node_id: NodeId, feed: _Feed, update: SampleUpdate
    ) -> DebugSample | MonitorSample | DevicePart | LogPacket | None:
        metadata = (update.endpoint, update.epoch, update.received_at, update.received_wall_time)
        if update.kind == "debug":
            debug = conductor.decode_debug(node_id, update.payload)
            assert debug is not None
            feed.debug = DebugSample(
                *metadata, debug["sequence"], DebugClock(**debug["clock"]),
                debug["missing_blocks"], MappingProxyType(debug["counters"]),
                MappingProxyType(debug["control"]),
            )
            return feed.debug
        if update.kind == "monitor":
            monitor = conductor.decode_monitor(node_id, update.payload)
            assert monitor is not None
            feed.monitor = MonitorSample(
                *metadata, monitor["sequence"], monitor["uptime_ms"], monitor["interval_ms"],
                monitor["sample_us"], tuple(monitor["cores"]),
                tuple(MonitorMemory(kind, **values) for kind, values in monitor["memory"].items()),
                tuple(MonitorTask(**task) for task in monitor["tasks"]), monitor["total_tasks"],
            )
            return feed.monitor
        if update.kind == "device":
            part = conductor.decode_device(update.payload)
            assert part is not None
            sample = DevicePart(*metadata, **part)
            feed.device = _merge_part(feed.device, sample)
            return sample
        log = conductor.decode_log(update.payload)
        assert log is not None
        first_line = log["first_line"]
        missing = 0
        if feed.logs:
            previous = feed.logs[-1]
            missing = _delta(first_line, previous.first_line + len(previous.lines))
            if missing >= 2**31:
                return None
        packet = LogPacket(
            *metadata, first_line, log["dropped"], missing,
            tuple(LogLine(**line) for line in log["lines"]),
        )
        if len(feed.logs) == feed.logs.maxlen:
            feed.evicted_logs += 1
        feed.logs.append(packet)
        return packet

    async def fetch_artwork(
        self, node_id: NodeId, source_id: int, artwork: Artwork, *, timeout: float = conductor.ARTWORK_TIMEOUT,
    ) -> bytes:
        if artwork.url is not None:
            raise ValueError("artwork URL already identifies the image")
        if artwork.size is None or not 1 <= artwork.size <= conductor.ARTWORK_MAX_BYTES:
            raise ValueError("inline artwork size must be between 1 byte and 64 KiB")
        if not 0 <= source_id <= _SEQUENCE_MASK or not 0 <= artwork.revision <= _SEQUENCE_MASK:
            raise ValueError("artwork source and revision must fit in 32 bits")
        endpoint = self._nodes.resolve(node_id)
        body = await self._transport.artwork(
            node_id, endpoint, source_id, artwork.revision, artwork.size, timeout=timeout,
        )
        if body is None:
            raise ArtworkUnavailable(
                f"could not read artwork revision {artwork.revision} from {node_id:016x}"
            )
        return body


def _merge_part(device: DeviceSample | None, part: DevicePart) -> DeviceSample:
    # The transport already rejected stale or malformed parts. A late part of an
    # older sample fills its own index without changing the newest sample's shape.
    if device is None or device.schema != part.schema:
        return DeviceSample(part.sequence, part.schema, part.parts, (part,))
    parts = {previous.part: previous for previous in device.parts}
    parts[part.part] = part
    sequence = device.sequence
    count = device.part_count
    if _delta(part.sequence, sequence) < 2**31:
        sequence, count = part.sequence, part.parts
    return DeviceSample(sequence, part.schema, count, tuple(
        parts[index] for index in sorted(parts) if index < count
    ))
