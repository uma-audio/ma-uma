# SPDX-FileCopyrightText: 2026 x-tech UG (haftungsbeschränkt)
# SPDX-License-Identifier: Apache-2.0

"""Typed diagnostic feeds for the async Uma client.

The timestamped log filtering follows firmware tools/hil/hil/logfeed.py at
3d26eaeaecad7ae9a33a1241ec08d3eff3357b45.
"""

from collections.abc import AsyncIterator, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from enum import IntFlag
from typing import Protocol

from .errors import UmaError
from .models import Artwork, Endpoint, NodeId


class DiagnosticTopic(IntFlag):
    DEBUG = 0x10
    MONITOR = 0x20
    DEVICE = 0x40
    LOG = 0x80


class ArtworkUnavailable(UmaError):
    """The speaker could not return the requested artwork revision in time."""


@dataclass(frozen=True, slots=True)
class DiagnosticGrant:
    requested: DiagnosticTopic
    granted: DiagnosticTopic

    @property
    def denied(self) -> DiagnosticTopic:
        return self.requested & ~self.granted


@dataclass(frozen=True, slots=True)
class DiagnosticSample:
    endpoint: Endpoint
    epoch: int
    received_at: float
    received_wall_time: float


@dataclass(frozen=True, slots=True)
class DebugClock:
    state: str
    mode: str
    offset_ns: int
    skew_ppm: float
    rate_ppm: float
    raw_offset_ns: int | None
    rtt_ns: int
    min_rtt_ns: int
    phase_error_ns: int
    samples: int
    rejected: int
    reanchors: int
    sync_state: str
    sync_diff_ns: int
    one_way_samples: int
    one_way_rejected: int
    last_one_way_sample_ns: int | None


@dataclass(frozen=True, slots=True)
class DebugSample(DiagnosticSample):
    sequence: int
    clock: DebugClock
    missing_blocks: int
    counters: Mapping[str, int]
    control: Mapping[str, int]


@dataclass(frozen=True, slots=True)
class MonitorMemory:
    kind: str
    total: int
    free: int
    min_free: int
    largest_free: int


@dataclass(frozen=True, slots=True)
class MonitorTask:
    id: int
    name: str
    core: int | None
    priority: int
    state: str
    external_stack: bool
    cpu: float
    stack_free: int


@dataclass(frozen=True, slots=True)
class MonitorSample(DiagnosticSample):
    """CPU loads are fractions of a core and memory sizes are in bytes."""

    sequence: int
    uptime_ms: int
    interval_ms: int
    sample_us: int
    cores: tuple[float, ...]
    memory: tuple[MonitorMemory, ...]
    tasks: tuple[MonitorTask, ...]
    total_tasks: int


@dataclass(frozen=True, slots=True)
class DevicePart(DiagnosticSample):
    """One accepted wire part, including an empty body that clears fields."""

    sequence: int
    part: int
    parts: int
    schema: str
    body: bytes


@dataclass(frozen=True, slots=True)
class DeviceSample:
    """Newest valid part per index in one schema, in merge order."""

    sequence: int
    schema: str
    part_count: int
    parts: tuple[DevicePart, ...]

    @property
    def complete(self) -> bool:
        """Every part of the same sample arrived."""
        return len(self.parts) == self.part_count and all(
            part.sequence == self.sequence for part in self.parts
        )

    @property
    def bodies(self) -> dict[int, bytes]:
        """Return part bodies for a fresh protobuf merge."""
        return {part.part: part.body for part in self.parts}


@dataclass(frozen=True, slots=True)
class LogLine:
    unit: str
    tag: str
    level: str
    uptime_us: int | None
    text: str


@dataclass(frozen=True, slots=True)
class LogPacket(DiagnosticSample):
    first_line: int
    dropped: int
    missing_lines: int
    lines: tuple[LogLine, ...]


type DiagnosticUpdate = DiagnosticGrant | DebugSample | MonitorSample | DevicePart | LogPacket


@dataclass(frozen=True, slots=True)
class DiagnosticSnapshot:
    endpoint: Endpoint | None
    grant: DiagnosticGrant | None
    debug: DebugSample | None
    monitor: MonitorSample | None
    device: DeviceSample | None
    logs: tuple[LogPacket, ...]
    evicted_log_packets: int

    def log_lines(self, *, since: float = 0.0, unit: str | None = None,
                  tag: str | None = None) -> tuple[LogLine, ...]:
        """Return retained lines in sequence order, filtered by monotonic arrival time."""
        return tuple(
            line
            for packet in self.logs
            if packet.received_at >= since
            for line in packet.lines
            if (unit is None or line.unit == unit) and (tag is None or line.tag == tag)
        )


class DiagnosticSubscription(Protocol):
    @property
    def snapshot(self) -> DiagnosticSnapshot:
        """Return the latest observations for this subscription."""
        ...

    @property
    def evicted_updates(self) -> int:
        """Number of unread update events evicted from the bounded stream."""
        ...

    async def wait_for_grant(self, *, timeout: float = 5.0) -> DiagnosticGrant:
        """Wait for the peer's answer, including a partial or empty grant."""
        ...

    def updates(self) -> AsyncIterator[DiagnosticUpdate]:
        """Read timestamped samples and grant changes in arrival order."""
        ...


class Diagnostics(Protocol):
    def subscribe(
        self, node_id: NodeId, *topics: DiagnosticTopic
    ) -> AbstractAsyncContextManager[DiagnosticSubscription]:
        """Request additional topics while the async context is active."""
        ...

    async def fetch_artwork(
        self, node_id: NodeId, source_id: int, artwork: Artwork, *, timeout: float = 5.0
    ) -> bytes:
        """Read the speaker's inline artwork bytes."""
        ...
