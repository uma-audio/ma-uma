"""Event-loop ownership and identity-checked dispatch for the Conductor engine."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from ipaddress import IPv4Address
from math import isfinite
from typing import ClassVar, Literal

from . import conductor
from ._runtime import CommandAck
from .errors import AckStatus, CommandUncertain, NodeUnavailable
from .models import Availability, Endpoint, GroupTopology, NodeId


@dataclass(frozen=True, slots=True)
class _PeerUpdate:
    endpoint: Endpoint
    generation: int
    node_id: NodeId | None
    received_at: float
    epoch: int
    session: int


@dataclass(frozen=True, slots=True)
class GrantUpdate(_PeerUpdate):
    kind: ClassVar[Literal["grant"]] = "grant"
    status: str
    topics: int | None
    requested_topics: int | None


@dataclass(frozen=True, slots=True)
class LivenessUpdate(_PeerUpdate):
    kind: ClassVar[Literal["liveness"]] = "liveness"
    availability: Availability


@dataclass(frozen=True, slots=True)
class StateUpdate(_PeerUpdate):
    kind: ClassVar[Literal["state"]] = "state"
    sequence: int
    revision: int
    payload: bytes
    name: str | None
    topology: GroupTopology | None = None


@dataclass(frozen=True, slots=True)
class TopologyUpdate(_PeerUpdate):
    kind: ClassVar[Literal["topology"]] = "topology"
    topology: GroupTopology


type SampleKind = Literal["debug", "monitor", "device", "log"]


@dataclass(frozen=True, slots=True)
class SampleUpdate(_PeerUpdate):
    kind: SampleKind
    payload: bytes
    received_wall_time: float


type TransportUpdate = GrantUpdate | LivenessUpdate | StateUpdate | TopologyUpdate | SampleUpdate

_SAMPLE_KINDS: dict[int, SampleKind] = {
    conductor.DEBUG: "debug",
    conductor.MONITOR: "monitor",
    conductor.DEVICE: "device",
    conductor.LOG: "log",
}


@dataclass(frozen=True, slots=True)
class _Watch:
    endpoint: Endpoint
    generation: int
    expected_node_id: NodeId | None


@dataclass(slots=True)
class _Lane:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    callers: int = 0


class AsyncTransport:
    """Own one Conductor socket and bridge authenticated updates to the caller's loop."""

    def __init__(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._client: conductor.ControlClient
        self._watches: dict[tuple[str, int], _Watch] = {}
        self._generation = 0
        self._artwork_lane = asyncio.Lock()
        self._callbacks: dict[Callable[[TransportUpdate], None], None] = {}
        self._lanes: dict[NodeId, _Lane] = {}
        self._workers: dict[asyncio.Task[CommandAck], conductor._Dispatch] = {}
        self._closing: asyncio.Task[None] | None = None

    @classmethod
    @asynccontextmanager
    async def open(cls, installation_id: NodeId) -> AsyncIterator[AsyncTransport]:
        transport = cls()
        startup = asyncio.create_task(asyncio.to_thread(
            conductor.ControlClient, client_id=installation_id, _on_update=transport._on_wire_update
        ))
        try:
            transport._client = await asyncio.shield(startup)
        except asyncio.CancelledError:
            client = await startup
            await asyncio.to_thread(client.close)
            raise
        try:
            yield transport
        finally:
            await transport.close()

    async def close(self) -> None:
        if self._closing is None:
            self._closing = asyncio.create_task(self._close())
        try:
            await asyncio.shield(self._closing)
        except asyncio.CancelledError:
            await asyncio.shield(self._closing)
            raise

    async def _close(self) -> None:
        self._callbacks.clear()
        self._watches.clear()
        active = tuple(self._workers)
        for worker in active:
            if self._workers[worker].cancel_if_queued():
                worker.cancel()
        # Stop admitted calls before submitting the blocking thread joins. A saturated
        # executor may be waiting for those same command calls to free a worker.
        self._client._request_close()
        await asyncio.to_thread(self._client.close)
        await asyncio.gather(*active, return_exceptions=True)

    def watch(self, endpoint: Endpoint, *, expected_node_id: NodeId | None = None,
              topics: int = conductor.STATE_TOPICS) -> int:
        """Watch a resolved IPv4 endpoint and return the generation of this watch."""
        if self._closing is not None:
            raise RuntimeError("transport is closed")
        if expected_node_id is not None and not 1 <= expected_node_id < 2**64:
            raise ValueError("expected node ID must be a nonzero 64-bit integer")
        key = (str(IPv4Address(endpoint.host)), endpoint.control_port)
        watch = self._watches.get(key)
        if watch is None or watch.endpoint != endpoint or watch.expected_node_id != expected_node_id:
            self._generation += 1
            watch = _Watch(endpoint, self._generation, expected_node_id)
        self._client._watch_endpoint(key, topics, expected_node_id, watch.generation)
        self._watches[key] = watch
        return watch.generation

    def unwatch(self, endpoint: Endpoint, *, generation: int) -> None:
        key = (endpoint.host, endpoint.control_port)
        watch = self._watches.get(key)
        if watch is not None and watch.generation == generation:
            del self._watches[key]
            self._client._unwatch_endpoint(key, generation)

    def set_topics(self, endpoint: Endpoint, *, generation: int, topics: int) -> bool:
        """Change the requested mask on a current watch and retain its identity."""
        key = (endpoint.host, endpoint.control_port)
        watch = self._watches.get(key)
        if self._closing is not None or watch is None or watch.generation != generation:
            return False
        self._client._watch_endpoint(key, topics, watch.expected_node_id, generation)
        return True

    def subscribe(self, callback: Callable[[TransportUpdate], None]) -> Callable[[], None]:
        if self._closing is not None:
            raise RuntimeError("transport is closed")
        self._callbacks.setdefault(callback, None)

        def unsubscribe() -> None:
            self._callbacks.pop(callback, None)

        return unsubscribe

    def _on_wire_update(self, subscription: conductor.Subscription, packet_type: int, payload: bytes,
                        now: float) -> None:
        # Runs under the engine lock. Copy the observation before the next packet arrives.
        host, port = subscription.endpoint
        endpoint = Endpoint(host, port)
        peer = (endpoint, subscription.generation, subscription.node_id, now,
                subscription.epoch, subscription.session)
        update: TransportUpdate
        if packet_type == conductor._LIVENESS:
            update = LivenessUpdate(*peer, Availability(subscription.availability))
        elif packet_type == conductor.SUBSCRIBE_REPLY:
            update = GrantUpdate(
                *peer, subscription.last_reply, subscription.granted, subscription._sent_topics,
            )
        elif packet_type == conductor.STATE:
            state = subscription.state
            assert state is not None
            update = StateUpdate(*peer, state["sequence"], state["revision"], payload, state.get("name"),
                                 subscription.topology)
        elif packet_type == conductor.GROUP_TOPOLOGY:
            assert subscription.topology is not None
            update = TopologyUpdate(*peer, subscription.topology)
        else:
            update = SampleUpdate(*peer, _SAMPLE_KINDS[packet_type], payload, time.time())
        self._loop.call_soon_threadsafe(self._deliver, update)

    def _deliver(self, update: TransportUpdate) -> None:
        key = (update.endpoint.host, update.endpoint.control_port)
        watch = self._watches.get(key)
        if self._closing is not None or watch is None or watch.generation != update.generation:
            return
        # Restore the audio port carried by the resolved discovery route.
        if update.endpoint != watch.endpoint:
            update = replace(update, endpoint=watch.endpoint)
        for callback in tuple(self._callbacks):
            try:
                callback(update)
            except Exception as error:
                self._loop.call_exception_handler({
                    "message": "Uma transport subscriber failed", "exception": error,
                })

    async def command(self, node_id: NodeId, endpoint: Endpoint, request: tuple[int, bytes], *,
                      timeout: float, expected_watch: tuple[int, int] | None = None,
                      retry_busy_until: float | None = None) -> CommandAck:
        if not isfinite(timeout) or timeout <= 0:
            raise ValueError("command timeout must be finite and positive")
        watch = self._resolve_watch(node_id, endpoint)
        if expected_watch is not None and expected_watch[0] != watch.generation:
            raise NodeUnavailable(node_id)
        dispatch = conductor._Dispatch(expected_watch)
        if retry_busy_until is not None:
            # Convert the caller's loop deadline to the worker's clock before queueing.
            # Both lane contention and executor delay consume the retry budget.
            dispatch.deadline = time.monotonic() + (retry_busy_until - self._loop.time())
        lane = self._lanes.setdefault(node_id, _Lane())
        lane.callers += 1
        try:
            await lane.lock.acquire()
        except BaseException:
            self._release_lane(node_id, lane)
            raise
        worker = asyncio.create_task(self._command(node_id, watch, request, timeout, dispatch))
        self._workers[worker] = dispatch
        worker.add_done_callback(lambda done: self._finished(node_id, lane, done))
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            caller = asyncio.current_task()
            if self._closing is not None and worker.cancelled() and caller and not caller.cancelling():
                # Closing a worker which has not reached its first send leaves no effects.
                raise NodeUnavailable(node_id) from None
            if dispatch.cancel_if_queued():
                worker.cancel()
            raise

    def _resolve_watch(self, node_id: NodeId, endpoint: Endpoint) -> _Watch:
        watch = self._watches.get((endpoint.host, endpoint.control_port))
        if (self._closing is not None or watch is None or watch.endpoint != endpoint
                or watch.expected_node_id not in (None, node_id)):
            raise NodeUnavailable(node_id)
        return watch

    def _finished(self, node_id: NodeId, lane: _Lane, worker: asyncio.Task[CommandAck]) -> None:
        del self._workers[worker]
        lane.lock.release()
        self._release_lane(node_id, lane)
        if not worker.cancelled():
            worker.exception()  # retrieve detached in-flight results after caller cancellation

    def _release_lane(self, node_id: NodeId, lane: _Lane) -> None:
        lane.callers -= 1
        if lane.callers == 0:
            del self._lanes[node_id]

    async def _command(self, node_id: NodeId, watch: _Watch, request: tuple[int, bytes], timeout: float,
                       dispatch: conductor._Dispatch) -> CommandAck:
        endpoint = watch.endpoint
        if self._resolve_watch(node_id, endpoint) is not watch:
            raise NodeUnavailable(node_id)
        reply = await asyncio.to_thread(
            self._client.command, endpoint.host, endpoint.control_port, *request,
            timeout=timeout, expected_node_id=node_id, _generation=watch.generation, _dispatch=dispatch,
            retry_busy=dispatch.deadline is not None,
        )
        status = reply["status"]
        if reply.get("uncertain"):
            raise CommandUncertain(node_id, status=AckStatus(status))
        if status in ("timeout", "closed", "unavailable", "cancelled"):
            if reply.get("dispatched"):
                raise CommandUncertain(node_id)
            raise NodeUnavailable(node_id)
        return CommandAck(
            request_id=reply["request_id"], status=AckStatus(status),
            revision=None if status in ("stale", "not_subscribed", "busy") else reply["revision"],
            application=reply.get("application", b""),
            watch=dispatch.watch,
            sent_at=dispatch.first_sent_at,
        )

    async def artwork(self, node_id: NodeId, endpoint: Endpoint, source: int, revision: int, size: int,
                      *, timeout: float = conductor.ARTWORK_TIMEOUT) -> bytes | None:
        if not isfinite(timeout) or timeout <= 0:
            raise ValueError("artwork timeout must be finite and positive")
        watch = self._resolve_watch(node_id, endpoint)
        timeout = min(timeout, conductor.ARTWORK_TIMEOUT)
        deadline = time.monotonic() + timeout
        cancelled = threading.Event()
        try:
            async with asyncio.timeout(timeout):
                async with self._artwork_lane:
                    if self._resolve_watch(node_id, endpoint) is not watch:
                        raise NodeUnavailable(node_id)
                    return await asyncio.to_thread(
                        self._client.artwork, endpoint.host, endpoint.control_port, source, revision,
                        size, timeout=timeout, expected_node_id=node_id, _generation=watch.generation,
                        _deadline=deadline, _cancelled=cancelled,
                    )
        except TimeoutError:
            return None
        finally:
            cancelled.set()
