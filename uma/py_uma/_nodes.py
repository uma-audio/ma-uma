"""Event-loop-local lookup for verified routes and immutable node state."""

import asyncio
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, replace

from .errors import NodeUnavailable, UnknownNode
from .models import Availability, Endpoint, NodeId, NodeSnapshot


@dataclass(frozen=True, slots=True)
class NodeObservation:
    snapshot: NodeSnapshot
    generation: int
    revision: int | None
    watch: tuple[int, int] | None = None
    received_at: float | None = None


class NodeDirectory:
    """Resolve identity independently from the discovery/display name and address."""

    def __init__(self) -> None:
        self._routes: dict[NodeId, Endpoint] = {}
        self._observations: dict[NodeId, NodeObservation] = {}
        self._generation = 0
        self._watchers: set[asyncio.Queue[None]] = set()
        self._closed = False

    def snapshots(self) -> tuple[NodeSnapshot, ...]:
        return tuple(self._observations[node_id].snapshot for node_id in sorted(self._observations))

    def lookup(self, node_id: NodeId) -> NodeSnapshot | None:
        observation = self.observe(node_id)
        return observation.snapshot if observation is not None else None

    def observe(self, node_id: NodeId) -> NodeObservation | None:
        return self._observations.get(node_id)

    def bind(self, node_id: NodeId, endpoint: Endpoint) -> None:
        """Publish a route established by the transport's identity check."""
        if self._closed:
            return
        for old_id, old_endpoint in self._routes.items():
            if old_id != node_id and (old_endpoint.host, old_endpoint.control_port) == (
                endpoint.host,
                endpoint.control_port,
            ):
                self.unbind(old_id, old_endpoint)
                old = self.lookup(old_id)
                if old is not None:
                    self.publish(replace(old, availability=Availability.OFFLINE))
                break
        self._routes[node_id] = endpoint

    def unbind(self, node_id: NodeId, endpoint: Endpoint) -> None:
        """Withdraw only the route the caller observed."""
        if self._routes.get(node_id) == endpoint:
            del self._routes[node_id]

    def resolve(self, node_id: NodeId) -> Endpoint:
        try:
            return self._routes[node_id]
        except KeyError:
            if node_id in self._observations:
                raise NodeUnavailable(node_id) from None
            raise UnknownNode(node_id) from None

    def publish(
        self,
        snapshot: NodeSnapshot,
        *,
        revision: int | None = None,
        watch: tuple[int, int] | None = None,
        received_at: float | None = None,
    ) -> None:
        # Only validated wire State updates count as fresh, even if the revision
        # and visible snapshot are unchanged. Discovery and reachability edits
        # leave the last observation's generation and wire revision in place.
        if self._closed:
            return
        previous = self.observe(snapshot.node_id)
        if revision is not None:
            self._generation += 1
            observation = NodeObservation(snapshot, self._generation, revision, watch, received_at)
        elif previous is None:
            observation = NodeObservation(snapshot, 0, None)
        else:
            observation = replace(previous, snapshot=snapshot)
        if observation != previous:
            self._observations[snapshot.node_id] = observation
            self._notify()

    async def wait_for(
        self,
        node_id: NodeId,
        *,
        after: int,
        predicate: Callable[[NodeObservation], bool],
        timeout: float,
    ) -> NodeObservation:
        """Wait for a newer validated State matching a caller's condition."""
        watcher: asyncio.Queue[None] = asyncio.Queue(maxsize=1)
        self._watchers.add(watcher)
        try:
            async with asyncio.timeout(timeout):
                while not self._closed:
                    current = self.observe(node_id)
                    if current is not None and current.generation > after and predicate(current):
                        return current
                    await watcher.get()
                raise NodeUnavailable(node_id)
        finally:
            self._watchers.remove(watcher)

    def forget(self, node_id: NodeId) -> None:
        """Remove a known node and its route."""
        self._routes.pop(node_id, None)
        if self._observations.pop(node_id, None) is not None:
            self._notify()

    def _notify(self) -> None:
        for watcher in self._watchers:
            if watcher.empty():
                watcher.put_nowait(None)

    async def changes(self) -> AsyncGenerator[tuple[NodeSnapshot, ...]]:
        """Yield current state and coalesce later changes per consumer."""
        watcher: asyncio.Queue[None] = asyncio.Queue(maxsize=1)
        self._watchers.add(watcher)
        try:
            if self._closed:
                return
            previous = self.snapshots()
            yield previous
            while not self._closed:
                await watcher.get()
                if self._closed:
                    return
                current = self.snapshots()
                if current != previous:
                    previous = current
                    yield current
        finally:
            self._watchers.remove(watcher)

    def close(self) -> None:
        self._closed = True
        self._routes.clear()
        self._notify()
