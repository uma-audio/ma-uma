"""DNS-SD and manual candidate registry for verified Conductor peers."""

import asyncio
import logging
import re
import socket
from collections.abc import AsyncIterator, Callable, Collection, Coroutine
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, replace
from ipaddress import IPv4Address
from typing import Any, Protocol

from zeroconf import IPVersion, NotRunningException, ServiceInfo, ServiceStateChange, Zeroconf
from zeroconf.asyncio import AsyncServiceBrowser, AsyncZeroconf

from . import conductor
from ._nodes import NodeDirectory
from ._runtime import ClientConfig
from .errors import NodeUnavailable
from .models import Availability, Endpoint, NodeId, NodeSnapshot

_SERVICE_TYPE = "_conductor._udp.local."
_CORE_TOPICS = conductor.PLAYER_TOPICS
_MAX_NODE_ID = (1 << 64) - 1
_LOGGER = logging.getLogger(__name__)


class DiscoveryUpdate(Protocol):
    @property
    def kind(self) -> str: ...

    @property
    def endpoint(self) -> Endpoint: ...

    @property
    def generation(self) -> int: ...

    @property
    def node_id(self) -> NodeId | None: ...

    @property
    def epoch(self) -> int: ...


class DiscoveryTransport(Protocol):
    def watch(self, endpoint: Endpoint, *, expected_node_id: NodeId | None, topics: int) -> int: ...

    def unwatch(self, endpoint: Endpoint, *, generation: int) -> None: ...

    def subscribe(self, callback: Callable[[DiscoveryUpdate], None]) -> Callable[[], None]: ...


@dataclass(frozen=True, slots=True)
class _Candidate:
    endpoint: Endpoint
    node_id: NodeId | None
    name: str | None = None


@dataclass(frozen=True, slots=True)
class _Service:
    candidates: tuple[_Candidate, ...] = ()
    rejected: bool = False


@dataclass(slots=True)
class _Watch:
    endpoint: Endpoint
    expected_node_id: NodeId | None
    generation: int
    candidate: _Candidate | None
    name: str | None
    announced_name: str | None
    node_id: NodeId | None = None
    availability: Availability = Availability.UNKNOWN
    epoch: int | None = None
    accepted: bool = False
    ready: bool = False
    state_topics: int = 0


type _Address = tuple[str, int]


def _address(endpoint: Endpoint) -> _Address:
    return endpoint.host, endpoint.control_port


def _service(info: ServiceInfo) -> _Service:
    properties: dict[bytes, bytes | None] = {}
    for key, value in info.properties.items():
        key = key.lower()
        if key in (b"v", b"cv") and key in properties and properties[key] != value:
            properties[key] = None
        else:
            properties.setdefault(key, value)

    identity = properties.get(b"id")
    control = properties.get(b"ctl")
    if (
        identity is None
        or re.fullmatch(rb"[0-9a-fA-F]{16}", identity) is None
        or control is None
        or re.fullmatch(rb"[0-9]{1,5}", control) is None
    ):
        return _Service(rejected=True)

    node_id = int(identity, 16)
    control_port = int(control)
    if not node_id or not 1 <= control_port <= 65535:
        return _Service(rejected=True)

    audio_port = info.port
    if audio_port is not None and not 1 <= audio_port <= 65535:
        audio_port = None

    name = info.name[: -len(_SERVICE_TYPE) - 1]
    candidates = tuple(
        _Candidate(Endpoint(host, control_port, audio_port), node_id, name)
        for host in dict.fromkeys(info.parsed_addresses(IPVersion.V4Only))
    )
    rejected = (
        properties.get(b"v") != str(conductor.AUDIO_VERSION).encode()
        or properties.get(b"cv") != str(conductor.VERSION).encode()
    )
    return _Service(candidates, rejected)


async def _manual_candidates(endpoint: Endpoint, node_id: NodeId | None) -> tuple[_Candidate, ...]:
    try:
        host = str(IPv4Address(endpoint.host))
    except ValueError:
        addresses = await asyncio.get_running_loop().getaddrinfo(
            endpoint.host, endpoint.control_port, family=socket.AF_INET, type=socket.SOCK_DGRAM
        )
        hosts = dict.fromkeys(str(address[4][0]) for address in addresses)
    else:
        hosts = {host: None}
    return tuple(_Candidate(replace(endpoint, host=host), node_id) for host in hosts)


def _select_candidate(candidates: list[_Candidate], current: _Watch | None) -> _Candidate:
    # Prefer the verified identity when conflicting records claim the same socket.
    known_id = None if current is None else current.node_id or current.expected_node_id
    identified = [candidate for candidate in candidates if candidate.node_id is not None]
    matches = [candidate for candidate in identified if candidate.node_id == known_id]
    selected = (matches or identified or candidates)[-1]
    compatible = [
        candidate for candidate in candidates if candidate.node_id in (None, selected.node_id)
    ]
    # Explicit manual audio ports take precedence over the matching service's SRV.
    manual_audio = [c for c in compatible if c.name is None and c.endpoint.audio_port is not None]
    announced = [c for c in compatible if c.name is not None]
    endpoint = (manual_audio or announced or [selected])[-1].endpoint
    return replace(announced[-1] if announced else selected, endpoint=endpoint)


class DiscoveryRegistry:
    """Use DNS-SD and explicit endpoints as leads for the UDP identity check."""

    def __init__(self, transport: DiscoveryTransport, nodes: NodeDirectory) -> None:
        self._loop = asyncio.get_running_loop()
        self._transport = transport
        self._nodes = nodes
        self._zeroconf: Zeroconf | None = None
        self._browser: AsyncServiceBrowser | None = None
        self._closed = False
        self._tasks: set[asyncio.Task[Any]] = set()
        self._lookups: dict[str, asyncio.Task[None]] = {}
        self._services: dict[str, _Service] = {}
        self._manual: dict[object, tuple[_Candidate, ...]] = {}
        self._watches: dict[_Address, _Watch] = {}
        self._routes: dict[NodeId, _Watch] = {}
        self._changed = asyncio.Event()
        self._unsubscribe = transport.subscribe(self._update)

    def _start_task[T](self, operation: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        task = self._loop.create_task(operation)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _on_zeroconf_loop[T](self, operation: Callable[[], Coroutine[Any, Any, T]]) -> T:
        assert self._zeroconf is not None
        loop = self._zeroconf.loop
        if loop is self._loop:
            return await operation()
        if loop is None or not loop.is_running():
            raise NotRunningException
        # A synchronous host may have started Zeroconf in a background thread.
        coroutine = operation()
        try:
            future = asyncio.run_coroutine_threadsafe(coroutine, loop)
        except RuntimeError:
            coroutine.close()
            raise
        return await asyncio.wrap_future(future)

    async def start(self, zeroconf: Zeroconf | None, endpoints: tuple[Endpoint, ...]) -> None:
        if zeroconf is not None:
            self._zeroconf = zeroconf

            async def start_browser() -> None:
                await zeroconf.async_wait_for_start()
                if not self._closed:
                    self._browser = AsyncServiceBrowser(
                        zeroconf, _SERVICE_TYPE, handlers=[self._service_changed]
                    )

            await self._on_zeroconf_loop(start_browser)
        for endpoint in endpoints:
            self._start_task(self._configure(endpoint))

    async def _configure(self, endpoint: Endpoint) -> None:
        try:
            candidates = await _manual_candidates(endpoint, None)
        except OSError as exc:
            _LOGGER.warning("Could not resolve manual Uma endpoint %s: %s", endpoint.host, exc)
            return
        if not self._closed:
            self._manual[(endpoint, None)] = candidates
            self._reconcile()

    def _service_changed(
        self, zeroconf: Zeroconf, service_type: str, name: str, state_change: ServiceStateChange
    ) -> None:
        if not self._closed:
            self._loop.call_soon_threadsafe(self._service_event, service_type, name, state_change)

    def _service_event(self, service_type: str, name: str, change: ServiceStateChange) -> None:
        if self._closed:
            return
        key = name.lower()
        lookup = self._lookups.pop(key, None)
        if lookup is not None:
            lookup.cancel()
        if change is ServiceStateChange.Removed:
            self._services.pop(key, None)
        else:
            # Invalidate any pending binding from the old DNS generation now.
            self._services.setdefault(key, _Service())
            self._lookups[key] = self._start_task(self._resolve_service(service_type, name, key))
        self._reconcile()

    async def _resolve_service(self, service_type: str, name: str, key: str) -> None:
        # Cached records can resolve synchronously with eager tasks. Let
        # _service_event register this lookup before handling its result.
        await asyncio.sleep(0)
        assert self._zeroconf is not None

        async def resolve() -> _Service:
            assert self._zeroconf is not None
            info = await self._zeroconf.async_get_service_info(service_type, name)
            return _Service() if info is None else _service(info)

        try:
            service = await self._on_zeroconf_loop(resolve)
            if not self._closed and self._lookups.get(key) is asyncio.current_task():
                self._lookups.pop(key)
                previous = self._services[key]
                self._services[key] = service
                rejected: set[_Address] = set()
                if service.rejected:
                    rejected.update(_address(c.endpoint) for c in previous.candidates)
                    # A goodbye kept its verified route alive. A later incompatible
                    # record for that same service withdraws that remaining claim.
                    rejected.update(
                        address
                        for address, watch in self._watches.items()
                        if watch.candidate is None
                        and watch.announced_name is not None
                        and f"{watch.announced_name}.{_SERVICE_TYPE}".lower() == key
                    )
                self._reconcile(rejected)
        except (NotRunningException, OSError) as exc:
            _LOGGER.debug("Could not resolve Uma service %s: %s", name, exc)
        finally:
            if self._lookups.get(key) is asyncio.current_task():
                self._lookups.pop(key)
                if not self._closed:
                    self._services[key] = _Service()
                    self._reconcile()

    def _retire(self, address: _Address, watch: _Watch) -> None:
        self._watches.pop(address)
        self._transport.unwatch(watch.endpoint, generation=watch.generation)

    def _is_verified(self, candidate: _Candidate) -> bool:
        watch = self._watches.get(_address(candidate.endpoint))
        return watch is not None and watch.node_id == candidate.node_id

    def _reconcile(self, rejected: Collection[_Address] = ()) -> None:
        desired: dict[_Address, list[_Candidate]] = {}
        blocked: dict[_Address, set[NodeId]] = {}
        for key, service in self._services.items():
            for candidate in service.candidates:
                address = _address(candidate.endpoint)
                if service.rejected:
                    assert candidate.node_id is not None
                    blocked.setdefault(address, set()).add(candidate.node_id)
                elif key not in self._lookups or self._is_verified(candidate):
                    desired.setdefault(address, []).append(candidate)
        for records in self._manual.values():
            for candidate in records:
                desired.setdefault(_address(candidate.endpoint), []).append(candidate)
        # A manual entry or alias cannot override a version mismatch for the same peer.
        for address, node_ids in blocked.items():
            remaining = [
                candidate
                for candidate in desired.get(address, ())
                if candidate.node_id is not None and candidate.node_id not in node_ids
            ]
            if remaining:
                desired[address] = remaining
            else:
                desired.pop(address, None)
        for address, existing in tuple(self._watches.items()):
            if address not in desired:
                if (
                    address not in rejected
                    and existing.node_id not in blocked.get(address, set())
                    and existing.announced_name is not None
                    and existing.node_id is not None
                ):
                    # UDP reachability survives the loss of a DNS record.
                    existing.candidate = None
                else:
                    self._retire(address, existing)
        for address, candidates in desired.items():
            watch = self._watches.get(address)
            selected = _select_candidate(candidates, watch)
            if watch is not None and (
                watch.endpoint != selected.endpoint
                or (
                    watch.expected_node_id != selected.node_id
                    and (watch.node_id is None or selected.node_id not in (None, watch.node_id))
                )
            ):
                self._retire(address, watch)
                watch = None
            if watch is None:
                generation = self._transport.watch(
                    selected.endpoint, expected_node_id=selected.node_id, topics=_CORE_TOPICS
                )
                self._watches[address] = _Watch(
                    selected.endpoint,
                    selected.node_id,
                    generation,
                    selected,
                    selected.name,
                    selected.name,
                )
            else:
                if selected.name is not None:
                    if watch.announced_name != selected.name:
                        watch.name = selected.name
                    watch.announced_name = selected.name
                watch.candidate = selected
        self._refresh_routes()

    def _refresh_routes(self) -> None:
        verified: dict[NodeId, list[_Watch]] = {}
        for watch in self._watches.values():
            if watch.node_id is not None and watch.availability is not Availability.OFFLINE:
                verified.setdefault(watch.node_id, []).append(watch)

        routes = {}
        for node_id, watches in verified.items():
            old = self._routes.get(node_id)
            routes[node_id] = max(
                watches,
                key=lambda watch: (
                    watch.ready and watch.availability is Availability.ONLINE,
                    watch.candidate is not None,
                    watch is old,
                ),
            )

        for node_id, old in self._routes.items():
            if routes.get(node_id) is not old:
                self._nodes.unbind(node_id, old.endpoint)
                if node_id not in routes and old.availability is Availability.ONLINE:
                    snapshot = self._nodes.lookup(node_id)
                    if snapshot is not None:
                        self._nodes.publish(replace(snapshot, availability=Availability.STALE))
        for node_id, watch in routes.items():
            snapshot = self._nodes.lookup(node_id) or NodeSnapshot(node_id)
            if not watch.ready:
                self._nodes.unbind(node_id, watch.endpoint)
                if snapshot.availability is Availability.ONLINE:
                    self._nodes.publish(replace(snapshot, availability=Availability.STALE))
                continue
            self._nodes.bind(node_id, watch.endpoint)
            if not watch.state_topics or watch is not self._routes.get(node_id):
                snapshot = NodeSnapshot(node_id)
            self._nodes.publish(
                replace(
                    snapshot,
                    endpoint=watch.endpoint,
                    availability=watch.availability,
                    name=watch.name if watch.name is not None else snapshot.name,
                )
            )
        for address, watch in tuple(self._watches.items()):
            if watch.candidate is None and (
                watch.node_id is None or routes.get(watch.node_id) is not watch
            ):
                self._retire(address, watch)
        self._routes = routes
        self._changed.set()
        self._changed = asyncio.Event()

    def accepts(self, update: DiscoveryUpdate) -> bool:
        """Check that an update belongs to the node's currently selected watch."""
        watch = self._routes.get(update.node_id) if update.node_id is not None else None
        return (
            watch is not None
            and watch.accepted
            and watch.endpoint == update.endpoint
            and watch.generation == update.generation
            and watch.epoch == update.epoch
        )

    def current_watch(self, node_id: NodeId) -> tuple[int, int] | None:
        """Return the generation and epoch ready for commands."""
        watch = self._routes.get(node_id)
        if watch is None or not watch.ready or watch.epoch is None:
            return None
        return watch.generation, watch.epoch

    def diagnostic_route(self, node_id: NodeId) -> tuple[Endpoint, int] | None:
        """Keep diagnostic topic requests on the watch while waiting for State."""
        watch = self._routes.get(node_id)
        return (watch.endpoint, watch.generation) if watch is not None else None

    def _update(self, update: DiscoveryUpdate) -> None:
        if self._closed or update.node_id is None:
            return
        address = _address(update.endpoint)
        watch = self._watches.get(address)
        if (
            watch is None
            or watch.generation != update.generation
            or watch.endpoint != update.endpoint
            or watch.expected_node_id not in (None, update.node_id)
            or watch.node_id not in (None, update.node_id)
            or (watch.epoch is not None and update.epoch < watch.epoch)
        ):
            return

        if update.kind == "grant" and getattr(update, "status", None) == "accepted":
            first_grant = watch.node_id is None
            topics = getattr(update, "topics", None)
            state_topics = conductor.STATE_TOPICS if topics is None else topics & conductor.STATE_TOPICS
            if not watch.accepted or watch.epoch != update.epoch or watch.state_topics != state_topics:
                watch.ready = not state_topics
            watch.state_topics = state_topics
            watch.epoch = update.epoch
            watch.node_id = update.node_id
            watch.accepted = True
            watch.availability = Availability.ONLINE
            if first_grant:
                # A newly verified sender displaces last-known peers at this socket.
                for previous in self._nodes.snapshots():
                    if (
                        previous.node_id != watch.node_id
                        and previous.node_id not in self._routes
                        and previous.endpoint is not None
                        and _address(previous.endpoint) == address
                    ):
                        self._nodes.publish(replace(previous, availability=Availability.OFFLINE))
        elif update.kind == "grant" and watch.epoch is not None and update.epoch > watch.epoch:
            watch.epoch = update.epoch
            watch.accepted = False
            watch.ready = False
            if watch.node_id is not None:
                watch.availability = Availability.STALE
        elif watch.node_id is not None and update.kind == "liveness":
            availability = getattr(update, "availability")
            if availability is Availability.ONLINE and not watch.accepted:
                return
            watch.availability = availability
            if availability is Availability.STALE or availability is Availability.OFFLINE:
                watch.ready = False
                watch.accepted = False
                watch.epoch = update.epoch
            if availability is Availability.OFFLINE:
                if self._routes.get(watch.node_id) is watch:
                    snapshot = self._nodes.lookup(watch.node_id)
                    if snapshot is not None:
                        self._nodes.publish(replace(snapshot, availability=Availability.OFFLINE))
                watch.node_id = None
                self._reconcile()
                return
        elif watch.accepted and watch.epoch == update.epoch and update.kind == "state":
            name = getattr(update, "name", None)
            if name is not None:
                watch.name = name
            watch.ready = True
        else:
            return
        self._refresh_routes()

    async def connect(
        self, endpoint: Endpoint, *, expected_node_id: NodeId | None, timeout: float
    ) -> NodeSnapshot:
        if self._closed:
            raise RuntimeError("Uma discovery is closed")
        if expected_node_id is not None and not 1 <= expected_node_id <= _MAX_NODE_ID:
            raise ValueError("expected node ID must be a nonzero unsigned 64-bit integer")
        attempt = object()
        try:
            async with asyncio.timeout(timeout):
                try:
                    candidates = await self._start_task(
                        _manual_candidates(endpoint, expected_node_id)
                    )
                except asyncio.CancelledError:
                    if self._closed:
                        raise RuntimeError("Uma discovery is closed") from None
                    raise
                if self._closed:
                    raise RuntimeError("Uma discovery is closed")
                if expected_node_id is not None:
                    candidates = tuple(c for c in candidates if not self._conflicts(c))
                    if not candidates:
                        raise NodeUnavailable(expected_node_id)
                self._manual[attempt] = candidates
                self._reconcile()
                while not self._closed:
                    for candidate in candidates:
                        watch = self._watches.get(_address(candidate.endpoint))
                        if (
                            watch is not None
                            and watch.ready
                            and watch.availability is Availability.ONLINE
                            and watch.node_id is not None
                            and expected_node_id in (None, watch.node_id)
                        ):
                            snapshot = self._nodes.lookup(watch.node_id)
                            if snapshot is not None:
                                self._manual[(endpoint, expected_node_id)] = candidates
                                return snapshot
                    await self._changed.wait()
                raise RuntimeError("Uma discovery is closed")
        finally:
            if self._manual.pop(attempt, None) is not None and not self._closed:
                self._reconcile()

    def _conflicts(self, candidate: _Candidate) -> bool:
        watch = self._watches.get(_address(candidate.endpoint))
        return watch is not None and watch.node_id not in (None, candidate.node_id)

    async def close(self) -> None:
        self._closed = True
        self._changed.set()
        self._unsubscribe()
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        try:
            if self._zeroconf is not None:

                async def cancel_browser() -> None:
                    if self._browser is not None:
                        await self._browser.async_cancel()

                try:
                    await self._on_zeroconf_loop(cancel_browser)
                except NotRunningException:
                    pass
        finally:
            await asyncio.gather(*tasks, return_exceptions=True)
            for address, watch in tuple(self._watches.items()):
                self._retire(address, watch)
            for node_id, watch in self._routes.items():
                self._nodes.unbind(node_id, watch.endpoint)
            self._routes.clear()


@asynccontextmanager
async def open_discovery(
    config: ClientConfig,
    nodes: NodeDirectory,
    transport: DiscoveryTransport,
    *,
    attach: Callable[[DiscoveryRegistry], Callable[[], None]] | None = None,
) -> AsyncIterator[DiscoveryRegistry]:
    """Attach discovery to transport for the lifetime of an Uma client."""
    async with AsyncExitStack() as stack:
        zeroconf = None
        if config.discover:
            host = config.zeroconf
            if host is None:
                host = await stack.enter_async_context(AsyncZeroconf(ip_version=IPVersion.V4Only))
            zeroconf = host.zeroconf if isinstance(host, AsyncZeroconf) else host

        discovery = DiscoveryRegistry(transport, nodes)
        stack.push_async_callback(discovery.close)
        if attach is not None:
            # Discovery selects the route first. Projection must be attached before
            # a browser on a borrowed event loop can produce the first State.
            stack.callback(attach(discovery))
        await discovery.start(zeroconf, config.endpoints)
        yield discovery
