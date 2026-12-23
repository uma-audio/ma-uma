"""Conductor player controls and readback on the client event loop."""

import time
from collections.abc import Callable
from dataclasses import replace
from math import isfinite

from . import conductor
from ._discovery import DiscoveryRegistry
from ._nodes import NodeDirectory, NodeObservation
from ._player_state import project_state
from ._runtime import CommandAck
from ._transport import AsyncTransport, StateUpdate, TopologyUpdate, TransportUpdate
from .errors import (
    AckStatus,
    CommandRejected,
    CommandUncertain,
    GroupConvergenceError,
    NodeUnavailable,
    UnknownNode,
)
from .models import (
    Availability,
    CodecSettings,
    GroupChange,
    GroupTopology,
    NodeId,
    NodeSettings,
    NodeSnapshot,
    NowPlaying,
    PlaybackState,
    Role,
    Source,
    SourceAction,
    SourceCapability,
)

type _Condition = Callable[[NodeSnapshot], bool]

_CAPABILITIES = {
    SourceAction.PLAY: SourceCapability.PLAY,
    SourceAction.PAUSE: SourceCapability.PAUSE,
    SourceAction.NEXT: SourceCapability.NEXT,
    SourceAction.PREVIOUS: SourceCapability.PREVIOUS,
}


def _level(level: float) -> int:
    if not isfinite(level):
        raise ValueError("volume must be finite")
    return conductor.level_to_wire(level)


def _follows(node: NodeSnapshot, leader_id: NodeId) -> bool:
    return (
        node.role is Role.FOLLOWER
        and node.leader_id == leader_id
        and node.subscribed_to_leader is True
    )


def _has_member(node: NodeSnapshot, member_id: NodeId) -> bool:
    return node.members is not None and any(member.node_id == member_id for member in node.members)


def _matches_route(node: NodeSnapshot, topology: GroupTopology) -> bool:
    return (
        topology.leader_id == node.leader_id
        and topology.leader_instance == (node.leader_instance or 0)
        and bool(topology.representative) == node.single_speaker
    )


def _joined_room(node: NodeSnapshot, leader: NodeSnapshot, room: GroupTopology) -> bool:
    destination = leader.topology
    if (
        destination is None
        or not _matches_route(leader, destination)
        or leader.role is not Role.LEADER
        or not _follows(node, leader.node_id)
        or node.leader_instance != leader.leader_instance
    ):
        return False
    # Reservations appear before the physical subscriptions are complete.
    roster = {peer.node_id: peer.representative for peer in destination.playback}
    return all(
        _has_member(leader, member)
        and member in roster
        and roster[member] == room.representative
        for member in room.members or (node.node_id,)
    )


def _same_stream(first: NodeSnapshot, second: NodeSnapshot) -> bool:
    return (
        first.publisher_id == second.publisher_id
        and first.publisher_instance == second.publisher_instance
    )


def _source_id(node: NodeSnapshot) -> int | None:
    if node.publisher_source is not None:
        return node.publisher_source
    # An idle publisher can retain its playback target after losing selection.
    return node.now_playing.source_id if node.now_playing is not None else None


def _follows_stream(node: NodeSnapshot, leader: NodeSnapshot) -> bool:
    # A follower that still considers itself the publisher executes playback locally.
    return (
        _follows(node, leader.node_id)
        and _same_stream(node, leader)
        and (node.publisher_source is None or node.publisher_source == _source_id(leader))
    )


def _publishes_to(publisher: NodeSnapshot, leader: NodeSnapshot) -> bool:
    return (
        publisher.node_id == leader.publisher_id
        and leader.publisher_instance is not None
        and _same_stream(publisher, leader)
        and _follows(publisher, leader.node_id)
        and _has_member(leader, publisher.node_id)
        and _source_id(publisher) == _source_id(leader)
    )


def _track(playing: NowPlaying) -> tuple[str | None, str | None, str | None, int | None]:
    return playing.title, playing.artist, playing.album, playing.duration_ms


def _changed_track(previous: NowPlaying | None, current: NowPlaying | None) -> bool:
    if previous is None or current is None or previous.source_id != current.source_id:
        return False
    before, after = _track(previous), _track(current)
    return (
        before != after
        and any(item is not None for item in before)
        and any(item is not None for item in after)
    )


class PlayerControl:
    def __init__(self, transport: AsyncTransport, nodes: NodeDirectory) -> None:
        self._transport = transport
        self._nodes = nodes
        self._discovery: DiscoveryRegistry
        self._track_changes: dict[NodeId, tuple[tuple[int, int], int | None, float]] = {}

    def attach(self, discovery: DiscoveryRegistry) -> Callable[[], None]:
        self._discovery = discovery
        return self._transport.subscribe(self._update)

    def _update(self, update: TransportUpdate) -> None:
        if not isinstance(update, (StateUpdate, TopologyUpdate)) or update.node_id is None:
            return
        if not self._discovery.accepts(update):
            return
        previous = self._nodes.observe(update.node_id)
        assert previous is not None
        watch = update.generation, update.epoch
        if isinstance(update, TopologyUpdate):
            if previous.watch == watch:
                self._nodes.publish(replace(previous.snapshot, topology=update.topology))
            return
        snapshot = replace(project_state(previous.snapshot, update.payload), topology=update.topology)
        if previous.watch != watch or not _same_stream(previous.snapshot, snapshot):
            self._track_changes.pop(update.node_id, None)
        elif _changed_track(previous.snapshot.now_playing, snapshot.now_playing):
            assert snapshot.now_playing is not None
            self._track_changes[update.node_id] = (
                watch,
                snapshot.now_playing.source_id,
                update.received_at,
            )
        self._nodes.publish(
            snapshot,
            revision=update.revision,
            watch=watch,
            received_at=update.received_at,
        )

    def _current(self, node_id: NodeId) -> NodeObservation | None:
        observation = self._nodes.observe(node_id)
        if (
            observation is None
            or observation.watch is None
            or observation.watch != self._discovery.current_watch(node_id)
            or observation.snapshot.availability is not Availability.ONLINE
        ):
            return None
        return observation

    def _require_current(self, node_id: NodeId) -> NodeObservation:
        self._nodes.resolve(node_id)
        observation = self._current(node_id)
        if observation is None:
            raise NodeUnavailable(node_id)
        return observation

    async def _send(
        self,
        node_id: NodeId,
        request: tuple[int, bytes],
        timeout: float,
        *,
        forwards: bool = False,
        expected_watch: tuple[int, int] | None = None,
    ) -> CommandAck:
        ack = await self._transport.command(
            node_id,
            self._nodes.resolve(node_id),
            request,
            timeout=timeout,
            expected_watch=expected_watch,
        )
        if ack.status is not AckStatus.OK and not (forwards and ack.status is AckStatus.FORWARDED):
            raise CommandRejected(node_id, ack.status)
        return ack

    def _fresh(
        self, node_id: NodeId, ack: CommandAck, *, watch: tuple[int, int] | None = None
    ) -> NodeObservation | None:
        observation = self._current(node_id)
        if (
            observation is not None
            and observation.received_at is not None
            and ack.sent_at is not None
            and observation.received_at >= ack.sent_at
            and (watch is None or observation.watch == watch)
        ):
            return observation
        return None

    async def _readback(
        self,
        node_id: NodeId,
        ack: CommandAck,
        timeout: float,
        condition: _Condition,
        *,
        forwarded_to: NodeObservation | None = None,
    ) -> NodeSnapshot:
        # A State may precede its Ack. Use first send time, the watch and its
        # epoch to disambiguate queued calls and revisions reset by a reboot.
        target = node_id if forwarded_to is None else forwarded_to.snapshot.node_id
        watch = ack.watch if forwarded_to is None else forwarded_to.watch
        revision = ack.revision if forwarded_to is None else None

        def matches(observation: NodeObservation) -> bool:
            return (
                observation is self._fresh(target, ack, watch=watch)
                and observation.revision is not None
                and not conductor._older(observation.revision, revision)
                and condition(observation.snapshot)
            )

        if ack.sent_at is not None and watch is not None:
            try:
                observed = await self._nodes.wait_for(
                    target,
                    after=0,
                    predicate=matches,
                    timeout=max(0.0, ack.sent_at + timeout - time.monotonic()),
                )
                return observed.snapshot
            except (TimeoutError, NodeUnavailable):
                pass
        raise CommandUncertain(node_id, status=ack.status)

    async def _apply(
        self,
        node_id: NodeId,
        request: tuple[int, bytes],
        timeout: float,
        condition: _Condition,
        *,
        expected_watch: tuple[int, int] | None = None,
    ) -> NodeSnapshot:
        ack = await self._send(node_id, request, timeout, expected_watch=expected_watch)
        return await self._readback(node_id, ack, timeout, condition)

    def _former_followers(
        self, node: NodeSnapshot
    ) -> tuple[tuple[NodeId, ...], tuple[NodeId, ...]]:
        former = tuple(member.node_id for member in node.members or ())
        observable = tuple(
            member_id
            for member_id in former
            if (known := self._nodes.lookup(member_id)) is not None
            and known.availability is Availability.ONLINE
        )
        return former, observable

    def _detached(self, node_id: NodeId, leader_id: NodeId, ack: CommandAck) -> bool:
        observation = self._fresh(node_id, ack)
        if observation is None or observation.snapshot.role is None:
            return False
        node = observation.snapshot
        return node.role is not Role.FOLLOWER or node.leader_id not in (None, leader_id)

    def _group_change(
        self,
        original: NodeSnapshot,
        leader_id: NodeId | None,
        former: tuple[NodeId, ...],
    ) -> GroupChange:
        leader = self._nodes.lookup(leader_id) if leader_id is not None else None
        return GroupChange(self._nodes.lookup(original.node_id) or original, leader, former)

    @staticmethod
    def _topology(node: NodeSnapshot) -> GroupTopology:
        topology = node.topology
        if topology is None or not _matches_route(node, topology):
            raise CommandRejected(node.node_id, AckStatus.NOT_SUPPORTED)
        if topology.status == "pending":
            raise CommandRejected(node.node_id, AckStatus.BUSY)
        return topology

    async def _edit_room(
        self, node: NodeSnapshot, action: str, timeout: float, leader: NodeSnapshot | None = None,
    ) -> NodeSnapshot:
        topology = self._topology(node)
        member = topology.representative not in (None, node.node_id)
        if (
            member != (action == "release")
            or (member and node.subscribed_to_leader)
            or (action == "unpair" and not topology.representative)
        ):
            raise CommandRejected(node.node_id, AckStatus.NOT_SUPPORTED)
        old_leader = (
            self._current(node.leader_id)
            if action == "detach" and node.leader_id is not None
            else None
        )
        _, observable = self._former_followers(node)
        operation = conductor._random(32)
        if leader is not None:
            destination = self._topology(leader)
            leader_watch = self._require_current(leader.node_id).watch
            endpoint = self._nodes.resolve(leader.node_id)
            if not endpoint.audio_port or not destination.leader_instance:
                raise NodeUnavailable(leader.node_id)
            request = conductor.command_edit_group(
                action, operation, topology.revision, address=endpoint.host, port=endpoint.audio_port,
                leader_id=leader.node_id, leader_instance=destination.leader_instance,
            )
        else:
            request = conductor.command_edit_group(action, operation, topology.revision)
        node_id = node.node_id
        ack = await self._transport.command(
            node_id, self._nodes.resolve(node_id), request, timeout=timeout,
            expected_watch=self._require_current(node_id).watch,
        )
        if ack.status not in (AckStatus.OK, AckStatus.PENDING):
            raise CommandRejected(node_id, ack.status)

        def completed(current: NodeSnapshot) -> bool:
            state = current.topology
            if state is None or state.operation != operation:
                return False
            if state.status == "failed":
                raise CommandRejected(node_id, AckStatus.FAILED)
            if state.status != "succeeded" or not _matches_route(current, state):
                return False
            if action in ("unpair", "release"):
                return not state.representative and current.role is not Role.FOLLOWER
            if state.representative != topology.representative or state.members != topology.members:
                return False
            if leader is not None:
                target = self._fresh(leader.node_id, ack, watch=leader_watch)
                return (
                    target is not None
                    and current.leader_instance == destination.leader_instance
                    and _joined_room(current, target.snapshot, topology)
                )
            room = set(topology.members or (node_id,))
            if (
                current.role is Role.FOLLOWER
                or current.leader_id != node_id
                or any(peer.node_id not in room for peer in state.playback)
                or any(peer.node_id not in room for peer in current.members or ())
            ):
                return False
            if action == "dissolve":
                return all(self._detached(peer, node_id, ack) for peer in observable if peer not in room)
            if old_leader is None:
                return True
            previous = self._fresh(old_leader.snapshot.node_id, ack, watch=old_leader.watch)
            if previous is None or previous.snapshot.members is None:
                return False
            previous_route = previous.snapshot.topology
            return (
                not any(_has_member(previous.snapshot, peer) for peer in room)
                and (previous_route is None or all(
                    peer.node_id not in room for peer in previous_route.playback
                ))
            )

        return await self._readback(node_id, ack, timeout, completed)

    async def unpair(self, node_id: NodeId, *, timeout: float) -> NodeSnapshot:
        node = self._require_current(node_id).snapshot
        return await self._edit_room(node, "unpair", timeout)

    async def release_orphan(self, node_id: NodeId, *, timeout: float) -> NodeSnapshot:
        node = self._require_current(node_id).snapshot
        return await self._edit_room(node, "release", timeout)

    async def join(self, node_id: NodeId, leader_id: NodeId, *, timeout: float) -> GroupChange:
        if node_id == leader_id:
            raise ValueError("a node cannot join itself")
        observation = self._require_current(node_id)
        node = observation.snapshot
        leader = self._require_current(leader_id).snapshot
        if leader.role is Role.FOLLOWER:
            raise CommandRejected(leader_id, AckStatus.NOT_LEADER)
        if node.role is None:
            raise NodeUnavailable(node_id)
        if leader.role is None:
            raise NodeUnavailable(leader_id)
        bonded = any(n.single_speaker or (n.topology and n.topology.has_bonds)
                     for n in (node, leader))
        # Moving an ordinary group leader dissolves its old group. A room
        # operation only moves an independent room and never splits a bond.
        if bonded:
            source = self._topology(node)
            destination = self._topology(leader)
            if source.representative not in (None, node_id):
                raise CommandRejected(node_id, AckStatus.NOT_SUPPORTED)
            members = source.members or (node_id,)
            if _joined_room(node, leader, source):
                return GroupChange(node, leader)
            if (
                node.role is Role.FOLLOWER
                or any(peer.node_id not in members for peer in source.playback)
                or any(peer.node_id not in members for peer in node.members or ())
            ):
                raise CommandRejected(node_id, AckStatus.NOT_SUPPORTED)
            if set(members).intersection(peer.node_id for peer in destination.playback):
                raise CommandRejected(leader_id, AckStatus.NOT_SUPPORTED, detail="rooms overlap")
            if len(members) > destination.free_slots:
                raise CommandRejected(leader_id, AckStatus.INCOMPLETE, detail="insufficient physical slots")
            try:
                await self._edit_room(node, "join", timeout, leader)
            except CommandUncertain as error:
                raise GroupConvergenceError(
                    self._group_change(node, leader_id, ()), detail="room join did not converge"
                ) from error
            return self._group_change(node, leader_id, ())
        if (
            _follows(node, leader_id)
            and leader.role is Role.LEADER
            and _has_member(leader, node_id)
        ):
            return GroupChange(node, leader)

        endpoint = self._nodes.resolve(leader_id)
        if endpoint.audio_port is None:
            raise ValueError("the leader needs a known IPv4 audio endpoint")
        former, observable = self._former_followers(node)

        def converged(follower: NodeSnapshot) -> bool:
            new_leader = self._fresh(leader_id, ack)
            return (
                _follows(follower, leader_id)
                and follower.members == ()
                and new_leader is not None
                and new_leader.snapshot.role is Role.LEADER
                and _has_member(new_leader.snapshot, node_id)
                and all(self._detached(member_id, node_id, ack) for member_id in observable)
            )

        try:
            ack = await self._send(
                node_id,
                conductor.command_join(endpoint.host, endpoint.audio_port),
                timeout,
                expected_watch=observation.watch,
            )
            await self._readback(node_id, ack, timeout, converged)
        except CommandUncertain as error:
            raise GroupConvergenceError(
                self._group_change(node, leader_id, former), detail="join did not converge"
            ) from error
        return self._group_change(node, leader_id, former)

    async def leave(self, node_id: NodeId, *, timeout: float) -> GroupChange:
        node = self._require_current(node_id).snapshot
        if node.role is None:
            raise NodeUnavailable(node_id)
        leader_id = node.leader_id if node.role is Role.FOLLOWER else None
        former, observable = self._former_followers(node)
        # A standalone room retains its ticket even after a different room
        # has unpaired. Its own follower snapshot has no playback roster.
        if node.single_speaker or node.topology:
            action = "detach" if leader_id is not None else "dissolve"
            topology = self._topology(node)
            former = tuple(member for member in former if member not in topology.members)
            try:
                await self._edit_room(node, action, timeout)
            except CommandUncertain as error:
                raise GroupConvergenceError(
                    self._group_change(node, leader_id, former), detail="room leave did not converge"
                ) from error
            return self._group_change(node, leader_id, former)

        def converged(detached: NodeSnapshot) -> bool:
            if detached.role is not Role.STANDALONE:
                return False
            if leader_id is None:
                return all(self._detached(member_id, node_id, ack) for member_id in observable)
            leader = self._fresh(leader_id, ack)
            return (
                leader is not None
                and leader.snapshot.members is not None
                and not _has_member(leader.snapshot, node_id)
            )

        try:
            ack = await self._send(node_id, conductor.command_leave(), timeout)
            await self._readback(node_id, ack, timeout, converged)
        except CommandUncertain as error:
            raise GroupConvergenceError(
                self._group_change(node, leader_id, former), detail="leave did not converge"
            ) from error
        return self._group_change(node, leader_id, former)

    async def set_single_speaker(
        self, leader_id: NodeId, enabled: bool, *, timeout: float
    ) -> NodeSnapshot:
        observation = self._require_current(leader_id)
        leader = observation.snapshot
        if leader.role is None:
            raise NodeUnavailable(leader_id)
        if leader.role is Role.FOLLOWER:
            raise CommandRejected(leader_id, AckStatus.NOT_LEADER)
        if leader.topology and leader.topology.has_bonds:
            topology = self._topology(leader)
            if any(peer.representative != leader_id for peer in topology.playback):
                raise CommandRejected(leader_id, AckStatus.NOT_SUPPORTED)
        return await self._apply(
            leader_id,
            conductor.command_set_single_speaker(enabled),
            timeout,
            lambda node: node.single_speaker is enabled and node.role is not Role.FOLLOWER,
            expected_watch=observation.watch,
        )

    async def set_volume(
        self, node_id: NodeId, *, level: float | None, muted: bool | None, timeout: float
    ) -> NodeSnapshot:
        wire = _level(level) if level is not None else None
        message = conductor.pb.SetVolume(level=wire, muted=muted)

        def matches(node: NodeSnapshot) -> bool:
            return (
                node.volume is not None
                and (wire is None or node.volume.level == wire / conductor.LEVEL_SCALE)
                and (muted is None or node.volume.muted is muted)
            )

        return await self._apply(
            node_id,
            (conductor.COMMAND_KINDS["set_volume"], message.SerializeToString()),
            timeout,
            matches,
        )

    def _leader(self, node: NodeSnapshot) -> NodeObservation:
        if node.role is None or (node.role is Role.FOLLOWER and node.leader_id is None):
            raise NodeUnavailable(node.node_id)
        leader_id = node.leader_id if node.role is Role.FOLLOWER else node.node_id
        assert leader_id is not None
        leader = self._require_current(leader_id)
        if leader.snapshot.role is Role.FOLLOWER:
            raise CommandRejected(leader_id, AckStatus.NOT_LEADER)
        if leader.snapshot.role is None:
            raise NodeUnavailable(leader_id)
        return leader

    async def set_group_volume(
        self, node_id: NodeId, level: float, *, timeout: float
    ) -> NodeSnapshot:
        wire = _level(level)
        leader = self._leader(self._require_current(node_id).snapshot).snapshot
        if leader.single_speaker:
            topology = self._topology(leader)
            if all(peer.node_id in topology.members for peer in topology.playback):
                return await self.set_volume(leader.node_id, level=level, muted=None, timeout=timeout)
        if leader.volume is None or leader.members is None:
            raise NodeUnavailable(leader.node_id)
        # Group volume scales from the loudest reported member. The leader
        # keeps an audio-side command pending until each follower reports it.
        known = {
            member.node_id: member.volume for member in leader.members if member.volume is not None
        }
        members_online = {member_id for member_id in known if self._current(member_id) is not None}
        loudest = max([leader.volume.level, *(volume.level for volume in known.values())])
        target = max(wire / conductor.LEVEL_SCALE, 1 / 256)
        step = 1 / conductor.LEVEL_SCALE

        # The leader keeps a float behind the quantized State. Uncertainty in
        # the old numerator and loudest level grows when a quiet group scales up.
        minimum_loudest = max(0, loudest - step)
        maximum_loudest = min(1, loudest + step)

        def limits(previous: float) -> tuple[float, float]:
            lower = target * max(0, previous - step) / maximum_loudest
            upper = (
                target * min(1, (previous + step) / minimum_loudest) if minimum_loudest else target
            )
            return lower - step, upper + step

        leader_min, leader_max = limits(leader.volume.level)
        member_limits = {member_id: limits(volume.level) for member_id, volume in known.items()}

        def matches(node: NodeSnapshot) -> bool:
            if (
                node.role not in (Role.STANDALONE, Role.LEADER)
                or node.volume is None
                or node.members is None
                or not leader_min <= node.volume.level <= leader_max
            ):
                return False
            observed_loudest = node.volume.level
            reports = {member.node_id: member.volume for member in node.members}
            for member_id, (minimum, maximum) in member_limits.items():
                report = reports.get(member_id)
                if report is None or not minimum <= report.level <= maximum:
                    return False
                observed_loudest = max(observed_loudest, report.level)
                if member_id in members_online:
                    observation = self._fresh(member_id, ack)
                    if (
                        observation is None
                        or not _follows(observation.snapshot, leader.node_id)
                        or observation.snapshot.volume != report
                    ):
                        return False
            return abs(observed_loudest - target) <= step

        message = conductor.pb.SetGroupVolume(level=wire)
        ack = await self._send(
            leader.node_id,
            (conductor.COMMAND_KINDS["set_group_volume"], message.SerializeToString()),
            timeout,
        )
        return await self._readback(leader.node_id, ack, timeout, matches)

    def _source(self, node_id: NodeId) -> tuple[NodeObservation, NodeObservation, Source]:
        node = self._require_current(node_id).snapshot
        leader = self._leader(node)
        if node.role is Role.FOLLOWER and not _follows_stream(node, leader.snapshot):
            raise NodeUnavailable(node_id)
        source_id = _source_id(leader.snapshot)
        if source_id is None:
            raise CommandRejected(leader.snapshot.node_id, AckStatus.NO_SOURCE)
        publisher_id = leader.snapshot.publisher_id
        if publisher_id is None or leader.snapshot.publisher_instance is None:
            raise NodeUnavailable(leader.snapshot.node_id)
        publisher = leader
        if publisher_id != leader.snapshot.node_id:
            publisher = self._require_current(publisher_id)
            if not _publishes_to(publisher.snapshot, leader.snapshot):
                raise NodeUnavailable(publisher_id)
        for source in publisher.snapshot.sources or ():
            if source.source_id == source_id:
                return leader, publisher, source
        raise CommandRejected(publisher.snapshot.node_id, AckStatus.NOT_SUPPORTED)

    def active_source(self, node_id: NodeId) -> Source | None:
        try:
            _, _, source = self._source(node_id)
        except (CommandRejected, NodeUnavailable, UnknownNode):
            return None
        return source

    async def source_action(
        self, node_id: NodeId, action: SourceAction, *, timeout: float
    ) -> NodeSnapshot:
        leader, publisher, source = self._source(node_id)
        if not source.capabilities & _CAPABILITIES[action]:
            raise CommandRejected(publisher.snapshot.node_id, AckStatus.NOT_SUPPORTED)

        ack = await self._send(
            node_id,
            conductor.command_playback(action),
            timeout,
            forwards=True,
            expected_watch=self._require_current(node_id).watch,
        )
        if ack.status is AckStatus.OK:
            if node_id != publisher.snapshot.node_id:
                raise CommandUncertain(node_id, status=ack.status)
            return await self._readback(node_id, ack, timeout, lambda _: True)
        before = leader.snapshot
        source_id = source.source_id
        via_follower = node_id != before.node_id
        if not via_follower and (publisher is leader or ack.watch != leader.watch):
            raise CommandUncertain(node_id, status=ack.status)

        def confirmed(snapshot: NodeSnapshot) -> bool:
            if not _same_stream(before, snapshot) or _source_id(snapshot) != source_id:
                return False
            if via_follower:
                follower = self._current(node_id)
                if (
                    follower is None
                    or follower.watch != ack.watch
                    or not _follows_stream(follower.snapshot, snapshot)
                ):
                    return False
            if publisher is not leader:
                current = self._current(publisher.snapshot.node_id)
                if (
                    current is None
                    or current.watch != publisher.watch
                    or not _publishes_to(current.snapshot, snapshot)
                ):
                    return False
            playing = snapshot.now_playing
            if playing is None or playing.source_id != source_id:
                return False
            if action is SourceAction.PLAY:
                return playing.state is PlaybackState.PLAYING
            if action is SourceAction.PAUSE:
                return playing.state is PlaybackState.PAUSED
            # Forwarded skips carry no publisher Ack. A heartbeat or extrapolated
            # position never establishes a skip. Require changed track metadata.
            change = self._track_changes.get(before.node_id)
            return (
                change is not None
                and change[:2] == (leader.watch, source_id)
                and ack.sent_at is not None
                and change[2] >= ack.sent_at
            )

        return await self._readback(
            node_id, ack, timeout, confirmed, forwarded_to=leader if via_follower else None
        )

    async def set_source_priority(
        self, node_id: NodeId, source_id: int, priority: int, *, timeout: float
    ) -> NodeSnapshot:
        if not 1 <= source_id < 2**32 or not 0 <= priority <= 255:
            raise ValueError("invalid source ID or priority")
        return await self._apply(
            node_id,
            conductor.command_set_source_priority(source_id, priority),
            timeout,
            lambda node: any(
                source.source_id == source_id and source.priority == priority
                for source in node.sources or ()
            ),
        )

    async def set_codec(
        self, node_id: NodeId, settings: CodecSettings, *, timeout: float
    ) -> NodeSnapshot:
        previous = self._current(node_id)
        known = previous.snapshot.codec if previous is not None else None
        default = known or CodecSettings(settings.codec, 256, 5, 20, True)
        bitrate = (
            settings.bitrate_kbps if settings.bitrate_kbps is not None else default.bitrate_kbps
        )
        complexity = settings.complexity if settings.complexity is not None else default.complexity
        loss = settings.loss_percent if settings.loss_percent is not None else default.loss_percent
        fallback = settings.fallback if settings.fallback is not None else default.fallback
        assert bitrate is not None and complexity is not None and loss is not None
        assert fallback is not None
        if not (64 <= bitrate <= 320 and 0 <= complexity <= 10 and 0 <= loss <= 100):
            raise ValueError("invalid Opus codec settings")
        expected = CodecSettings(settings.codec, bitrate, complexity, loss, fallback)
        return await self._apply(
            node_id,
            conductor.command_set_codec(settings.codec, bitrate, complexity, loss, fallback),
            timeout,
            lambda node: node.codec == expected,
        )

    async def set_settings(
        self, node_id: NodeId, settings: NodeSettings, *, timeout: float
    ) -> NodeSnapshot:
        latency = settings.latency_ms
        requests = []
        if (
            latency is None
            or settings.channel_selection is not None
            or settings.clock_sync is not None
        ):
            requests.append(
                conductor.command_set_settings(
                    channel_selection=settings.channel_selection, clock_sync=settings.clock_sync
                )
            )
        watch = None
        source_ids: set[int] = set()
        if latency is not None:
            if not 50 <= latency <= 65535:
                raise ValueError("latency must be between 50 and 65535 milliseconds")
            observation = self._require_current(node_id)
            watch = observation.watch
            sources = observation.snapshot.sources
            if not sources:
                raise CommandRejected(node_id, AckStatus.NOT_SUPPORTED)
            for source in sources:
                source_ids.add(source.source_id)
                requests.append(conductor.command_set_source_latency(source.source_id, latency))

        def same_inputs(node: NodeSnapshot) -> bool:
            return {s.source_id for s in node.sources or ()} == source_ids

        def matches(node: NodeSnapshot) -> bool:
            actual = node.settings
            return actual is not None and (
                (latency is None or actual.latency_ms == latency)
                and (not source_ids or same_inputs(node))
                and (
                    settings.channel_selection is None
                    or actual.channel_selection is settings.channel_selection
                )
                and (settings.clock_sync is None or actual.clock_sync is settings.clock_sync)
            )

        # Only edit the inputs on the subscription that reported them.
        deadline = time.monotonic() + timeout
        for request in requests[:-1]:
            await self._send(node_id, request, timeout, expected_watch=watch)
            timeout = deadline - time.monotonic()
            if timeout <= 0 or not same_inputs(self._require_current(node_id).snapshot):
                raise CommandUncertain(node_id)
        return await self._apply(node_id, requests[-1], timeout, matches, expected_watch=watch)

    async def flush(self, node_id: NodeId, *, timeout: float) -> NodeSnapshot:
        return await self._apply(node_id, conductor.command_flush(), timeout, lambda _: True)
