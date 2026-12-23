"""Native speaker commands and revision-matched hardware snapshots."""

import asyncio
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from math import isfinite
from types import MappingProxyType
from typing import Any, Unpack

from google.protobuf.message import DecodeError  # type: ignore[import-untyped]

from . import conductor
from ._device import SpeakerArguments, pb, request, speaker_result, valid_speaker_reply
from ._nodes import NodeDirectory
from ._runtime import Transport
from .device_state import BRIDGE_DEVICE_SCHEMA
from .diagnostics import DevicePart, DiagnosticGrant, Diagnostics, DiagnosticTopic
from .errors import AckStatus, CommandRejected, CommandUncertain, NodeUnavailable
from .models import (
    Feature,
    FeatureKind,
    MediaFormat,
    NodeId,
    PlayerAction,
    PlayerState,
    Quantity,
    SpeakerCatalog,
    SpeakerInfo,
    SpeakerPlayback,
    SpeakerResult,
    SpeakerSnapshot,
)
from .voice import VoiceRun, VoiceSubscription

type _Watch = tuple[int, int]
# The firmware registry has at most 32 entries. Bound work even for a peer sending
# one entry per page, a cyclic cursor or a different catalog on every request.
_MAX_PAGES = 32
_ACTIONS = {pb.PlayerCommand.Action.Value(action.name): action for action in PlayerAction}
_KINDS = {pb.Feature.Kind.Value(kind.name): kind for kind in FeatureKind}
_QUANTITIES = {pb.Feature.Quantity.Value(quantity.name): quantity for quantity in Quantity}
_PLAYBACK = {pb.PlayerState.Playback.Value(state.name): state for state in SpeakerPlayback}


def _deadline(timeout: float) -> float:
    if not isfinite(timeout) or timeout <= 0:
        raise ValueError("speaker timeout must be finite and positive")
    return asyncio.get_running_loop().time() + timeout


def _player(wire: Any) -> PlayerState:
    return PlayerState(
        _PLAYBACK.get(wire.playback, SpeakerPlayback.UNKNOWN), wire.volume, wire.muted
    )


def _snapshot(part: DevicePart, wire: Any, catalog: SpeakerCatalog) -> SpeakerSnapshot | None:
    if not wire.HasField("player") or not 0 <= wire.player.volume <= 1:
        return None
    by_id = {feature.id: feature for feature in catalog.features.values()}
    values: dict[str, float | str | None] = dict.fromkeys(catalog.features)
    for kind, entries in (
        (FeatureKind.NUMBER, wire.numbers),
        (FeatureKind.TEXT, wire.texts),
        (FeatureKind.SELECT, wire.selections),
    ):
        for entry in entries:
            feature = by_id.get(entry.id)
            if feature is None:  # A newer firmware may advertise kinds we skipped.
                continue
            if feature.kind is not kind or values[feature.key] is not None:
                return None
            if kind is FeatureKind.SELECT:
                if entry.choice >= len(feature.choices):
                    return None
                values[feature.key] = feature.choices[entry.choice]
            else:
                if kind is FeatureKind.NUMBER and not isfinite(entry.value):
                    return None
                values[feature.key] = entry.value
    return SpeakerSnapshot(
        catalog.info.node_id,
        catalog,
        _player(wire.player),
        MappingProxyType(values),
        part.received_at,
        wire.microphone_privacy if wire.HasField("microphone_privacy") else None,
    )


class SpeakerControl:
    def __init__(
        self,
        transport: Transport,
        nodes: NodeDirectory,
        current_watch: Callable[[NodeId], _Watch | None],
        diagnostics: Diagnostics,
    ) -> None:
        self._transport = transport
        self._nodes = nodes
        self._current_watch = current_watch
        self._diagnostics = diagnostics
        self._catalogs: dict[NodeId, tuple[_Watch, SpeakerCatalog]] = {}
        self._loading: dict[NodeId, asyncio.Lock] = {}
        self._voice: dict[NodeId, VoiceSubscription] = {}

    def _watch(self, node_id: NodeId) -> _Watch:
        self._nodes.resolve(node_id)
        watch = self._current_watch(node_id)
        if watch is None:
            raise NodeUnavailable(node_id)
        return watch

    async def _exchange(
        self,
        node_id: NodeId,
        action: str,
        deadline: float,
        *,
        watch: _Watch | None = None,
        url: str | None = None,
        **arguments: Unpack[SpeakerArguments],
    ) -> Any:
        message = request(action, url=url, **arguments)
        command = conductor.command_application(message.SerializeToString())
        endpoint = self._nodes.resolve(node_id)
        if watch is None:
            watch = self._watch(node_id)
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise CommandUncertain(node_id, detail="speaker request timed out")
        try:
            async with asyncio.timeout_at(deadline):
                ack = await self._transport.command(
                    node_id,
                    endpoint,
                    command,
                    timeout=remaining,
                    expected_watch=watch,
                    retry_busy_until=deadline,
                )
        except TimeoutError:
            raise CommandUncertain(node_id) from None

        try:
            reply = pb.DeviceReply.FromString(ack.application)
        except DecodeError:
            reply = None
        reason = speaker_result(reply)
        error = reply.error if reply is not None else None
        if reason is SpeakerResult.STALE_CATALOG:
            self._catalogs.pop(node_id, None)
        if (
            ack.status is not AckStatus.OK
            or error
            or (reason is not None and reason is not SpeakerResult.ACCEPTED)
        ):
            raise CommandRejected(
                node_id,
                ack.status,
                detail=reason.value if reason else None,
                speaker_result=reason,
                device_error=error,
            )
        if not valid_speaker_reply(action, reply):
            raise CommandUncertain(
                node_id, status=ack.status, detail="invalid speaker reply", device_error=error
            )
        return reply

    async def player_state(self, node_id: NodeId, *, timeout: float) -> PlayerState:
        reply = await self._exchange(node_id, "player-state", _deadline(timeout))
        return _player(reply.player_state)

    async def player_command(
        self,
        node_id: NodeId,
        action: PlayerAction,
        *,
        volume: float | None,
        muted: bool | None,
        url: str | None,
        timeout: float,
    ) -> SpeakerResult:
        await self._exchange(
            node_id,
            "player-command",
            _deadline(timeout),
            player_action=action,
            volume=volume,
            muted=muted,
            url=url,
        )
        return SpeakerResult.ACCEPTED

    async def info(self, node_id: NodeId, *, timeout: float) -> SpeakerInfo:
        return await self._info(node_id, _deadline(timeout), self._watch(node_id))

    async def listen_voice(
        self,
        node_id: NodeId,
        on_wake: Callable[[VoiceRun], Awaitable[None]],
        on_connected: Callable[[], None] | None,
    ) -> None:
        watch = self._watch(node_id)
        info = await self._info(node_id, _deadline(3.0), watch)
        if not info.voice_port or self._watch(node_id) != watch or node_id in self._voice:
            raise NodeUnavailable(node_id)
        subscription = self._voice[node_id] = VoiceSubscription(
            info, on_wake, lambda: self._watch(node_id) == watch
        )
        try:
            await subscription.listen(self._nodes.resolve(node_id).host, on_connected)
        finally:
            del self._voice[node_id]

    async def request_voice_input(self, node_id: NodeId) -> None:
        subscription = self._voice.get(node_id)
        if subscription is None:
            raise NodeUnavailable(node_id)
        await subscription.request_voice_input()

    async def _info(self, node_id: NodeId, deadline: float, watch: _Watch) -> SpeakerInfo:
        reply = await self._exchange(node_id, "speaker-info", deadline, watch=watch)
        info = reply.speaker_info
        formats = tuple(
            MediaFormat(f.format, f.sample_rate_hz, f.channels, f.bits_per_sample, f.announcement)
            for f in info.formats
        )
        if (
            not info.manufacturer
            or not info.model
            or info.voice_port > 65535
            or any(
                not (f.format and f.sample_rate_hz and f.channels and f.bits_per_sample)
                for f in formats
            )
        ):
            raise CommandUncertain(node_id, detail="invalid speaker information")
        return SpeakerInfo(
            node_id,
            info.manufacturer,
            info.model,
            tuple(_ACTIONS[a] for a in info.player_actions if a in _ACTIONS),
            formats,
            info.catalog_revision,
            info.voice_port,
        )

    async def _pages(self, info: SpeakerInfo, deadline: float, watch: _Watch) -> SpeakerCatalog:
        cursor = 0
        features: dict[str, Feature] = {}
        ids: set[int] = set()
        keys: set[str] = set()
        for _ in range(_MAX_PAGES):
            reply = await self._exchange(
                info.node_id,
                "feature-page",
                deadline,
                watch=watch,
                catalog_revision=info.catalog_revision,
                cursor=cursor,
            )
            page = reply.feature_page
            if page.catalog_revision != info.catalog_revision:
                raise CommandUncertain(info.node_id, detail="mismatched feature page revision")
            for item in page.features:
                if not item.id or not item.key or item.id in ids or item.key in keys:
                    raise CommandUncertain(info.node_id, detail="invalid or duplicate feature")
                ids.add(item.id)
                keys.add(item.key)
                kind = _KINDS.get(item.kind)
                if kind is None:
                    continue
                choices = tuple(item.choices)
                if kind is FeatureKind.SELECT and (
                    not choices or not all(choices) or len(set(choices)) != len(choices)
                ):
                    raise CommandUncertain(info.node_id, detail="invalid selector choices")
                features[item.key] = Feature(
                    item.id,
                    item.key,
                    kind,
                    item.unit,
                    item.decimals,
                    item.measurement,
                    item.diagnostic,
                    choices,
                    _QUANTITIES.get(item.quantity),
                )
            if not page.next_cursor:
                return SpeakerCatalog(info, MappingProxyType(features))
            if page.next_cursor <= cursor:
                break
            cursor = page.next_cursor
        raise CommandUncertain(info.node_id, detail="invalid feature pagination")

    async def catalog(self, node_id: NodeId, *, timeout: float) -> SpeakerCatalog:
        return await self._catalog(node_id, _deadline(timeout))

    async def _catalog(
        self, node_id: NodeId, deadline: float, *, revision: int | None = None
    ) -> SpeakerCatalog:
        watch = self._watch(node_id)
        try:
            async with (
                asyncio.timeout_at(deadline),
                self._loading.setdefault(node_id, asyncio.Lock()),
            ):
                if self._watch(node_id) != watch:
                    raise NodeUnavailable(node_id)
                cached = self._catalogs.get(node_id)
                if cached and cached[0] == watch and cached[1].catalog_revision == revision:
                    return cached[1]
                refreshed = False
                while True:
                    info = await self._info(node_id, deadline, watch)
                    if cached and cached[0] == watch and cached[1].info == info:
                        return cached[1]
                    try:
                        catalog = await self._pages(info, deadline, watch)
                    except CommandRejected as error:
                        if refreshed or error.speaker_result is not SpeakerResult.STALE_CATALOG:
                            raise
                        # Panel identification can race page collection. Discard the whole
                        # partial list and start once more with a fresh speaker_info.
                        cached = None
                        refreshed = True
                        continue
                    if self._watch(node_id) != watch:
                        raise NodeUnavailable(node_id)
                    self._catalogs[node_id] = watch, catalog
                    return catalog
        except TimeoutError:
            raise CommandUncertain(node_id, detail="speaker catalog timed out") from None

    async def set_feature(
        self,
        node_id: NodeId,
        key: str,
        choice: str | int,
        *,
        catalog: SpeakerCatalog | None,
        timeout: float,
    ) -> SpeakerResult:
        deadline = _deadline(timeout)
        if catalog is None:
            catalog = await self.catalog(node_id, timeout=timeout)
        if catalog.info.node_id != node_id:
            raise ValueError("catalog belongs to a different speaker")
        feature = catalog.features.get(key)
        if feature is None or feature.kind is not FeatureKind.SELECT:
            raise ValueError("feature is absent or read-only")
        if isinstance(choice, str):
            if choice not in feature.choices:
                raise ValueError("unknown selector token")
            choice = feature.choices.index(choice)
        if type(choice) is not int or not 0 <= choice < len(feature.choices):
            raise ValueError("invalid selector index")
        # Never replay a write against a different catalog. Its index might now mean
        # something else, even if the feature key still exists.
        await self._exchange(
            node_id,
            "set-feature",
            deadline,
            catalog_revision=catalog.catalog_revision,
            feature_id=feature.id,
            choice=choice,
        )
        return SpeakerResult.ACCEPTED

    async def watch(self, node_id: NodeId, *, timeout: float) -> AsyncGenerator[SpeakerSnapshot]:
        deadline = _deadline(timeout)
        async with self._diagnostics.subscribe(node_id, DiagnosticTopic.DEVICE) as feed:
            updates = None
            try:
                while True:
                    async with asyncio.timeout_at(deadline):
                        if updates is None:
                            grant = await feed.wait_for_grant(timeout=timeout)
                            if grant.denied:
                                raise NodeUnavailable(node_id)
                            await self._catalog(node_id, deadline)
                            updates = feed.updates()
                        async for part in updates:
                            if isinstance(part, DiagnosticGrant) and part.denied:
                                raise NodeUnavailable(node_id)
                            if (
                                not isinstance(part, DevicePart)
                                or part.schema != BRIDGE_DEVICE_SCHEMA
                            ):
                                continue
                            # Each speaker snapshot occupies one complete part, at no fixed
                            # index. Ignore other parts, lost samples and superseded updates.
                            device = feed.snapshot.device
                            if device is None or part not in device.parts:
                                continue
                            state = pb.DeviceState.FromString(part.body)
                            if not state.HasField("speaker") or not state.speaker.catalog_revision:
                                continue
                            catalog = await self._catalog(
                                node_id, deadline, revision=state.speaker.catalog_revision
                            )
                            device = feed.snapshot.device
                            if (
                                catalog.catalog_revision != state.speaker.catalog_revision
                                or device is None
                                or part not in device.parts
                                or time.monotonic() - part.received_at > timeout
                            ):
                                continue
                            sample = _snapshot(part, state.speaker, catalog)
                            if sample is not None:
                                break
                        else:
                            return
                    yield sample
                    deadline = _deadline(timeout)
            except TimeoutError:
                raise NodeUnavailable(node_id) from None
            except CommandUncertain:
                # The worker may hit the same deadline before the loop's timer.
                if asyncio.get_running_loop().time() >= deadline:
                    raise NodeUnavailable(node_id) from None
                raise
