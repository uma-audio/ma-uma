"""Discover Uma speakers and share their control connection."""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import AsyncExitStack, aclosing
from dataclasses import asdict
from typing import TYPE_CHECKING, cast
from uuid import UUID, uuid4

from music_assistant.constants import CONF_ENTRY_MANUAL_DISCOVERY_IPS
from music_assistant.models.player_provider import PlayerProvider
from music_assistant_models.enums import ChannelLayout, SpeakerChannel
from music_assistant_models.errors import (
    InvalidDataError,
    PlayerCommandFailed,
    UnsupportedFeaturedException,
)

from .artwork import inline_cover
from .group_inputs import Watch, watch_inputs
from .overlays import GroupOverlays
from .player import UmaPlayer, protocol_id
from .py_uma import Availability, Endpoint, NodeSnapshot, UmaClient, UmaError
from .stereo import STEREO, StereoPair, StereoPlayer, candidate

if TYPE_CHECKING:
    from music_assistant.models.player import Player
    from music_assistant_models.config_entries import ConfigEntry


class UmaProvider(PlayerProvider):
    """Own a single Uma client for discovery, control and playback."""

    _watch_task: asyncio.Task[None] | None = None

    async def get_config_entries(self) -> tuple[ConfigEntry, ...]:
        """Allow manual discovery across networks without multicast."""
        return (CONF_ENTRY_MANUAL_DISCOVERY_IPS,)

    async def handle_async_init(self) -> None:
        """Start the shared client with the server's persistent identity."""
        self.overlays = GroupOverlays(self.mass)
        self._resources = AsyncExitStack()
        self._discovery_lock = asyncio.Lock()
        self._pairs: dict[str, StereoPair] = {}
        self._retry_after: dict[str, float] = {}
        for item in self.config.setup_data.get("stereo_pairs") or []:
            try:
                pair = StereoPair(**json.loads(item))
                self._pairs[pair.identifier] = pair
            except TypeError, ValueError:
                self.logger.warning("Ignoring invalid Uma stereo pair record")
        addresses = cast(
            list[str], self.config.get_value(CONF_ENTRY_MANUAL_DISCOVERY_IPS.key) or []
        )
        # Conductor uses a 64-bit controller ID. MA stores a UUID for each server.
        installation_id = UUID(self.mass.server_id).int & ((1 << 64) - 1)
        self.client = await self._resources.enter_async_context(
            UmaClient(
                installation_id=installation_id,
                zeroconf=self.mass.discovery.aiozc,
                endpoints=[
                    Endpoint(host.strip(), audio_port=4010)
                    for host in addresses
                    if host.strip()
                ],
            )
        )

    async def loaded_in_mass(self) -> None:
        """Publish speaker changes once MA can attach protocols."""
        self._resources.enter_context(watch_inputs(self.client, self._input_page))
        self._watch_task = self.mass.create_task(self._watch_nodes())

    def _input_page(
        self, node_id: int, watch: Watch, payload: bytes, now: float
    ) -> None:
        if self.unloading:
            return
        player = self.get_protocol(protocol_id(node_id))
        if isinstance(player, UmaPlayer):
            player.group_inputs.receive(watch, payload, now)

    async def _watch_nodes(self) -> None:
        async with aclosing(self.client.watch_nodes()) as updates:
            async for _ in updates:
                await self.discover_players()

    async def discover_players(self) -> None:
        """Reconcile both live updates and explicit rediscovery requests."""
        async with self._discovery_lock:
            if self.unloading:
                return
            for pair in list(self._pairs.values()):
                if time.monotonic() < self._retry_after.get(pair.identifier, 0):
                    continue
                self._retry_after.pop(pair.identifier, None)
                try:
                    await self._discover_pair(pair)
                except Exception:
                    self.logger.exception("Could not update Uma pair %s", pair.name)
                    self._retry_pair(pair)
            paired = self._paired_ids()
            for node in self.client.nodes():
                if node.node_id in paired:
                    continue
                identifier = protocol_id(node.node_id)
                try:
                    if player := self.get_protocol(identifier):
                        # Keep media handles across temporary disconnections.
                        assert isinstance(player, UmaPlayer)
                        player.update_node(node)
                    elif (
                        node.availability is Availability.ONLINE
                        and self.mass.players.wants_protocol(identifier)
                    ):
                        await self.mass.players.register(UmaPlayer(self, node))
                except Exception:
                    # A failed attachment must not stop updates for other rooms.
                    self.logger.exception("Could not update Uma speaker %s", identifier)

    async def resolve_image(self, path: str) -> bytes | None:
        """Resolve only a current publisher's cover. MA caches the bytes by path."""
        for node in self.client.nodes():
            if not (cover := inline_cover(node)) or cover.path != path:
                continue
            try:
                data = await self.client.fetch_artwork(
                    node.node_id, cover.source, cover.artwork
                )
            except UmaError, OSError, ValueError:
                return None
            if inline_cover(self.client.get_node(node.node_id)) == cover:
                return data
            break
        return None

    def _paired_ids(self) -> set[int]:
        return {member for pair in self._pairs.values() for member in pair.reserved}

    def _save_pairs(self) -> None:
        # Keep the original channels outside the pair's protocol record. MA
        # deletes that record before telling us to release the two speakers.
        self._update_setup_data(
            "stereo_pairs", [json.dumps(asdict(pair)) for pair in self._pairs.values()]
        )

    def get_multi_channel_layouts(
        self,
    ) -> dict[ChannelLayout, tuple[SpeakerChannel, ...]]:
        return {ChannelLayout.STEREO: STEREO}

    def _candidates(self) -> dict[str, NodeSnapshot]:
        paired = self._paired_ids()
        return {
            p.protocol_id: node
            for p in self.protocols
            if isinstance(p, UmaPlayer)
            and p.node_id not in paired
            and (node := candidate(p))
        }

    def get_multi_channel_candidates(self) -> list[str]:
        return list(self._candidates())

    async def create_multi_channel_player(
        self, name: str, speakers: dict[str, SpeakerChannel]
    ) -> Player:
        """Assign channels and join before taking either standalone output away."""
        async with self._discovery_lock:
            if (
                not name.strip()
                or len(speakers) != 2
                or set(speakers.values()) != set(STEREO)
            ):
                raise InvalidDataError("Choose one left and one right Uma speaker")
            choices = self._candidates()
            if self.unloading or not speakers.keys() <= choices.keys():
                raise InvalidDataError(
                    "Choose two idle, online and ungrouped Uma speakers"
                )
            sides = {side: choices[key] for key, side in speakers.items()}
            left, right = (sides[side] for side in STEREO)
            assert left.settings and right.settings
            pair = StereoPair(
                f"uma_stereo_{uuid4().hex}",
                name.strip(),
                left.node_id,
                right.node_id,
                [left.settings.channel_selection, right.settings.channel_selection],
            )
            self._pairs[pair.identifier] = pair
            try:
                self._save_pairs()
            except Exception:
                del self._pairs[pair.identifier]
                raise
            try:
                await pair.connect(self.client)
                player = StereoPlayer(self, pair)
                await self.mass.players.register(player)
                if player.player is None:
                    raise PlayerCommandFailed("Could not attach the Uma stereo pair")
                for member in pair.members:
                    await self.mass.players.remove_protocol(protocol_id(member))
                return player.player
            except BaseException:
                # Restore on cancellation as well. If a speaker went offline,
                # discovery finishes its release once it comes back.
                try:
                    await self.mass.players.remove_protocol(pair.identifier)
                finally:
                    await self._release_pair(pair)
                    self.schedule_discovery()
                raise

    async def add_multi_channel_speaker(
        self, protocol_id: str, speaker: str, channel: SpeakerChannel
    ) -> None:
        raise UnsupportedFeaturedException("Uma stereo pairs have exactly two speakers")

    async def remove_multi_channel_speaker(self, protocol_id: str, number: int) -> None:
        raise UnsupportedFeaturedException(
            "Remove the Uma stereo pair to separate the speakers"
        )

    async def _release_pair(self, pair: StereoPair) -> None:
        reserved = pair.reserved
        try:
            if await pair.release(self.client):
                del self._pairs[pair.identifier]
        except Exception:
            self.logger.exception("Could not restore a speaker of %s", pair.name)
            self._retry_pair(pair)
        if reserved != pair.reserved:
            self._save_pairs()

    def _retry_pair(self, pair: StereoPair) -> None:
        # A failed command can take seconds. Do not retry on every unrelated
        # speaker update while holding the provider's discovery lock.
        self._retry_after[pair.identifier] = time.monotonic() + 5
        self.schedule_discovery()

    async def on_protocol_removed(self, protocol_id: str) -> None:
        """Also called when the deleted stereo player was disabled."""
        if protocol_id in self._pairs:
            self._retry_after.pop(protocol_id, None)
            await self.discover_players()

    async def _discover_pair(self, pair: StereoPair) -> None:
        identifier = pair.identifier
        if self.mass.config.get_protocol_record(identifier) is None:
            await self._release_pair(pair)
            return
        if not self.mass.players.wants_protocol(identifier):
            return
        player = self.get_protocol(identifier)
        if player is None:
            player = StereoPlayer(self, pair)
            await self.mass.players.register(player)
            # Finish a creation interrupted just after registering the pair.
            for member in pair.members:
                if self.mass.config.get_protocol_record(protocol_id(member)):
                    await self.mass.players.remove_protocol(protocol_id(member))
        assert isinstance(player, StereoPlayer)
        player.update_node(pair.snapshot(self.client))
        if not player.available and pair.can_connect(self.client):
            await pair.connect(self.client)
            player.update_node(pair.snapshot(self.client))

    async def unload(self, is_removed: bool = False) -> None:
        """Stop discovery after MA has detached the individual protocols."""
        if self._watch_task:
            self._watch_task.cancel()
            await asyncio.gather(self._watch_task, return_exceptions=True)
        if is_removed:
            for pair in self._pairs.values():
                try:
                    if not await pair.release(self.client):
                        self.logger.warning(
                            "Offline speakers of %s need manual unpairing", pair.name
                        )
                except Exception:
                    self.logger.exception(
                        "Could not unpair %s on provider removal", pair.name
                    )
        await self._resources.aclose()
