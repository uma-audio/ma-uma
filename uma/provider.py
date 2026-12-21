"""Discover Uma speakers and share their control connection."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack, aclosing
from typing import TYPE_CHECKING, cast
from uuid import UUID

from music_assistant.constants import CONF_ENTRY_MANUAL_DISCOVERY_IPS
from music_assistant.models.player_provider import PlayerProvider

from .artwork import inline_cover
from .group_inputs import Watch, watch_inputs
from .player import UmaPlayer, protocol_id
from .py_uma import Availability, Endpoint, Role, UmaClient, UmaError

if TYPE_CHECKING:
    from music_assistant_models.config_entries import ConfigEntry


class UmaProvider(PlayerProvider):
    """Own a single Uma client for discovery, control and playback."""

    _watch_task: asyncio.Task[None] | None = None

    async def get_config_entries(self) -> tuple[ConfigEntry, ...]:
        """Allow manual discovery across networks without multicast."""
        return (CONF_ENTRY_MANUAL_DISCOVERY_IPS,)

    async def handle_async_init(self) -> None:
        """Start the shared client with the server's persistent identity."""
        self._resources = AsyncExitStack()
        self._discovery_lock = asyncio.Lock()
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
            nodes = self.client.nodes()
            bonded_leaders = {
                node.node_id: node
                for node in nodes
                if node.role is Role.LEADER
                and node.single_speaker
                and node.availability is Availability.ONLINE
            }
            # A member's last report can still say standalone when its leader bonds.
            bonded_members = {
                member.node_id
                for leader in bonded_leaders.values()
                for member in leader.members or ()
            }
            for node in nodes:
                identifier = protocol_id(node.node_id)
                try:
                    player = self.get_protocol(identifier)
                    if node.node_id in bonded_members or (
                        node.role is Role.FOLLOWER
                        and (node.single_speaker or node.leader_id in bonded_leaders)
                    ):
                        # Detach their outputs but keep their MA settings and queues.
                        if player:
                            await self.mass.players.unregister(identifier)
                    elif player:
                        # Keep media handles across temporary disconnections.
                        assert isinstance(player, UmaPlayer)
                        player.update_node(node)
                    elif (
                        node.availability is Availability.ONLINE
                        and node.role is not None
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

    async def unload(self, is_removed: bool = False) -> None:
        """Stop discovery after MA has detached the individual protocols."""
        if self._watch_task:
            self._watch_task.cancel()
            await asyncio.gather(self._watch_task, return_exceptions=True)
        await self._resources.aclose()
