"""Exercise discovery with real Music Assistant and Uma models, without a LAN."""

import asyncio
from dataclasses import replace
from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, create_autospec, patch, sentinel

from music_assistant.constants import CONF_ENTRY_MANUAL_DISCOVERY_IPS
from music_assistant.mass import MusicAssistant
from music_assistant.models.player_provider import PlayerProvider
from music_assistant_models.config_entries import ProviderConfig
from music_assistant_models.enums import ProviderFeature, ProviderType
from music_assistant_models.provider import ProviderManifest

import uma
from uma.player import UmaPlayer, protocol_id
from uma.py_uma import Availability, Endpoint, NodeSnapshot, Role, UmaClient

SPEAKER = NodeSnapshot(
    node_id=0xABC,
    name="Kitchen",
    endpoint=Endpoint("192.0.2.1", audio_port=4010),
    availability=Availability.ONLINE,
    role=Role.STANDALONE,
)


class TestUma(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.protocols: dict[str, UmaPlayer] = {}

        async def register(player: UmaPlayer) -> None:
            await asyncio.sleep(0)  # allow overlapping discovery requests
            self.protocols[player.protocol_id] = player

        self.players = Mock(
            register=AsyncMock(side_effect=register),
            get_protocol=self.protocols.get,
        )
        self.players.wants_protocol.return_value = True
        self.mass = Mock(
            spec=MusicAssistant,
            cache=Mock(),
            config=Mock(),
            discovery=Mock(aiozc=sentinel.zeroconf),
            players=self.players,
            create_task=asyncio.create_task,
            server_id="aabbccddeeff12348877665544332211",
        )
        folder = Path(uma.__file__).parent
        manifest = await ProviderManifest.parse(str(folder / "manifest.json"))
        config = ProviderConfig.parse(
            (CONF_ENTRY_MANUAL_DISCOVERY_IPS,),
            {
                "type": manifest.type,
                "domain": manifest.domain,
                "instance_id": "uma",
                "values": {CONF_ENTRY_MANUAL_DISCOVERY_IPS.key: ["192.0.2.1"]},
            },
        )
        self.provider = await uma.setup(self.mass, manifest, config)
        self.client = create_autospec(UmaClient, instance=True)
        self.client.__aenter__.return_value = self.client
        with patch("uma.provider.UmaClient", return_value=self.client) as factory:
            await self.provider.handle_async_init()
        self.factory = factory
        self.addAsyncCleanup(self.provider.unload)

    async def test_setup(self) -> None:
        self.assertIsInstance(self.provider, PlayerProvider)
        self.assertEqual(self.provider.type, ProviderType.PLAYER)
        self.assertEqual(self.provider.domain, "uma")
        self.assertTrue(self.provider.supports_feature(ProviderFeature.SYNC_PLAYERS))
        self.assertIn(
            CONF_ENTRY_MANUAL_DISCOVERY_IPS, await self.provider.get_config_entries()
        )
        self.factory.assert_called_once_with(
            installation_id=0x8877665544332211,
            zeroconf=sentinel.zeroconf,
            endpoints=[SPEAKER.endpoint],
        )
        self.client.__aenter__.assert_awaited_once()

    async def test_rediscovery_and_reconnect(self) -> None:
        self.client.nodes.return_value = (SPEAKER,)
        self.players.wants_protocol.return_value = False
        await self.provider.discover_players()
        self.players.register.assert_not_awaited()

        self.players.wants_protocol.return_value = True
        await asyncio.gather(
            self.provider.discover_players(), self.provider.discover_players()
        )
        player = self.protocols[protocol_id(SPEAKER.node_id)]
        self.assertIsInstance(player, UmaPlayer)
        self.assertTrue(player.available)

        offline = replace(SPEAKER, availability=Availability.OFFLINE)
        self.client.nodes.return_value = (offline, replace(offline, node_id=42))
        await self.provider.discover_players()
        self.assertFalse(player.available)

        moved = replace(SPEAKER, endpoint=Endpoint("192.0.2.4"), name="Living room")
        self.client.nodes.return_value = (moved,)
        await self.provider.discover_players()
        self.assertTrue(player.available)
        self.assertEqual(player.node, moved)
        self.players.register.assert_awaited_once_with(player)

    async def test_live_updates_and_shutdown(self) -> None:
        processed = asyncio.Event()
        stopped = asyncio.Event()

        async def updates():
            try:
                self.client.nodes.return_value = (SPEAKER,)
                yield (SPEAKER,)
                processed.set()
                await asyncio.Future()
            finally:
                stopped.set()

        self.client.watch_nodes.side_effect = updates
        await self.provider.loaded_in_mass()
        await asyncio.wait_for(processed.wait(), timeout=1)
        self.players.register.assert_awaited_once()
        await self.provider.unload()
        self.assertTrue(stopped.is_set())
        self.client.__aexit__.assert_awaited_once()

    async def test_failed_registration_does_not_block_other_rooms(self) -> None:
        other = replace(SPEAKER, node_id=42)
        self.client.nodes.return_value = (SPEAKER, other)
        self.players.register.side_effect = [RuntimeError("attach failed"), None]
        with self.assertLogs(self.provider.logger, level="ERROR"):
            await self.provider.discover_players()
        self.assertEqual(self.players.register.await_count, 2)
        self.assertEqual(self.players.register.await_args.args[0].node, other)
