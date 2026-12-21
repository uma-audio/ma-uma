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
from uma import py_uma
from uma.player import UmaPlayer, protocol_id
from uma.py_uma import Availability, Endpoint, NodeSnapshot, Role, UmaClient

SPEAKER = NodeSnapshot(
    node_id=0xABC,
    name="Kitchen",
    endpoint=Endpoint("192.0.2.1", audio_port=4010),
    availability=Availability.ONLINE,
    role=Role.STANDALONE,
    single_speaker=False,
)


class TestUma(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.protocols: dict[str, UmaPlayer] = {}

        async def register(player: UmaPlayer) -> None:
            await asyncio.sleep(0)  # allow overlapping discovery requests
            self.protocols[player.protocol_id] = player

        self.players = Mock(
            register=AsyncMock(side_effect=register),
            unregister=AsyncMock(side_effect=self.protocols.pop),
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

    async def test_single_speaker_discovery_and_release(self) -> None:
        leader = replace(
            SPEAKER,
            role=Role.LEADER,
            members=(py_uma.GroupMember(2), py_uma.GroupMember(3)),
            single_speaker=False,
        )
        follower = replace(
            SPEAKER,
            node_id=2,
            role=Role.FOLLOWER,
            leader_id=leader.node_id,
            subscribed_to_leader=True,
            single_speaker=False,
        )
        sub = replace(follower, node_id=3, single_speaker=True)
        # A subscription grant can arrive before the first state packet.
        self.client.nodes.return_value = (leader, follower, replace(sub, role=None))
        await self.provider.discover_players()
        player = self.protocols[protocol_id(leader.node_id)]
        self.assertEqual(len(self.protocols), 2)

        bonded = replace(leader, single_speaker=True)
        self.client.nodes.return_value = (follower, sub, bonded)
        await self.provider.discover_players()
        self.assertEqual(self.protocols, {player.protocol_id: player})
        self.players.unregister.assert_awaited_once_with(protocol_id(2))
        self.players.remove_protocol.assert_not_called()
        self.assertEqual(player.group_members, [])
        self.assertTrue(player.grouping_locked)

        waiting = replace(follower, single_speaker=True, subscribed_to_leader=False)
        self.client.nodes.return_value = (
            waiting,
            sub,
            replace(bonded, availability=Availability.OFFLINE),
        )
        await self.provider.discover_players()
        self.assertFalse(player.available)
        self.assertEqual(len(self.protocols), 1)

        self.client.nodes.return_value = (
            leader,
            follower,
            replace(sub, single_speaker=False),
        )
        await self.provider.discover_players()
        self.assertIs(self.protocols[player.protocol_id], player)
        self.assertTrue(player.available)
        self.assertFalse(player.grouping_locked)
        self.assertEqual(set(player.group_members), set(self.protocols))
        self.assertEqual(self.protocols[protocol_id(2)].synced_to, player.protocol_id)
        self.assertEqual(len(self.protocols), 3)

    async def test_bonded_leader_hides_member_still_reporting_standalone(self) -> None:
        member = replace(SPEAKER, node_id=2, single_speaker=False)
        self.client.nodes.return_value = (member, SPEAKER)
        await self.provider.discover_players()
        leader = replace(
            SPEAKER,
            role=Role.LEADER,
            single_speaker=True,
            members=(py_uma.GroupMember(member.node_id),),
        )
        self.client.nodes.return_value = (member, leader)
        await self.provider.discover_players()
        await self.provider.discover_players()
        self.assertEqual(list(self.protocols), [protocol_id(leader.node_id)])
        self.players.unregister.assert_awaited_once_with(protocol_id(member.node_id))
        self.players.remove_protocol.assert_not_called()
        self.client.nodes.return_value = (member, SPEAKER)
        await self.provider.discover_players()
        self.assertTrue(self.protocols[protocol_id(member.node_id)].available)

    async def test_orphan_stays_hidden_until_locally_released(self) -> None:
        orphan = replace(
            SPEAKER,
            role=Role.FOLLOWER,
            single_speaker=True,
            subscribed_to_leader=False,
            leader_id=42,
        )
        self.client.nodes.return_value = (orphan,)
        await self.provider.discover_players()
        self.players.register.assert_not_awaited()
        self.client.nodes.return_value = (replace(SPEAKER, single_speaker=False),)
        await self.provider.discover_players()
        self.assertTrue(self.protocols[protocol_id(SPEAKER.node_id)].available)
        self.client.leave.assert_not_called()

    async def test_bluetooth_artwork_follows_the_publisher(self) -> None:
        art = py_uma.Artwork(42, size=6, content_type="image/jpeg")
        track = py_uma.NowPlaying(
            py_uma.PlaybackState.PLAYING, source_id=2, title="Song"
        )
        bluetooth = py_uma.Source(
            2,
            "bluetooth",
            py_uma.SourceKind.BLUETOOTH,
            10,
            True,
            py_uma.SourceCapability.PLAY
            | py_uma.SourceCapability.PAUSE
            | py_uma.SourceCapability.ARTWORK,
            latency_ms=500,
        )
        leader = replace(
            SPEAKER,
            role=Role.LEADER,
            publisher_id=2,
            publisher_source=2,
            publisher_instance=9,
            now_playing=track,
        )
        publisher = replace(
            leader,
            node_id=2,
            role=Role.FOLLOWER,
            leader_id=leader.node_id,
            sources=(bluetooth,),
            now_playing=replace(track, artwork=art),
        )
        self.mass.metadata = Mock()
        self.mass.metadata.get_image_url.side_effect = lambda image: (
            f"http://ma/{image.path}"
        )
        self.client.active_source.return_value = bluetooth
        self.client.get_node.return_value = publisher
        self.client.nodes.return_value = (leader, publisher)
        await self.provider.discover_players()
        player = self.protocols[protocol_id(leader.node_id)]
        owner = self.protocols[protocol_id(2)]
        self.assertEqual(player.source_list[0].owner_player_id, owner.protocol_id)
        self.assertEqual(player.current_media.image_url, owner.current_media.image_url)
        image = self.mass.metadata.get_image_url.call_args.args[0]
        self.assertFalse(image.remotely_accessible)
        self.assertEqual(image.provider, self.provider.instance_id)
        self.client.fetch_artwork.assert_not_awaited()
        self.assertIsNone(await self.provider.resolve_image("unknown"))
        self.client.fetch_artwork.return_value = b"cover!"
        self.assertEqual(await self.provider.resolve_image(image.path), b"cover!")
        self.client.fetch_artwork.assert_awaited_once_with(2, 2, art)

        # A publisher can replace its cover without the leader sending new state.
        new = replace(
            publisher, now_playing=replace(track, artwork=replace(art, revision=43))
        )
        self.client.get_node.return_value = new
        self.assertIsNone(await self.provider.resolve_image(image.path))
        self.client.nodes.return_value = (leader, new)
        await self.provider.discover_players()
        self.assertNotEqual(player.current_media.image_url, f"http://ma/{image.path}")
        self.assertEqual(player.current_media.image_url, owner.current_media.image_url)
        updated = self.mass.metadata.get_image_url.call_args.args[0]
        self.client.fetch_artwork.side_effect = py_uma.NodeUnavailable(2)
        self.assertIsNone(await self.provider.resolve_image(updated.path))
        self.client.get_node.return_value = replace(new, publisher_instance=10)
        player.update_node(leader)
        self.assertIsNone(player.current_media.image_url)

    async def test_failed_registration_does_not_block_other_rooms(self) -> None:
        other = replace(SPEAKER, node_id=42)
        self.client.nodes.return_value = (SPEAKER, other)
        self.players.register.side_effect = [RuntimeError("attach failed"), None]
        with self.assertLogs(self.provider.logger, level="ERROR"):
            await self.provider.discover_players()
        self.assertEqual(self.players.register.await_count, 2)
        self.assertEqual(self.players.register.await_args.args[0].node, other)
