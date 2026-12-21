"""Lifecycle and hardware changes for Music Assistant's stereo player."""

from dataclasses import replace
from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, create_autospec, patch

from music_assistant.models.setup_flow import SetupFlowError
from music_assistant_models.config_entries import ProviderConfig
from music_assistant_models.enums import (
    ChannelLayout,
    PlayerFeature,
    PlayerType,
    ProviderFeature,
    SpeakerChannel,
)
from music_assistant_models.errors import (
    ActionUnavailable,
    InvalidDataError,
    PlayerCommandFailed,
    PlayerUnavailableError,
    UnsupportedFeaturedException,
)
from music_assistant_models.player import PlayerMedia
from music_assistant_models.provider import ProviderManifest

import uma
from uma.player import UmaPlayer, protocol_id
from uma.py_uma import (
    Availability,
    ChannelSelection,
    Endpoint,
    GroupMember,
    NodeSettings,
    NodeSnapshot,
    NowPlaying,
    PlaybackState,
    Role,
    Source,
    SourceCapability,
    SourceKind,
    UmaClient,
    Volume,
)
from uma.stereo import StereoPlayer

LEFT, RIGHT = 0x020000000001, 0x020000000002
MEMBERS = {
    protocol_id(RIGHT): SpeakerChannel.FRONT_RIGHT,
    protocol_id(LEFT): SpeakerChannel.FRONT_LEFT,
}
MONO = NodeSettings(channel_selection=ChannelSelection.MONO)


class TestStereo(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.nodes = {
            member: NodeSnapshot(
                member,
                name=name,
                endpoint=Endpoint("192.0.2.1", audio_port=4010),
                availability=Availability.ONLINE,
                role=Role.STANDALONE,
                volume=Volume(0.25, False),
                settings=MONO,
            )
            for member, name in [(LEFT, "Window"), (RIGHT, "Door")]
        }
        self.records = {}
        self.protocols: dict[str, UmaPlayer] = {}

        async def register(p):
            self.protocols[p.protocol_id] = p
            self.records[p.protocol_id] = {"provider": "uma"}
            p.set_player(Mock(attached_protocols=self.protocols))

        async def remove(key):
            self.protocols.pop(key, None)
            self.records.pop(key, None)

        self.mass = Mock(server_id="aabbccddeeff12348877665544332211")
        self.mass.config.get_protocol_record = self.records.get
        self.mass.players = Mock(
            register=AsyncMock(side_effect=register),
            remove_protocol=AsyncMock(side_effect=remove),
            get_protocol=self.protocols.get,
            iter_protocols=lambda _: self.protocols.values(),
        )
        self.manifest = await ProviderManifest.parse(
            str(Path(uma.__file__).parent / "manifest.json")
        )
        self.config = ProviderConfig(
            values={}, type=self.manifest.type, domain="uma", instance_id="uma"
        )
        self.client = create_autospec(UmaClient, instance=True)
        self.client.__aenter__.return_value = self.client
        self.client.get_node.side_effect = self.nodes.get
        self.client.nodes.side_effect = lambda: tuple(self.nodes.values())
        self.client.active_source.return_value = None
        self.client.set_settings.side_effect = lambda member, settings: self._update(
            member, settings=settings
        )
        self.client.join.side_effect = self._join
        self.client.leave.side_effect = self._leave
        self.client.set_volume.side_effect = self._volume
        await self._load()

    async def _load(self):
        self.protocols.clear()
        self.provider = await uma.setup(self.mass, self.manifest, self.config)
        with patch("uma.provider.UmaClient", return_value=self.client):
            await self.provider.handle_async_init()
        self.addAsyncCleanup(self.provider.unload)
        await self.provider.discover_players()

    def _update(self, member, **changes):
        self.nodes[member] = replace(self.nodes[member], **changes)
        return self.nodes[member]

    def _join(self, member, leader):
        self._update(leader, role=Role.LEADER, members=(GroupMember(member),))
        self._update(
            member, role=Role.FOLLOWER, leader_id=leader, subscribed_to_leader=True
        )

    def _leave(self, member):
        self._update(LEFT, role=Role.STANDALONE, members=())
        self._update(
            member, role=Role.STANDALONE, leader_id=None, subscribed_to_leader=False
        )

    def _volume(self, member, *, level, muted):
        volume = self.nodes[member].volume
        return self._update(
            member,
            volume=Volume(
                level if level is not None else volume.level,
                muted if muted is not None else volume.muted,
            ),
        )

    async def _create(self) -> StereoPlayer:
        player = await self.provider.create_multi_channel_player("Lounge", MEMBERS)
        (pair,) = self.protocols.values()
        self.assertIsInstance(pair, StereoPlayer)
        self.assertIs(pair.player, player)
        return pair

    async def _remove(self, pair):
        await self.mass.players.remove_protocol(pair.protocol_id)
        await self.provider.on_protocol_removed(pair.protocol_id)

    async def test_stereo_as_one_output(self):
        self.assertTrue(
            self.provider.supports_feature(ProviderFeature.CREATE_MULTI_CHANNEL_PLAYER)
        )
        self.assertEqual(
            self.provider.get_multi_channel_layouts(),
            {
                ChannelLayout.STEREO: (
                    SpeakerChannel.FRONT_LEFT,
                    SpeakerChannel.FRONT_RIGHT,
                )
            },
        )
        self.assertCountEqual(self.provider.get_multi_channel_candidates(), MEMBERS)
        pair = await self._create()
        self.client.join.assert_awaited_once_with(RIGHT, LEFT)
        self.assertEqual(
            self.nodes[LEFT].settings.channel_selection, ChannelSelection.LEFT
        )
        self.assertEqual(
            self.nodes[RIGHT].settings.channel_selection, ChannelSelection.RIGHT
        )
        self.assertEqual(pair.type, PlayerType.MULTI_CHANNEL)
        self.assertEqual(pair.channel_layout, ChannelLayout.STEREO)
        self.assertEqual(pair.name, "Lounge")
        config = {entry.key: entry for entry in await pair.get_config_entries()}
        self.assertEqual(config["speaker_1_display_name"].default_value, "Window")
        self.assertEqual(config["speaker_2_state"].default_value, "online")
        self.assertEqual(
            config["speaker_2_channel_setting"].default_value, "front_right"
        )
        self.assertFalse(pair.device_info.identifiers)
        self.assertTrue(pair.grouping_locked)
        self.assertFalse(pair.group_members)
        self.assertNotIn(PlayerFeature.PLAY_ANNOUNCEMENT, pair.supported_features)
        self.assertFalse(self.provider.get_multi_channel_candidates())
        with self.assertRaises(UnsupportedFeaturedException):
            await self.provider.remove_multi_channel_speaker(pair.protocol_id, 2)

        await pair.volume_set(30)
        await pair.volume_mute(True)
        self.assertEqual(pair.volume_level, 30)
        self.assertTrue(pair.volume_muted)
        for node in self.nodes.values():
            self.assertEqual(node.volume, Volume(0.30, True))
        self._update(RIGHT, volume=Volume(0.40, False))
        await self.provider.discover_players()
        self.assertEqual(pair.volume_level, 40)
        self.assertFalse(pair.volume_muted)
        await self._remove(pair)
        self.assertCountEqual(self.protocols, MEMBERS)
        self.assertEqual(self.nodes[LEFT].settings, MONO)
        self.assertEqual(self.nodes[RIGHT].settings, MONO)
        self.client.leave.assert_awaited_once_with(RIGHT)

    async def test_pair_has_no_controls_targeting_only_the_left_speaker(self):
        pair = await self._create()
        self.assertNotIn(PlayerFeature.OPTIONS, pair.supported_features)
        self.assertFalse(pair.options)
        self.assertFalse(pair.setup_flow_available)
        entries = await pair.get_config_entries()
        self.assertFalse(any(entry.key.startswith("uma_") for entry in entries))
        self.assertTrue(any(entry.value == "stereo" for entry in entries))
        with self.assertRaises(ActionUnavailable):
            await pair.handle_config_action("uma_pairing_open")
        with self.assertRaises(SetupFlowError):
            await pair.run_setup_flow(Mock())
        for key in ("channel_selection", "priority_3", "group_input"):
            with self.assertRaises(PlayerCommandFailed):
                await pair.set_option(key, "mono")
        self.assertEqual(self.client.set_settings.await_count, 2)
        self._update(RIGHT, availability=Availability.OFFLINE)
        await self.provider.discover_players()
        self._update(RIGHT, availability=Availability.ONLINE)
        await self.provider.discover_players()
        self.assertTrue(pair.available)
        self.assertIsNone(pair._version_task)
        self.assertFalse(pair.options)

    async def test_right_input_belongs_to_the_pair(self):
        pair = await self._create()
        source = Source(2, "usb", SourceKind.OTHER, 5, True, SourceCapability(0))
        self._update(RIGHT, sources=(source,), selected_source_id=2)
        self._update(LEFT, publisher_id=RIGHT, publisher_source=2, playing=True)
        await self.provider.discover_players()
        (active,) = pair.source_list
        self.assertEqual(pair.active_source, active.id)
        self.assertTrue(active.is_input)
        self.assertIsNone(active.owner_player_id)

    async def test_validate_current_state_before_changing_speakers(self):
        with self.assertRaises(InvalidDataError):
            await self.provider.create_multi_channel_player(
                "Lounge", dict.fromkeys(MEMBERS, SpeakerChannel.FRONT_LEFT)
            )
        for change in (
            {"availability": Availability.OFFLINE},
            {"role": Role.FOLLOWER, "leader_id": 3},
            {"settings": NodeSettings()},
            {"playing": True},
            {"playing": False, "now_playing": NowPlaying(PlaybackState.PAUSED)},
        ):
            original = self.nodes[RIGHT]
            self._update(RIGHT, **change)
            with self.assertRaises(InvalidDataError):
                await self._create()
            self.nodes[RIGHT] = original
        self.client.set_settings.assert_not_awaited()
        self.mass.players.remove_protocol.assert_not_awaited()

    async def test_failed_join_restores_original_assignments(self):
        original = NodeSettings(channel_selection=ChannelSelection.RIGHT)
        self._update(LEFT, settings=original)

        def fail(member, leader):
            self._join(member, leader)
            raise OSError("lost response")

        self.client.join.side_effect = fail
        with self.assertRaisesRegex(PlayerCommandFailed, "lost response"):
            await self._create()
        self.assertEqual(self.nodes[LEFT].settings, original)
        self.assertEqual(self.nodes[RIGHT].settings, MONO)
        self.client.leave.assert_awaited_once_with(RIGHT)
        self.assertCountEqual(self.protocols, MEMBERS)
        self.assertEqual(self.config.setup_data["stereo_pairs"], [])

    async def test_reload_and_recover_without_stealing_a_speaker(self):
        pair = await self._create()
        self._update(RIGHT, availability=Availability.OFFLINE)
        await self._load()
        self.assertEqual(list(self.protocols), [pair.protocol_id])
        pair = self.protocols[pair.protocol_id]
        self.assertFalse(pair.available)
        with self.assertRaises(PlayerUnavailableError):
            await pair.play_media(PlayerMedia(uri="test"))
        self._update(RIGHT, availability=Availability.ONLINE, leader_id=3)
        await self.provider.discover_players()
        self.client.join.assert_awaited_once()
        self.assertFalse(pair.available)
        self._leave(RIGHT)
        self._update(LEFT, settings=MONO)
        await self.provider.discover_players()
        self.assertTrue(pair.available)
        self.assertEqual(self.client.join.await_count, 2)
        self.assertEqual(
            self.nodes[LEFT].settings.channel_selection, ChannelSelection.LEFT
        )

    async def test_finish_unpair_when_missing_speaker_returns(self):
        pair = await self._create()
        self._update(RIGHT, availability=Availability.OFFLINE)
        await self._remove(pair)
        self.assertEqual(list(self.protocols), [protocol_id(LEFT)])
        self.assertEqual(self.nodes[LEFT].settings, MONO)
        self._update(RIGHT, availability=Availability.ONLINE)
        await self._load()
        self.assertCountEqual(self.protocols, MEMBERS)
        self.assertEqual(self.nodes[RIGHT].settings, MONO)
        self.client.leave.assert_awaited_once_with(RIGHT)

    async def test_release_respects_external_changes(self):
        pair = await self._create()
        changed = NodeSettings(channel_selection=ChannelSelection.LEFT)
        self._update(RIGHT, leader_id=3, settings=changed)
        await self._remove(pair)
        self.client.leave.assert_not_awaited()
        self.assertEqual(self.nodes[RIGHT].settings, changed)

    async def test_failed_release_does_not_block_the_other_speaker(self):
        pair = await self._create()
        restore = self.client.set_settings.side_effect

        def fail_left(member, settings):
            if member == LEFT:
                raise OSError("lost response")
            return restore(member, settings)

        self.client.set_settings.side_effect = fail_left
        with self.assertLogs(self.provider.logger, level="ERROR"):
            await self._remove(pair)
        self.assertEqual(list(self.protocols), [protocol_id(RIGHT)])
        self.assertEqual(self.nodes[RIGHT].settings, MONO)
        self.assertEqual(self.nodes[RIGHT].role, Role.STANDALONE)
        self.client.set_settings.reset_mock()
        await self.provider.discover_players()
        self.client.set_settings.assert_not_awaited()
        self.client.set_settings.side_effect = restore
        await self._load()
        self.client.set_settings.assert_awaited_once_with(LEFT, MONO)
        self.assertCountEqual(self.protocols, MEMBERS)
        self.assertEqual(self.config.setup_data["stereo_pairs"], [])

    async def test_release_when_old_leader_cannot_confirm_leave(self):
        pair = await self._create()
        self._update(LEFT, availability=Availability.OFFLINE)

        def timeout(member):
            self._leave(member)
            raise TimeoutError("leader offline")

        self.client.leave.side_effect = timeout
        await self._remove(pair)
        self.assertEqual(list(self.protocols), [protocol_id(RIGHT)])
        self.assertEqual(self.nodes[RIGHT].settings, MONO)
        self._update(LEFT, availability=Availability.ONLINE)
        await self.provider.discover_players()
        self.assertCountEqual(self.protocols, MEMBERS)
        self.assertEqual(self.nodes[LEFT].settings, MONO)
        self.client.leave.assert_awaited_once_with(RIGHT)

    async def test_disabled_pair_is_reserved_until_removal(self):
        pair = await self._create()
        self.mass.players.wants_protocol.side_effect = lambda key: (
            key != pair.protocol_id
        )
        await self._load()
        self.assertFalse(self.protocols)
        self.client.leave.assert_not_awaited()
        await self._remove(pair)
        self.assertCountEqual(self.protocols, MEMBERS)

    async def test_unattached_pair_rolls_back_without_removing_individuals(self):
        self.mass.players.register.side_effect = None
        with self.assertRaises(PlayerCommandFailed):
            await self._create()
        self.assertCountEqual(self.protocols, MEMBERS)
        self.assertEqual(self.nodes[LEFT].settings, MONO)
        self.assertEqual(self.nodes[RIGHT].settings, MONO)
        self.client.leave.assert_awaited_once_with(RIGHT)
