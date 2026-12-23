"""Music Assistant protocol state and native Uma commands."""

import asyncio
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, call

from music_assistant.constants import CONF_ENABLE_ICY_METADATA, CONF_OUTPUT_CHANNELS
from music_assistant.models.player_protocol import Delivery
from music_assistant_models.enums import ContentType, PlaybackState, PlayerFeature
from music_assistant_models.errors import PlayerCommandFailed, PlayerUnavailableError
from music_assistant_models.player import PlayerMedia

from uma import py_uma
from uma.artwork import inline_cover
from uma.player import UmaPlayer, protocol_id

KITCHEN = py_uma.NodeSnapshot(
    0x020000000001,
    name="Kitchen",
    endpoint=py_uma.Endpoint("192.0.2.1", audio_port=4010),
    availability=py_uma.Availability.ONLINE,
    role=py_uma.Role.STANDALONE,
    single_speaker=False,
    publisher_id=0x020000000001,
    publisher_instance=42,
    volume=py_uma.Volume(0.5, False),
)
HALL = replace(
    KITCHEN,
    node_id=2,
    name="Hall",
    endpoint=py_uma.Endpoint("192.0.2.2"),
    publisher_id=2,
)
LEADER = replace(
    KITCHEN, role=py_uma.Role.LEADER, members=(py_uma.GroupMember(HALL.node_id),)
)
FOLLOWER = replace(
    HALL,
    role=py_uma.Role.FOLLOWER,
    leader_id=KITCHEN.node_id,
    subscribed_to_leader=True,
)
BLUETOOTH = py_uma.Source(
    2,
    "bluetooth",
    py_uma.SourceKind.BLUETOOTH,
    10,
    True,
    py_uma.SourceCapability.PLAY
    | py_uma.SourceCapability.PAUSE
    | py_uma.SourceCapability.NEXT
    | py_uma.SourceCapability.PREVIOUS,
    latency_ms=500,
)


class TestUmaPlayer(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.client = Mock(spec=py_uma.UmaClient)
        self.client.active_source.return_value = None
        self.provider = Mock(instance_id="uma", client=self.client)
        self.provider.mass.streams.resolve_stream_url = AsyncMock(
            return_value="http://ma/audio.flac"
        )
        self.kitchen = UmaPlayer(self.provider, KITCHEN)
        self.hall = UmaPlayer(self.provider, HALL)
        self.provider.get_protocol.side_effect = {
            player.protocol_id: player for player in (self.kitchen, self.hall)
        }.get

    async def test_device_and_stream_settings(self) -> None:
        player = self.kitchen
        self.client.speaker_info.return_value = py_uma.SpeakerInfo(
            player.node_id, "Uma Audio", "Uma One", (), (), 1
        )

        async def samples(node_id):
            yield Mock(values={"main_firmware_revision": "a1"})
            yield Mock(
                values={
                    "main_firmware_revision": "a1",
                    "audio_firmware_revision": "b2",
                }
            )

        self.client.watch_speaker.side_effect = samples
        await player.on_attach(Mock())
        await asyncio.sleep(0)
        self.assertEqual(player.device_info.software_version, "ESP32 a1, STM32 b2")
        self.assertEqual(player.protocol_id, "uma_0000020000000001")
        self.assertEqual(player.device_info.mac_address, "02:00:00:00:00:01")
        self.assertEqual(player.device_info.model, "Uma One")
        player.update_node(replace(KITCHEN, name="Room", endpoint=HALL.endpoint))
        self.assertEqual(player.protocol_id, protocol_id(KITCHEN.node_id))
        self.assertEqual(player.name, "Room")
        self.assertEqual(player.device_info.ip_address, HALL.endpoint.host)
        self.assertNotIn(PlayerFeature.SEEK, player.supported_features)
        self.assertIn(PlayerFeature.PLAY_ANNOUNCEMENT, player.supported_features)
        self.assertEqual(player.output_codec, ContentType.FLAC)
        self.assertEqual(player.get_supported_sample_rates(), [(48000, 16)])
        self.assertEqual(player.deliveries_for(ContentType.FLAC), (Delivery.STREAM,))
        entries = {item.key: item for item in await player.get_config_entries()}
        self.assertEqual(entries[CONF_OUTPUT_CHANNELS].value, "stereo")
        self.assertTrue(entries[CONF_OUTPUT_CHANNELS].hidden)
        self.assertEqual(entries[CONF_ENABLE_ICY_METADATA].value, "disabled")
        self.assertEqual(entries[CONF_ENABLE_ICY_METADATA].default_value, "disabled")
        self.assertTrue(entries[CONF_ENABLE_ICY_METADATA].hidden)

    async def test_version_read_reconnect_and_detach(self) -> None:
        cancelled = asyncio.Event()

        async def stalled(node_id):
            try:
                yield Mock(values={"main_firmware_revision": "v1"})
                await asyncio.Future()
            finally:
                cancelled.set()

        player = self.kitchen
        self.client.watch_speaker.side_effect = stalled
        player.set_player(Mock())
        await player.on_attach(player.player)
        await asyncio.sleep(0)
        self.assertEqual(player.device_info.software_version, "ESP32 v1")
        player.update_node(replace(KITCHEN, availability=py_uma.Availability.OFFLINE))
        player.update_node(KITCHEN)
        await asyncio.wait_for(cancelled.wait(), timeout=1)
        self.assertEqual(self.client.watch_speaker.call_count, 2)
        cancelled.clear()
        await player.on_detach()
        self.assertTrue(cancelled.is_set())

    async def test_group_changes_and_individual_controls(self) -> None:
        nodes = {KITCHEN.node_id: KITCHEN, HALL.node_id: HALL}
        self.client.get_node.side_effect = nodes.get
        self.client.join.return_value = py_uma.GroupChange(FOLLOWER, LEADER)
        leader, member = self.kitchen, self.hall
        self.assertEqual(leader.can_group_with, {"uma"})
        await leader.set_members([leader.protocol_id, member.protocol_id])
        self.client.join.assert_awaited_once_with(member.node_id, leader.node_id)
        self.assertEqual(leader.group_members, [leader.protocol_id, member.protocol_id])
        self.assertEqual(member.synced_to, leader.protocol_id)
        self.assertEqual(member.group_members, [])

        self.client.set_volume.side_effect = [
            replace(FOLLOWER, volume=py_uma.Volume(0, False)),
            replace(FOLLOWER, volume=py_uma.Volume(0, True)),
        ]
        await member.volume_set(0)
        await member.volume_mute(True)
        self.assertEqual(
            self.client.set_volume.await_args_list,
            [call(member.node_id, level=0), call(member.node_id, muted=True)],
        )
        self.assertEqual(member.volume_level, 0)
        self.assertTrue(member.volume_muted)
        self.assertEqual(leader.volume_level, 50)
        nodes.update({LEADER.node_id: LEADER, FOLLOWER.node_id: FOLLOWER})
        self.client.leave.return_value = py_uma.GroupChange(HALL, KITCHEN)
        await leader.set_members(player_ids_to_remove=[member.protocol_id])
        self.client.leave.assert_awaited_once_with(member.node_id)
        self.assertIsNone(member.synced_to)
        self.assertEqual(leader.group_members, [])

    async def test_dissolve_external_group(self) -> None:
        self.hall.update_node(FOLLOWER)
        self.kitchen.update_node(LEADER)
        self.client.leave.return_value = py_uma.GroupChange(
            KITCHEN, former_member_ids=(HALL.node_id,)
        )
        self.client.get_node.side_effect = {
            LEADER.node_id: LEADER,
            HALL.node_id: HALL,
        }.get
        await self.kitchen.ungroup()
        self.client.leave.assert_awaited_once_with(KITCHEN.node_id)
        self.assertEqual(self.kitchen.group_members, [])
        self.assertIsNone(self.hall.synced_to)

    async def test_replace_member(self) -> None:
        desk = replace(HALL, node_id=3, name="Desk", publisher_id=3)
        desk_player = UmaPlayer(self.provider, desk)
        self.provider.get_protocol.side_effect = {
            player.protocol_id: player
            for player in (self.kitchen, self.hall, desk_player)
        }.get
        self.client.get_node.side_effect = {
            node.node_id: node for node in (LEADER, FOLLOWER, desk)
        }.get
        self.kitchen.update_node(LEADER)
        self.hall.update_node(FOLLOWER)
        self.client.leave.return_value = py_uma.GroupChange(HALL, KITCHEN)
        self.client.join.return_value = py_uma.GroupChange(
            replace(FOLLOWER, node_id=desk.node_id),
            replace(LEADER, members=(py_uma.GroupMember(desk.node_id),)),
        )
        await self.kitchen.set_members(
            [desk_player.protocol_id], [self.hall.protocol_id]
        )
        self.client.leave.assert_awaited_once_with(HALL.node_id)
        self.client.join.assert_awaited_once_with(desk.node_id, LEADER.node_id)

    async def test_missing_group_state_preserves_membership_and_playback(self) -> None:
        self.kitchen.update_node(LEADER)
        self.hall.media.status = py_uma.MediaStatus(
            py_uma.MediaOperation(HALL.node_id, "music", py_uma.MediaKind.MUSIC),
            py_uma.MediaState.RENDERING,
            0,
        )
        for participant in (LEADER, HALL):
            for unavailable in (
                None,
                replace(participant, availability=py_uma.Availability.STALE),
                replace(participant, role=None),
                replace(participant, single_speaker=None),
            ):
                nodes = {LEADER.node_id: LEADER, HALL.node_id: HALL}
                nodes[participant.node_id] = unavailable
                self.client.get_node.side_effect = nodes.get
                with (
                    self.subTest(node=participant.node_id, state=unavailable),
                    self.assertRaises(PlayerUnavailableError),
                ):
                    await self.kitchen.set_members(
                        [self.hall.protocol_id],
                        [self.kitchen.protocol_id] if participant is HALL else None,
                    )
        self.client.leave.assert_not_called()
        self.client.stop_media.assert_not_called()
        self.client.join.assert_not_called()

    async def test_single_speaker_uses_the_leader_and_blocks_group_changes(
        self,
    ) -> None:
        player = self.kitchen
        bonded = replace(LEADER, single_speaker=True)
        self.client.get_node.side_effect = {
            player.node_id: bonded,
            self.hall.node_id: HALL,
        }.get
        # A queued ungroup must see a bond even before MA has published it.
        with self.assertRaises(PlayerCommandFailed):
            await player.ungroup()
        player.update_node(bonded)
        self.assertEqual(player.group_members, [])
        self.assertEqual(player.can_group_with, set())
        self.assertNotIn(PlayerFeature.SET_MEMBERS, player.supported_features)
        self.assertNotIn(PlayerFeature.PLAY_ANNOUNCEMENT, player.supported_features)

        quiet = replace(bonded, volume=py_uma.Volume(0.35, False))
        self.client.set_volume.side_effect = [
            quiet,
            replace(quiet, volume=py_uma.Volume(0.35, True)),
        ]
        await player.volume_set(35)
        await player.volume_mute(True)
        self.assertEqual(
            self.client.set_volume.await_args_list,
            [call(player.node_id, level=0.35), call(player.node_id, muted=True)],
        )
        self.client.play_music.return_value = py_uma.MediaOperation(
            player.node_id, "op", py_uma.MediaKind.MUSIC
        )
        await player.play_media(PlayerMedia(uri="queue-item", source_id="queue"))
        with self.assertRaises(PlayerCommandFailed):
            await self.hall.set_members([player.protocol_id])
        with self.assertRaises(PlayerCommandFailed):
            await player.set_members(player_ids_to_remove=[player.protocol_id])
        self.client.stop_media.assert_not_called()
        self.client.join.assert_not_called()
        self.client.leave.assert_not_called()
        player.update_node(LEADER)
        self.assertIn(PlayerFeature.SET_MEMBERS, player.supported_features)
        self.assertIn(PlayerFeature.PLAY_ANNOUNCEMENT, player.supported_features)
        self.assertEqual(
            player.group_members, [player.protocol_id, self.hall.protocol_id]
        )

    async def test_command_errors_do_not_create_group(self) -> None:
        self.client.get_node.side_effect = {
            KITCHEN.node_id: KITCHEN,
            HALL.node_id: HALL,
        }.get
        self.client.join.side_effect = py_uma.GroupConvergenceError(
            py_uma.GroupChange(HALL)
        )
        with self.assertRaises(PlayerCommandFailed):
            await self.kitchen.set_members([self.hall.protocol_id])
        self.assertEqual(self.kitchen.group_members, [])
        self.client.set_volume.side_effect = py_uma.NodeUnavailable(HALL.node_id)
        with self.assertRaises(PlayerUnavailableError):
            await self.hall.volume_set(25)
        self.assertEqual(self.hall.volume_level, 50)

    async def test_music_tracks_operation_and_reconnects(self) -> None:
        player = self.kitchen
        media = PlayerMedia(uri="queue-item", source_id="queue")
        operation = py_uma.MediaOperation(
            player.node_id, "test", py_uma.MediaKind.MUSIC
        )
        self.client.play_music.return_value = operation
        await player.play_media(media)
        self.assertTrue(player.needs_poll)
        self.assertEqual(player.active_source, "queue")
        self.assertIs(player.current_media, media)

        # The previous source can still be visible while the music buffers.
        player.update_node(
            replace(KITCHEN, now_playing=py_uma.NowPlaying(py_uma.PlaybackState.PAUSED))
        )
        self.assertEqual(player.playback_state, PlaybackState.PLAYING)
        self.assertIs(player.current_media, media)
        player.update_node(replace(KITCHEN, availability=py_uma.Availability.STALE))
        self.assertFalse(player.available)
        self.assertFalse(player.needs_poll)
        player.update_node(KITCHEN)
        self.assertTrue(player.needs_poll)
        playing = py_uma.MediaStatus(operation, py_uma.MediaState.RENDERING, 72000)
        self.client.media_status.return_value = playing
        await player.poll()
        self.assertEqual(player.elapsed_time, 1.5)
        self.client.pause_music.return_value = replace(
            playing, state=py_uma.MediaState.PAUSED
        )
        await player.pause()
        self.client.pause_music.assert_awaited_once_with(operation)
        self.assertEqual(player.playback_state, PlaybackState.PAUSED)
        self.client.resume_music.return_value = playing
        await player.play()
        self.client.resume_music.assert_awaited_once_with(operation)
        self.assertEqual(player.playback_state, PlaybackState.PLAYING)
        self.client.stop_media.return_value = replace(
            playing, state=py_uma.MediaState.CANCELLED
        )
        await player.stop()
        self.client.stop_media.assert_awaited_once_with(operation)
        self.assertFalse(player.needs_poll)
        self.assertIsNone(player.current_media)
        self.assertEqual(player.playback_state, PlaybackState.IDLE)

    async def test_native_input_takes_over_when_operation_ends(self) -> None:
        player = self.kitchen
        operation = py_uma.MediaOperation(player.node_id, "op", py_uma.MediaKind.MUSIC)
        self.client.play_music.return_value = operation
        await player.play_media(PlayerMedia(uri="queue-item", source_id="queue"))
        player.update_node(
            replace(
                KITCHEN,
                sources=(BLUETOOTH,),
                selected_source_id=BLUETOOTH.source_id,
                publisher_source=BLUETOOTH.source_id,
                playing=True,
            )
        )
        self.assertEqual(player.active_source, "queue")
        self.client.media_status.return_value = py_uma.MediaStatus(
            operation, py_uma.MediaState.FAILED, 0, "playback_interrupted"
        )
        await player.poll()
        self.assertFalse(player.needs_poll)
        self.assertEqual(player.playback_state, PlaybackState.PLAYING)
        self.assertEqual(player.current_media.title, "Bluetooth")
        self.assertEqual(player.active_source, player.source_list[0].id)

    async def test_invalid_stream_does_not_expose_signed_url(self) -> None:
        self.client.play_music.side_effect = ValueError("http://ma/?secret=123")
        with self.assertRaises(PlayerCommandFailed) as ctx:
            await self.kitchen.play_media(PlayerMedia(uri="queue-item"))
        self.assertNotIn("secret", str(ctx.exception))
        self.assertFalse(self.kitchen.needs_poll)

    async def test_reattach_restores_paused_source_if_info_fails(self) -> None:
        player = self.kitchen
        track = py_uma.NowPlaying(
            py_uma.PlaybackState.PAUSED, source_id=2, title="Song"
        )
        player.update_node(replace(KITCHEN, now_playing=track))
        await player.on_detach()
        self.client.speaker_info.side_effect = py_uma.NodeUnavailable(KITCHEN.node_id)
        await player.on_attach(Mock())
        self.assertEqual(player.playback_state, PlaybackState.PAUSED)
        self.assertEqual(player.current_media.title, "Song")

    async def test_unknown_publisher_does_not_claim_local_inputs_or_cover(self) -> None:
        track = py_uma.NowPlaying(
            py_uma.PlaybackState.PAUSED,
            source_id=BLUETOOTH.source_id,
            artwork=py_uma.Artwork(1, size=6, content_type="image/jpeg"),
        )
        local = replace(KITCHEN, sources=(BLUETOOTH,), now_playing=track)
        self.client.active_source.return_value = BLUETOOTH
        self.kitchen.update_node(local)
        self.assertIsNotNone(inline_cover(local))
        self.assertEqual(self.kitchen.current_media.title, "Bluetooth")
        for node in (
            replace(local, publisher_id=None),
            replace(local, publisher_instance=None),
        ):
            self.client.get_node.return_value = node
            self.kitchen.update_node(node)
            self.assertIsNone(inline_cover(node))
            self.assertFalse(self.kitchen.source_list)
            self.assertIsNone(self.kitchen.active_source)
            with self.assertRaises(PlayerUnavailableError):
                await self.kitchen.next_track()
        self.client.source_action.assert_not_called()

    async def test_publisher_arrives_after_paused_leader(self) -> None:
        track = py_uma.NowPlaying(py_uma.PlaybackState.PAUSED, source_id=2)
        leader = replace(LEADER, publisher_id=HALL.node_id, now_playing=track)
        self.client.get_node.return_value = None
        self.kitchen.update_node(leader)
        self.assertEqual(self.kitchen.source_list, [])
        self.client.get_node.return_value = replace(FOLLOWER, sources=(BLUETOOTH,))
        self.kitchen.update_node(leader)
        self.assertEqual(self.kitchen.current_media.title, "Bluetooth")
        self.assertTrue(self.kitchen.source_list[0].can_play_pause)
        self.assertFalse(self.kitchen.source_list[0].can_next_previous)
        self.client.active_source.return_value = BLUETOOTH
        self.kitchen.update_node(leader)
        self.assertTrue(self.kitchen.source_list[0].can_next_previous)
        source = replace(
            BLUETOOTH,
            capabilities=py_uma.SourceCapability.PLAY | py_uma.SourceCapability.PAUSE,
        )
        self.client.get_node.return_value = replace(FOLLOWER, sources=(source,))
        self.client.active_source.return_value = source
        self.kitchen.update_node(leader)
        self.assertTrue(self.kitchen.source_list[0].can_play_pause)
        self.assertFalse(self.kitchen.source_list[0].can_next_previous)

    async def test_usb_skip_targets_only_verified_publisher(self) -> None:
        usb = replace(BLUETOOTH, name="usb", kind=py_uma.SourceKind.OTHER)
        leader = replace(
            LEADER,
            publisher_id=HALL.node_id,
            publisher_instance=42,
            publisher_source=usb.source_id,
            playing=True,
        )
        publisher = replace(
            FOLLOWER,
            publisher_id=HALL.node_id,
            publisher_instance=42,
            publisher_source=usb.source_id,
            sources=(usb,),
        )
        nodes = {leader.node_id: leader, publisher.node_id: publisher}
        self.client.get_node.side_effect = nodes.get
        self.client.active_source.return_value = usb
        self.kitchen.update_node(leader)
        self.assertTrue(self.kitchen.source_list[0].is_input)
        self.assertEqual(
            self.kitchen.source_list[0].owner_player_id, self.hall.protocol_id
        )
        self.kitchen.update_node(replace(leader, single_speaker=True))
        self.assertIsNone(self.kitchen.source_list[0].owner_player_id)
        self.kitchen.update_node(leader)
        await self.kitchen.next_track()
        await self.kitchen.previous_track()
        self.assertEqual(
            self.client.source_action.await_args_list,
            [
                call(HALL.node_id, py_uma.SourceAction.NEXT),
                call(HALL.node_id, py_uma.SourceAction.PREVIOUS),
            ],
        )

        self.client.source_action.reset_mock()
        nodes[leader.node_id] = replace(leader, publisher_id=leader.node_id)
        with self.assertRaises(PlayerUnavailableError):
            await self.kitchen.next_track()
        nodes[leader.node_id] = leader
        self.client.active_source.return_value = None
        with self.assertRaises(PlayerUnavailableError):
            await self.kitchen.previous_track()
        self.client.source_action.assert_not_called()

    async def test_native_source_transport_and_metadata(self) -> None:
        track = py_uma.NowPlaying(
            py_uma.PlaybackState.PLAYING,
            source_id=2,
            title="Song",
            artist="Artist",
            duration_ms=120000,
            position_ms=0,
            artwork=py_uma.Artwork(1, "http://ma/cover"),
        )
        player = self.kitchen
        self.client.active_source.return_value = BLUETOOTH
        local = replace(KITCHEN, sources=(BLUETOOTH,), now_playing=track)
        self.client.get_node.return_value = local
        player.update_node(local)
        self.assertFalse(player.needs_poll)
        self.assertEqual(player.current_media.title, "Song")
        self.assertEqual(player.current_media.artist, "Artist")
        self.assertEqual(player.current_media.image_url, "http://ma/cover")
        self.assertEqual(player.current_media.duration, 120)
        self.assertEqual(player.elapsed_time, 0)
        self.assertEqual(player.active_source, player.source_list[0].id)
        self.assertTrue(player.source_list[0].can_next_previous)
        self.assertTrue(player.source_list[0].passive)
        self.assertTrue(player.source_list[0].is_input)
        self.assertIsNone(player.source_list[0].owner_player_id)
        await player.next_track()
        await player.previous_track()
        self.assertEqual(
            self.client.source_action.await_args_list,
            [
                call(player.node_id, py_uma.SourceAction.NEXT),
                call(player.node_id, py_uma.SourceAction.PREVIOUS),
            ],
        )
        leader = replace(LEADER, publisher_id=HALL.node_id, now_playing=track)
        self.client.get_node.side_effect = {
            leader.node_id: leader,
            HALL.node_id: replace(FOLLOWER, sources=(BLUETOOTH,)),
        }.get
        player.update_node(leader)
        self.assertEqual(player.source_list[0].name, "Bluetooth")
        self.assertTrue(player.source_list[0].can_next_previous)
        self.client.active_source.assert_called_with(player.node_id)
        await player.next_track()
        self.client.source_action.assert_awaited_with(
            HALL.node_id, py_uma.SourceAction.NEXT
        )
        await player.pause()
        await player.play()
        await player.stop()
        self.assertEqual(
            self.client.player_command.await_args_list,
            [
                call(player.node_id, action)
                for action in (
                    py_uma.PlayerAction.PAUSE,
                    py_uma.PlayerAction.PLAY,
                    py_uma.PlayerAction.STOP,
                )
            ],
        )
        player.update_node(KITCHEN)
        self.assertIsNone(player.current_media)
        self.assertIsNone(player.active_source)
