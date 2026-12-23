"""Verify Uma playback with Music Assistant's stream controller and renderer."""

import asyncio
import io
import wave
from contextlib import ExitStack
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, call

from aiohttp import ClientConnectionResetError, ClientSession
from aiohttp.test_utils import make_mocked_request
from music_assistant.constants import (
    ANNOUNCE_ALERT_FILE,
    CONF_ANNOUNCE_VOLUME_STRATEGY,
    CONF_MAX_VOLUME,
    CONF_VOLUME_CONTROL,
)
from music_assistant.controllers.players import PlayerController
from music_assistant.controllers.streams.controller import StreamsController
from music_assistant.models.player import Player
from music_assistant.models.player_protocol import AnnouncementFeature
from music_assistant_models.config_entries import PlayerConfig
from music_assistant_models.constants import PLAYER_CONTROL_NONE
from music_assistant_models.enums import MediaType, PlaybackState
from music_assistant_models.errors import PlayerCommandFailed, PlayerUnavailableError
from music_assistant_models.player import PlayerMedia

from uma.player import UmaPlayer
from uma.py_uma import (
    AckStatus,
    Availability,
    CommandRejected,
    GroupMember,
    GroupPeer,
    GroupTopology,
    MediaKind,
    MediaOperation,
    MediaState,
    MediaStatus,
    NodeSnapshot,
    Role,
    UmaClient,
    Volume,
)

MUSIC = MediaOperation(2, "music", MediaKind.MUSIC)
CLIP = MediaOperation(1, "clip", MediaKind.ANNOUNCEMENT)


class TestMedia(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.client = Mock(spec=UmaClient)
        self.client.play_music.return_value = MUSIC
        self.client.stop_media.return_value = MediaStatus(
            MUSIC, MediaState.CANCELLED, 0
        )
        self.client.announce.return_value = CLIP
        mass = Mock()
        mass.config.get_raw_core_config_value.return_value = "GLOBAL"
        mass.config.get_protocol_value.return_value = "stereo"
        self.streams = mass.streams = StreamsController(mass)
        self.streams._base_url = "http://127.0.0.1:8097"
        provider = Mock(mass=mass, client=self.client, instance_id="uma")
        self.player = UmaPlayer(
            provider,
            NodeSnapshot(
                1,
                availability=Availability.ONLINE,
                role=Role.STANDALONE,
                single_speaker=False,
            ),
        )
        self.nodes = {1: self.player.node}
        self.client.get_node.side_effect = self.nodes.get
        mass.players.get_output_protocol.return_value = self.player
        self.media = self.player.media
        self.track = PlayerMedia(
            uri="library://track/123",
            media_type=MediaType.TRACK,
            source_id="queue",
            queue_item_id="item",
            queue_session_id="session",
        )
        self.clip = PlayerMedia(
            uri="http://127.0.0.1:8097/announcement/player.mp3",
            media_type=MediaType.ANNOUNCEMENT,
            custom_data={
                "announcement_url": ANNOUNCE_ALERT_FILE,
                "pre_announce": False,
                "pre_announce_url": "",
            },
        )

    async def test_music_uses_session_and_protocol_format(self) -> None:
        await self.media.play_media(self.track)
        self.client.play_music.assert_awaited_once_with(
            1, "http://127.0.0.1:8097/flow/session/queue/item/uma_0000000000000001.flac"
        )
        fmt = await self.streams.audio.get_output_format("flac", self.player, 44100, 32)
        self.assertEqual((fmt.sample_rate, fmt.bit_depth, fmt.channels), (48000, 16, 2))
        self.assertIs(self.media.current_media, self.track)

    async def test_lost_operation_clears_after_reboot(self) -> None:
        await self.media.play_media(self.track)
        self.client.media_status.side_effect = CommandRejected(2, AckStatus.BUSY)
        with self.assertRaises(CommandRejected):
            await self.media.poll()
        self.assertEqual(self.media.operation, MUSIC)
        self.client.media_status.side_effect = CommandRejected(
            2, AckStatus.FAILED, device_error=261
        )
        await self.media.poll()
        self.assertIsNone(self.media.operation)
        self.assertIsNone(self.media.current_media)

    async def test_replace_after_reconnect_stops_original_acceptor(self) -> None:
        await self.media.play_media(self.track)
        node = self.player.node
        self.player.update_node(replace(node, availability=Availability.STALE))
        self.player.update_node(node)
        replacement = MediaOperation(1, "next", MediaKind.MUSIC)
        self.client.play_music.return_value = replacement
        self.client.reset_mock()
        await self.media.play_media(replace(self.track, queue_item_id="next"))
        self.assertEqual(
            self.client.method_calls,
            [
                call.stop_media(MUSIC),
                call.play_music(
                    1,
                    "http://127.0.0.1:8097/flow/session/queue/next/uma_0000000000000001.flac",
                ),
            ],
        )
        self.assertEqual(self.media.operation, replacement)

    async def test_replacement_only_ignores_missing_operation(self) -> None:
        await self.media.play_media(self.track)
        self.client.stop_media.side_effect = CommandRejected(2, AckStatus.BUSY)
        with self.assertRaises(CommandRejected):
            await self.media.play_media(self.clip)
        self.client.play_music.assert_awaited_once()
        self.assertFalse(self.streams._server._dynamic_routes)
        self.assertEqual(self.media.operation, MUSIC)
        self.client.stop_media.side_effect = CommandRejected(
            2, AckStatus.FAILED, device_error=261
        )
        await self.media.play_media(self.track)
        self.assertEqual(self.client.play_music.await_count, 2)

    async def _start_server(self) -> None:
        server = self.streams._server
        await server.setup("127.0.0.1", 0)
        self.addAsyncCleanup(server.close)
        self.streams._base_url = f"http://127.0.0.1:{server.port}"

    async def test_announcement_audio_and_route_lifetime(self) -> None:
        """Fetch both native and synchronized group clips over loopback HTTP."""
        await self._start_server()
        server = self.streams._server
        async with ClientSession() as session:

            async def fetch(url: str, channels: int) -> None:
                async with session.get(url) as response:
                    self.assertEqual(response.status, 200)
                    self.assertEqual(response.content_type, "audio/wav")
                    data = await response.read()
                with wave.open(io.BytesIO(data)) as wav:
                    self.assertEqual(wav.getnchannels(), channels)
                    self.assertEqual(wav.getframerate(), 48000)
                    self.assertEqual(wav.getsampwidth(), 2)
                    self.assertTrue(wav.readframes(1))

            async def announce(
                node_id: int, url: str, *, gain: int | None
            ) -> MediaOperation:
                self.assertEqual(node_id, 1)
                self.assertIsNone(gain)
                await fetch(url, 1)
                return CLIP

            await self.media.play_media(self.track)
            self.client.announce.side_effect = announce
            self.client.media_status.return_value = MediaStatus(
                CLIP, MediaState.FINISHED, 100
            )
            await self.player.play_announcement(self.clip)
            self.assertEqual(self.media.operation, MUSIC)
            self.client.set_volume.assert_not_called()
            self.assertFalse(server._dynamic_routes)

            await self.media.play_media(self.clip)
            await fetch(self.client.play_music.call_args.args[1], 2)
            self.client.media_status.return_value = MediaStatus(
                MUSIC, MediaState.FINISHED, 100
            )
            await self.media.poll()
            self.assertFalse(server._dynamic_routes)
            self.assertEqual(self.streams.announcement_renderer.active_renders, 0)

    async def test_clip_disconnect_closes_reader_and_source_errors_propagate(
        self,
    ) -> None:
        closed = asyncio.Event()

        async def stream(*args):
            try:
                yield b"audio"
                raise ConnectionResetError("source disconnected")
            finally:
                closed.set()

        self.streams.get_stream = stream
        with ExitStack() as routes:
            self.media._clip_url(self.clip, routes, channels=1)
            (serve,) = self.streams._server._dynamic_routes.values()
            request = make_mocked_request("GET", "/clip.wav")
            request.writer.write_headers = AsyncMock(
                side_effect=ClientConnectionResetError
            )
            await serve(request)
            self.assertFalse(closed.is_set())
            request = make_mocked_request("GET", "/clip.wav")
            request.writer.write = AsyncMock(side_effect=ClientConnectionResetError)
            await serve(request)
            self.assertTrue(closed.is_set())
            with self.assertRaisesRegex(ConnectionResetError, "source disconnected"):
                await serve(make_mocked_request("GET", "/clip.wav"))

    async def test_failed_announcement_releases_route(self) -> None:
        self.client.media_status.return_value = MediaStatus(
            CLIP, MediaState.FAILED, 0, "playback_interrupted"
        )
        with self.assertRaisesRegex(PlayerCommandFailed, "playback_interrupted"):
            await self.media.play_announcement(self.clip)
        self.assertFalse(self.streams._server._dynamic_routes)

    def _bond(self) -> None:
        """Stereo leads a larger playback group with two unrelated desktop streamers."""
        bond = GroupTopology(
            revision=1,
            representative=1,
            members=(1, 2),
            leader_id=1,
            leader_instance=100,
            capacity=5,
            free_slots=1,
            operation=0,
            status="idle",
            playback=(
                GroupPeer(1, 1),
                GroupPeer(2, 1),
                GroupPeer(3, None),
                GroupPeer(4, None),
            ),
            group_name="Living room",
            bond_name="Stereo",
        )
        leader = replace(
            self.player.node,
            role=Role.LEADER,
            single_speaker=True,
            members=(GroupMember(2), GroupMember(3), GroupMember(4)),
            leader_id=1,
            leader_instance=100,
            topology=bond,
            playing=True,
            publisher_id=3,
            publisher_instance=42,
            publisher_source=1,
            volume=Volume(0.3, False),
        )
        self.nodes[1] = leader
        self.nodes[2] = replace(
            leader,
            node_id=2,
            role=Role.FOLLOWER,
            subscribed_to_leader=True,
            members=(),
            topology=replace(
                bond, playback=(), free_slots=0, group_name=None, bond_name=None
            ),
        )
        self.player.update_node(leader)

    async def test_controller_announces_only_on_saved_bond(self) -> None:
        self._bond()
        mass = self.player.mass
        config = {
            CONF_ANNOUNCE_VOLUME_STRATEGY: "none",
            CONF_MAX_VOLUME: 50,
            CONF_VOLUME_CONTROL: PLAYER_CONTROL_NONE,
        }
        mass.config.get_player_value.side_effect = lambda _id, key, default=None: (
            config.get(key, default)
        )
        mass.config.get.return_value = None
        mass.config.get_protocol_record.return_value = None
        mass.get_providers_supporting_feature.return_value = []
        mass.player_queues.get.return_value = None
        mass.player_queues.queue_id_for.side_effect = lambda player_id: player_id
        controller = mass.players = PlayerController(mass)
        target = Player(
            mass,
            "stereo",
            PlayerConfig(player_id="stereo", provider="uma", name="Stereo", values={}),
        )
        target.add_protocol(self.player, self.player.role)
        self.player.set_player(target)
        controller._players[target.player_id] = target
        controller._protocols[self.player.protocol_id] = self.player
        target.update_state()
        self.assertEqual(target.playback_state, PlaybackState.PLAYING)
        self.assertEqual(target.active_source, "uma://0000000000000003/1")
        self.assertIs(controller._resolve_announce_player(target), self.player)
        self.assertFalse(target.output_owns_volume(self.player.protocol_id))
        self.assertNotIn(
            AnnouncementFeature.COORDINATES_START, self.player.announcement_features
        )
        await self._start_server()
        server = self.streams._server
        async with ClientSession() as session:

            async def fetch(operation: MediaOperation) -> MediaStatus:
                async with session.get(urls[operation.node_id]) as response:
                    self.assertEqual(response.status, 200)
                    audio[operation.node_id] = await response.read()
                return MediaStatus(operation, MediaState.FINISHED, 100)

            async def submit(
                node_id: int, url: str, *, gain: int | None
            ) -> MediaOperation:
                urls[node_id] = url
                return replace(CLIP, node_id=node_id)

            self.client.announce.side_effect = submit
            self.client.media_status.side_effect = fetch
            for level, expected in ((None, None), (70, 35)):
                with self.subTest(level=level):
                    audio = {}
                    urls = {}
                    self.client.reset_mock()
                    data = await controller._build_announce_data(
                        target.player_id,
                        ANNOUNCE_ALERT_FILE,
                        None,
                        None,
                        None,
                        True,
                        None,
                    )
                    await controller._run_announcement(target, data, level)
                    url = self.client.announce.call_args.args[1]
                    self.assertCountEqual(
                        self.client.announce.await_args_list,
                        [call(1, url, gain=expected), call(2, url, gain=expected)],
                    )
                    self.assertEqual(audio[1], audio[2])
                    with wave.open(io.BytesIO(audio[1])) as wav:
                        self.assertEqual(wav.getnchannels(), 1)
                        self.assertTrue(any(wav.readframes(wav.getnframes())))
                    self.client.play_music.assert_not_called()
                    self.client.stop_media.assert_not_called()
                    self.client.player_command.assert_not_called()
                    self.client.set_volume.assert_not_called()
                    self.client.leave.assert_not_called()
                    self.client.join.assert_not_called()
                    self.assertFalse(server._dynamic_routes)
                    self.assertEqual(
                        self.streams.announcement_renderer.active_renders, 0
                    )

    async def test_bond_announcement_requires_available_members(self) -> None:
        self._bond()
        mate = self.nodes[2]
        for topology in (
            replace(mate.topology, representative=2),
            replace(mate.topology, operation=3, status="pending"),
        ):
            self.nodes[2] = replace(mate, topology=topology)
            with self.assertRaisesRegex(PlayerCommandFailed, "bond"):
                await self.player.play_announcement(self.clip)
        self.nodes[2] = replace(mate, availability=Availability.OFFLINE)
        with self.assertRaises(PlayerUnavailableError):
            await self.player.play_announcement(self.clip)
        self.nodes[1] = replace(self.nodes[1], topology=None)
        with self.assertRaisesRegex(PlayerCommandFailed, "bond"):
            await self.player.play_announcement(self.clip)
        self.client.announce.assert_not_called()
        self.client.play_music.assert_not_called()
        self.assertFalse(self.streams._server._dynamic_routes)

    async def test_bond_failure_stops_only_the_accepted_clip(self) -> None:
        self._bond()
        await self.media.play_media(self.track)
        started = asyncio.Event()

        async def submit(node_id: int, url: str, *, gain: int | None) -> MediaOperation:
            if node_id == 1:
                return CLIP
            await started.wait()
            raise CommandRejected(
                node_id, AckStatus.FAILED, detail="conflict", device_error=259
            )

        async def wait_for_status(operation: MediaOperation) -> None:
            started.set()
            await asyncio.Future()

        self.client.announce.side_effect = submit
        self.client.media_status.side_effect = wait_for_status
        with self.assertRaisesRegex(PlayerCommandFailed, "0000000000000002: conflict"):
            await asyncio.wait_for(self.player.play_announcement(self.clip), timeout=1)
        self.client.stop_media.assert_awaited_once_with(CLIP)
        self.assertEqual(self.media.operation, MUSIC)
        self.assertFalse(self.streams._server._dynamic_routes)

    async def test_first_bond_request_waits_for_the_second_speaker(self) -> None:
        self._bond()
        await self._start_server()
        self.streams.get_stream = Mock(wraps=self.streams.get_stream)
        async with ClientSession() as session:
            for outcome in ("accepted", "busy", "cancelled"):
                with self.subTest(outcome=outcome):
                    self.streams.get_stream.reset_mock()
                    async with asyncio.timeout(2):
                        await self._check_bond_start(session, outcome)

    async def _check_bond_start(self, session: ClientSession, outcome: str) -> None:
        server = self.streams._server
        accepted = asyncio.Event()
        requested = asyncio.Event()
        reply = asyncio.Event()
        received = asyncio.Event()

        def register(path, handler, *, method):
            async def observe(request):
                requested.set()
                return await handler(request)

            return server.register_dynamic_route(path, observe, method)

        async def submit(node_id: int, url: str, *, gain: int | None) -> MediaOperation:
            if node_id == 2:
                await reply.wait()
                if outcome == "busy":
                    raise CommandRejected(node_id, AckStatus.BUSY)
            return replace(CLIP, node_id=node_id)

        async def status(operation: MediaOperation) -> MediaStatus:
            accepted.set()
            await received.wait()
            return MediaStatus(operation, MediaState.FINISHED, 100)

        async def stop(operation: MediaOperation) -> MediaStatus:
            # A speaker blocked in its GET cannot finish stopping yet.
            await received.wait()
            return MediaStatus(operation, MediaState.CANCELLED, 0)

        self.streams.register_dynamic_route = register
        self.client.announce.side_effect = submit
        self.client.media_status.side_effect = status
        self.client.stop_media.side_effect = stop
        task = asyncio.create_task(self.player.play_announcement(self.clip))
        try:
            await accepted.wait()
            url = self.client.announce.call_args.args[1]
            fetch = asyncio.create_task(session.get(url))
            await requested.wait()
            self.streams.get_stream.assert_not_called()
            if outcome == "cancelled":
                task.cancel()
            else:
                reply.set()
            async with await fetch as response:
                if outcome == "accepted":
                    self.assertEqual(response.status, 200)
                    self.assertTrue((await response.read()).startswith(b"RIFF"))
                else:
                    self.assertEqual(response.status, 503)
                    self.streams.get_stream.assert_not_called()
        finally:
            reply.set()
            received.set()
        if outcome == "busy":
            with self.assertRaisesRegex(PlayerCommandFailed, "returned busy"):
                await task
        elif outcome == "cancelled":
            with self.assertRaises(asyncio.CancelledError):
                await task
        else:
            await task
        self.assertFalse(server._dynamic_routes)

    async def test_volume_override_keeps_native_overlay_and_music_volume(self) -> None:
        await self.media.play_media(self.track)
        self.player.update_node(
            replace(self.player.node, role=Role.STANDALONE, volume=Volume(0.3, False))
        )
        mass = self.player.mass
        mass.config.get_player_value.side_effect = lambda _id, _key, default: default
        controller = mass.players = PlayerController(mass)
        target = Mock(
            player_id="kitchen",
            own_protocol=self.player,
            volume_level=30,
            volume_control=self.player.protocol_id,
        )
        self.player.set_player(target)
        controller._players[target.player_id] = target
        render = Mock(wait_ready=AsyncMock(return_value=True))
        self.client.media_status.return_value = MediaStatus(
            CLIP, MediaState.FINISHED, 100
        )
        for level in (None, 60, 30, 15, 0):
            with self.subTest(level=level):
                route = await controller._resolve_ready_announce_player(
                    target, render, level
                )
                self.assertIs(route, self.player)
                await route.play_announcement(self.clip, level)
                self.assertEqual(self.client.announce.call_args.kwargs["gain"], level)
        self.player.update_node(replace(self.player.node, volume=Volume(0, False)))
        mass.config.get_player_value.side_effect = lambda _id, key, default: (
            50 if key == CONF_MAX_VOLUME else default
        )
        await self.player.play_announcement(self.clip, 70)
        self.assertEqual(self.client.announce.call_args.kwargs["gain"], 35)
        self.client.set_volume.assert_not_called()
        self.client.stop_media.assert_not_called()
        self.assertEqual(self.media.operation, MUSIC)

    async def test_close_cancels_rendering_and_in_flight_clips(self) -> None:
        self._bond()
        started = asyncio.Event()
        late_ack = asyncio.Event()
        other = replace(CLIP, node_id=2)

        async def submit(node_id: int, url: str, *, gain: int | None) -> MediaOperation:
            if node_id == 1:
                return CLIP
            await late_ack.wait()
            return other

        async def stop(operation: MediaOperation) -> MediaStatus:
            late_ack.set()
            return MediaStatus(operation, MediaState.CANCELLED, 0)

        async def wait_for_status(operation: MediaOperation) -> None:
            self.assertEqual(operation, CLIP)
            started.set()
            await asyncio.Future()

        self.client.announce.side_effect = submit
        self.client.stop_media.side_effect = stop
        self.client.media_status.side_effect = wait_for_status
        task = asyncio.create_task(self.media.play_announcement(self.clip))
        await asyncio.wait_for(started.wait(), timeout=1)
        await asyncio.wait_for(self.media.close(), timeout=1)
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(
            self.client.stop_media.await_args_list, [call(CLIP), call(other)]
        )
        self.client.set_volume.assert_not_called()
        self.assertFalse(self.streams._server._dynamic_routes)
