"""Verify Uma playback with Music Assistant's stream controller and renderer."""

import asyncio
import io
import wave
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, call

from aiohttp import ClientSession
from music_assistant.constants import ANNOUNCE_ALERT_FILE, CONF_MAX_VOLUME
from music_assistant.controllers.players import PlayerController
from music_assistant.controllers.streams.controller import StreamsController
from music_assistant_models.enums import MediaType
from music_assistant_models.errors import PlayerCommandFailed
from music_assistant_models.player import PlayerMedia

from uma.player import UmaPlayer
from uma.py_uma import (
    AckStatus,
    Availability,
    CommandRejected,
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
            provider, NodeSnapshot(1, availability=Availability.ONLINE)
        )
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

    async def test_announcement_audio_and_route_lifetime(self) -> None:
        """Fetch both native and synchronized group clips over loopback HTTP."""
        server = self.streams._server
        await server.setup("127.0.0.1", 0)
        self.addAsyncCleanup(server.close)
        self.streams._base_url = f"http://127.0.0.1:{server.port}"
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

    async def test_failed_announcement_releases_route(self) -> None:
        self.client.media_status.return_value = MediaStatus(
            CLIP, MediaState.FAILED, 0, "playback_interrupted"
        )
        with self.assertRaisesRegex(PlayerCommandFailed, "playback_interrupted"):
            await self.media.play_announcement(self.clip)
        self.assertFalse(self.streams._server._dynamic_routes)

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

    async def test_close_cancels_clip(self) -> None:
        started = asyncio.Event()

        async def wait_for_status(operation: MediaOperation) -> None:
            self.assertEqual(operation, CLIP)
            started.set()
            await asyncio.Future()

        self.client.media_status.side_effect = wait_for_status
        task = asyncio.create_task(self.media.play_announcement(self.clip))
        await asyncio.wait_for(started.wait(), timeout=1)
        await self.media.close()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.client.stop_media.assert_awaited_once_with(CLIP)
        self.client.set_volume.assert_not_called()
        self.assertFalse(self.streams._server._dynamic_routes)
