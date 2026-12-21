"""Coordinate prefill over real HTTP without touching a running music operation."""

import asyncio
import io
import wave
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock

from aiohttp import ClientPayloadError, ClientSession
from music_assistant.controllers.streams.controller import StreamsController
from music_assistant.models.player_protocol import (
    AnnouncementFeature,
    NativeAnnouncementUnavailable,
)
from music_assistant_models.enums import MediaType
from music_assistant_models.errors import AudioError, PlayerCommandFailed
from music_assistant_models.player import PlayerMedia

from uma.overlays import GroupOverlays
from uma.player import UmaPlayer
from uma.py_uma import (
    Availability,
    ChannelSelection,
    GroupMember,
    MediaKind,
    MediaOperation,
    MediaState,
    MediaStatus,
    NodeSettings,
    NodeSnapshot,
    Role,
    UmaClient,
    Volume,
)
from uma.stereo import StereoPair, StereoPlayer


def wav(frames: int) -> bytes:
    data = io.BytesIO()
    with wave.open(data, "wb") as stream:
        stream.setparams((1, 2, 48000, frames, "NONE", ""))
        stream.writeframes(b"\x01\x00" * frames)
    return data.getvalue()


class TestOverlays(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        mass = Mock()
        mass.config.get_raw_core_config_value.return_value = "GLOBAL"
        self.client = Mock(spec=UmaClient)
        self.streams = mass.streams = StreamsController(mass)
        server = self.streams._server
        await server.setup("127.0.0.1", 0)
        self.addAsyncCleanup(server.close)
        self.streams._base_url = f"http://127.0.0.1:{server.port}"
        self.overlays = GroupOverlays(mass)
        provider = Mock(
            mass=mass, client=self.client, instance_id="uma", overlays=self.overlays
        )
        self.players = [
            UmaPlayer(provider, NodeSnapshot(i, availability=Availability.ONLINE))
            for i in (1, 2)
        ]
        for player in self.players:
            player.set_player(Mock(player_id=f"room{player.node_id}"))
        mass.players.iter_group_members.return_value = [p.player for p in self.players]
        self.clip = PlayerMedia(
            uri="test",
            media_type=MediaType.ANNOUNCEMENT,
            custom_data={"group_player_id": "group"},
        )
        self.renders = 0
        self.audio = wav(48000)

        async def render(media, fmt):
            self.assertEqual(
                (fmt.channels, fmt.sample_rate, fmt.bit_depth), (1, 48000, 16)
            )
            self.renders += 1
            yield self.audio[:200]
            yield self.audio[200:]

        self.streams.get_stream = render
        self.client.media_status.side_effect = lambda op: MediaStatus(
            op, MediaState.FINISHED, 48000
        )
        self.http = await self.enterAsyncContext(ClientSession())

    async def play(self):
        async with asyncio.timeout(6):
            return await asyncio.gather(
                *(p.play_announcement(self.clip) for p in self.players),
                return_exceptions=True,
            )

    def stereo_pair(self):
        nodes = {
            1: NodeSnapshot(
                1,
                availability=Availability.ONLINE,
                role=Role.LEADER,
                members=(GroupMember(2),),
                volume=Volume(0.5, False),
                settings=NodeSettings(channel_selection=ChannelSelection.LEFT),
            ),
            2: NodeSnapshot(
                2,
                availability=Availability.ONLINE,
                role=Role.FOLLOWER,
                leader_id=1,
                subscribed_to_leader=True,
                volume=Volume(0.4, False),
                settings=NodeSettings(channel_selection=ChannelSelection.RIGHT),
            ),
        }
        self.client.get_node.side_effect = nodes.get
        pair = StereoPlayer(
            self.players[0].provider,
            StereoPair("uma_stereo_test", "Stereo", 1, 2, ["mono", "mono"]),
        )
        pair.set_player(Mock(player_id="pair"))
        pair.mass.players.scale_volume_to_device.return_value = 25
        self.clip.custom_data = {"announcement_url": "test"}
        return pair, nodes

    async def test_regroup_during_render_aborts_stereo_announcement(self) -> None:
        pair, nodes = self.stereo_pair()

        async def render(media, fmt):
            nodes[2] = replace(nodes[2], leader_id=3)
            pair.update_node(pair.pair.snapshot(self.client))
            yield self.audio

        self.streams.get_stream = render
        with self.assertRaises(NativeAnnouncementUnavailable):
            await pair.play_announcement(self.clip)
        self.client.announce.assert_not_awaited()
        self.assertFalse(self.overlays._groups)

    async def test_stereo_pair_plays_both_sides_without_replacing_music(self) -> None:
        pair, _ = self.stereo_pair()
        music = MediaOperation(1, "music", MediaKind.MUSIC)
        pair.media.status = MediaStatus(music, MediaState.RENDERING, 1000)
        fetched = {}

        async def fetch(node, url, *, gain):
            async with self.http.get(url) as response:
                fetched[node] = (gain, await response.read())
            return MediaOperation(node, "a", MediaKind.ANNOUNCEMENT)

        self.client.announce.side_effect = fetch
        await pair.play_announcement(self.clip, 25)
        self.assertEqual(self.renders, 1)
        self.assertEqual(fetched, {1: (12, self.audio), 2: (12, self.audio)})
        self.assertEqual(pair.media.operation, music)
        self.client.stop_media.assert_not_awaited()
        self.client.play_music.assert_not_awaited()
        self.assertFalse(self.overlays._groups)
        self.assertFalse(self.streams._server._dynamic_routes)

    async def test_detach_while_rendering_never_contacts_either_speaker(self) -> None:
        started = asyncio.Event()
        resume = asyncio.Event()

        async def render(media, fmt):
            started.set()
            await resume.wait()
            yield self.audio

        self.streams.get_stream = render
        task = asyncio.create_task(self.play())
        async with asyncio.timeout(3):
            await started.wait()
            player = self.players[0]
            player.set_player(None)
            await player.on_detach()
            resume.set()
            for result in await task:
                self.assertIsInstance(result, NativeAnnouncementUnavailable)
        self.client.announce.assert_not_awaited()
        self.assertFalse(self.overlays._groups)

    async def test_staggered_requests_wait_for_each_other(self) -> None:
        for frames in (9000, 48000):
            self.audio = wav(frames)
            first_ready = asyncio.Event()
            fetched = {}

            async def fetch(
                node, url, *, gain, first_ready=first_ready, fetched=fetched
            ):
                if node == 2:
                    await first_ready.wait()
                    await asyncio.sleep(0.08)
                    self.assertFalse(fetched)
                async with self.http.get(url) as response:
                    self.assertEqual(response.status, 200)
                    staged = await response.content.readexactly(
                        min(48000, len(self.audio) - 1)
                    )
                    if node == 1:
                        first_ready.set()
                    fetched[node] = staged + await response.read()
                return MediaOperation(node, "a", MediaKind.ANNOUNCEMENT)

            self.client.announce.side_effect = fetch
            self.assertIn(
                AnnouncementFeature.COORDINATES_START,
                self.players[0].announcement_features,
            )
            self.assertEqual(await self.play(), [None, None])
            self.assertEqual(fetched, {1: self.audio, 2: self.audio})
            self.assertFalse(self.streams._server._dynamic_routes)
            self.assertFalse(self.overlays._groups)
        self.assertEqual(self.renders, 2)
        self.client.play_music.assert_not_called()
        self.client.stop_media.assert_not_called()
        self.client.set_volume.assert_not_called()

    async def test_failed_member_before_release_permits_fallback(self) -> None:
        started = asyncio.Event()

        async def announce(node, url, *, gain):
            if node == 1:
                started.set()
                return MediaOperation(node, "clip", MediaKind.ANNOUNCEMENT)
            await started.wait()
            await asyncio.sleep(0)
            raise PlayerCommandFailed("refused")

        self.client.announce.side_effect = announce

        async def status(op):
            await asyncio.Future()

        self.client.media_status.side_effect = status
        for result in await self.play():
            self.assertIsInstance(result, NativeAnnouncementUnavailable)
        self.client.stop_media.assert_awaited_once_with(
            MediaOperation(1, "clip", MediaKind.ANNOUNCEMENT)
        )
        self.assertFalse(self.streams._server._dynamic_routes)
        self.assertFalse(self.overlays._groups)

    async def test_no_replay_after_release(self) -> None:
        async def fetch(node, url, *, gain):
            async with self.http.get(url) as response:
                await response.read()
            return MediaOperation(node, "a", MediaKind.ANNOUNCEMENT)

        self.client.announce.side_effect = fetch
        self.client.media_status.side_effect = lambda op: MediaStatus(
            op, MediaState.FAILED, 2000
        )
        for result in await self.play():
            self.assertIsInstance(result, PlayerCommandFailed)
        self.assertFalse(self.streams._server._dynamic_routes)

    async def test_cancelled_output_before_release_aborts_group(self) -> None:
        occupied = asyncio.Event()

        async def announce(node, url, *, gain):
            occupied.set()
            return MediaOperation(node, "clip", MediaKind.ANNOUNCEMENT)

        async def status(op):
            await asyncio.Future()

        self.client.announce.side_effect = announce
        self.client.media_status.side_effect = status
        task = asyncio.create_task(self.play())
        await occupied.wait()
        await self.players[0].media.close()
        for result in await task:
            self.assertIsInstance(result, NativeAnnouncementUnavailable)
        self.assertFalse(self.overlays._groups)
        self.assertFalse(self.streams._server._dynamic_routes)

    async def test_detach_during_prefill_blocks_release_even_if_stop_is_slow(
        self,
    ) -> None:
        reads = []

        async def fetch(url):
            async with self.http.get(url) as response:
                self.assertEqual(
                    await response.content.readexactly(48000), self.audio[:48000]
                )
                staged.append(url)
                if len(staged) == 2:
                    ready.set()
                with self.assertRaises(ClientPayloadError):
                    await response.read()

        async def announce(node, url, *, gain):
            reads.append(asyncio.create_task(fetch(url)))
            return MediaOperation(node, "clip", MediaKind.ANNOUNCEMENT)

        async def status(op):
            await asyncio.Future()

        async def slow_stop(op):
            await asyncio.sleep(0.12)

        ready = asyncio.Event()
        staged = []
        self.client.announce.side_effect = announce
        self.client.media_status.side_effect = status
        self.client.stop_media.side_effect = slow_stop
        task = asyncio.create_task(self.play())
        async with asyncio.timeout(3):
            await ready.wait()
            await self.players[0].media.close()
            for result in await task:
                self.assertIsInstance(result, NativeAnnouncementUnavailable)
            await asyncio.gather(*reads)
        self.assertFalse(self.overlays._groups)
        self.assertFalse(self.streams._server._dynamic_routes)

    async def test_surviving_speaker_finishes_after_peer_fails(self) -> None:
        async def fetch(node, url, *, gain):
            async with self.http.get(url) as response:
                await response.read()
            return MediaOperation(node, "clip", MediaKind.ANNOUNCEMENT)

        done = asyncio.Event()

        async def status(op):
            if op.node_id == 1:
                return MediaStatus(op, MediaState.FAILED, 2000)
            await asyncio.sleep(0.05)
            done.set()
            return MediaStatus(op, MediaState.FINISHED, 48000)

        self.client.announce.side_effect = fetch
        self.client.media_status.side_effect = status
        for result in await self.play():
            self.assertIsInstance(result, PlayerCommandFailed)
        self.assertTrue(done.is_set())
        self.client.stop_media.assert_not_awaited()

    async def test_render_error_and_oversize_clip_fall_back_before_sending(
        self,
    ) -> None:
        self.audio = bytes(116 * 96000)
        for result in await self.play():
            self.assertIsInstance(result, NativeAnnouncementUnavailable)

        async def broken(media, fmt):
            yield b"RIFF"
            raise AudioError("encoding failed")

        self.streams.get_stream = broken
        for result in await self.play():
            self.assertIsInstance(result, NativeAnnouncementUnavailable)
        self.client.announce.assert_not_awaited()

    async def test_cancel_before_second_member_arrives(self) -> None:
        task = asyncio.create_task(self.players[0].play_announcement(self.clip))
        await asyncio.sleep(0)
        self.assertTrue(self.overlays._groups)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.overlays._groups)
        self.client.announce.assert_not_awaited()
