"""Speaker options follow Conductor readback and native grouping roles."""

import asyncio
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock

from music_assistant_models.enums import PlayerFeature
from music_assistant_models.errors import PlayerCommandFailed, PlayerUnavailableError

from uma import py_uma
from uma.player import UmaPlayer

SETTINGS = py_uma.NodeSettings(
    500, py_uma.ChannelSelection.MONO, py_uma.ClockSyncMode.BEATLOCK_FIXED
)
CODEC = py_uma.CodecSettings(py_uma.Codec.FLAC, 224, 6, 12, True)
HTTP = py_uma.Source(
    3,
    "http",
    py_uma.SourceKind.OTHER,
    1,
    False,
    py_uma.SourceCapability.PLAY | py_uma.SourceCapability.PAUSE,
    latency_ms=500,
)
SPEAKER = py_uma.NodeSnapshot(
    1,
    availability=py_uma.Availability.ONLINE,
    role=py_uma.Role.STANDALONE,
    single_speaker=False,
    publisher_id=1,
    publisher_instance=42,
    settings=SETTINGS,
    codec=CODEC,
    sources=(HTTP,),
)


class TestOptions(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.client = Mock(spec=py_uma.UmaClient)
        self.client.get_node.return_value = SPEAKER
        self.player = UmaPlayer(Mock(instance_id="uma", client=self.client), SPEAKER)

    def options(self):
        return {option.key: option.value for option in self.player.options}

    async def test_current_values_and_speaker_updates(self):
        self.assertIn(PlayerFeature.OPTIONS, self.player.supported_features)
        self.assertEqual(
            self.options(),
            {
                "channel_selection": "mono",
                "clock_sync": "beatlock_fixed",
                "latency_ms": 500,
                "group_codec": "flac",
                "opus_bitrate": 224,
                "opus_fallback": True,
                "priority_3": 1,
            },
        )
        limited = replace(
            SPEAKER,
            settings=py_uma.NodeSettings(latency_ms=540),
            codec=None,
            sources=(replace(HTTP, priority=0, latency_ms=540),),
        )
        self.player.update_node(limited)
        self.assertEqual(self.options(), {"latency_ms": 540, "priority_3": 0})
        self.player.update_node(
            replace(limited, availability=py_uma.Availability.OFFLINE)
        )
        self.assertEqual(self.options(), {})

    async def test_independent_local_settings(self):
        for key, value, expected in (
            (
                "channel_selection",
                "left",
                py_uma.NodeSettings(channel_selection=py_uma.ChannelSelection.LEFT),
            ),
            (
                "channel_selection",
                "right",
                py_uma.NodeSettings(channel_selection=py_uma.ChannelSelection.RIGHT),
            ),
            (
                "clock_sync",
                "beatlock_float",
                py_uma.NodeSettings(clock_sync=py_uma.ClockSyncMode.BEATLOCK_FLOAT),
            ),
            ("latency_ms", 50, py_uma.NodeSettings(latency_ms=50)),
            ("latency_ms", 1270, py_uma.NodeSettings(latency_ms=1270)),
        ):
            with self.subTest(key=key, value=value):
                latency = expected.latency_ms or HTTP.latency_ms
                self.client.set_settings.return_value = replace(
                    SPEAKER,
                    settings=replace(expected, latency_ms=latency),
                    sources=(replace(HTTP, latency_ms=latency),),
                )
                await self.player.set_option(key, value)
                self.client.set_settings.assert_awaited_with(SPEAKER.node_id, expected)
                self.assertEqual(self.options()[key], value)

    async def test_unknown_publisher_keeps_local_input_settings_only(self):
        for node in (
            replace(SPEAKER, publisher_id=None),
            replace(SPEAKER, publisher_instance=None),
        ):
            self.client.get_node.return_value = node
            self.player.update_node(node)
            self.assertNotIn("group_codec", self.options())
            self.assertIn("latency_ms", self.options())
            self.assertIn("priority_3", self.options())
            with self.assertRaises(PlayerCommandFailed):
                await self.player.set_option("group_codec", "opus")
        self.client.set_codec.assert_not_awaited()

    async def test_local_input_latency_on_a_follower(self):
        usb = replace(HTTP, source_id=1, name="usb", latency_ms=75)
        follower = replace(
            SPEAKER,
            role=py_uma.Role.FOLLOWER,
            settings=replace(SETTINGS, latency_ms=None),
            sources=(usb, HTTP),
            selected_source_id=HTTP.source_id,
        )
        self.player.update_node(replace(follower, selected_source_id=None))
        self.assertEqual(self.options()["latency_ms"], usb.latency_ms)
        self.client.get_node.return_value = follower
        self.player.update_node(follower)
        option = next(o for o in self.player.options if o.key == "latency_ms")
        self.assertIn("mixed", option.name)
        self.assertEqual(option.value, 500)
        self.client.set_settings.return_value = replace(
            follower,
            settings=replace(SETTINGS, latency_ms=300),
            sources=(replace(usb, latency_ms=300), replace(HTTP, latency_ms=300)),
        )
        await self.player.set_option("latency_ms", 300)
        self.client.set_settings.assert_awaited_once_with(
            follower.node_id, py_uma.NodeSettings(latency_ms=300)
        )
        self.assertEqual(self.options()["latency_ms"], 300)

    async def test_latency_requires_local_inputs(self):
        for node in (replace(SPEAKER, sources=None), replace(SPEAKER, sources=())):
            self.client.get_node.return_value = node
            self.player.update_node(node)
            self.assertNotIn("latency_ms", self.options())
            with self.assertRaises(PlayerCommandFailed):
                await self.player.set_option("latency_ms", 300)
        self.client.set_settings.assert_not_awaited()

    async def test_roles_and_local_priorities(self):
        publisher = replace(
            SPEAKER,
            node_id=2,
            role=py_uma.Role.FOLLOWER,
            leader_id=1,
            publisher_id=2,
            sources=(replace(HTTP, priority=99),),
        )
        leader = replace(SPEAKER, role=py_uma.Role.LEADER, publisher_id=2)
        nodes = {1: leader, 2: publisher}
        self.client.get_node.side_effect = nodes.get
        self.player.update_node(leader)
        self.assertNotIn("group_codec", self.options())
        self.assertIn("latency_ms", self.options())
        self.assertEqual(self.options()["priority_3"], 1)
        self.client.set_source_priority.return_value = replace(
            leader, sources=(replace(HTTP, priority=255),)
        )
        await self.player.set_option("priority_3", 255)
        self.client.set_source_priority.assert_awaited_once_with(1, 3, 255)
        self.assertEqual(self.options()["priority_3"], 255)
        follower = UmaPlayer(self.player.provider, publisher)
        keys = {o.key for o in follower.options}
        self.assertIn("group_codec", keys)
        self.assertIn("latency_ms", keys)
        self.client.set_codec.return_value = replace(
            publisher, codec=replace(CODEC, codec=py_uma.Codec.OPUS)
        )
        await follower.set_option("group_codec", "opus")
        self.client.set_codec.assert_awaited_once_with(
            2, replace(CODEC, codec=py_uma.Codec.OPUS)
        )
        # An edit sent from the old UI after the role changed must not go through.
        nodes[2] = replace(publisher, publisher_id=1)
        with self.assertRaises(PlayerCommandFailed):
            await follower.set_option("opus_bitrate", 128)
        self.assertEqual(self.client.set_codec.await_count, 1)

    async def test_codec_edits_preserve_unrelated_values(self):
        async def apply(node_id, codec):
            await asyncio.sleep(0)
            self.client.get_node.return_value = replace(SPEAKER, codec=codec)
            return self.client.get_node.return_value

        self.client.set_codec.side_effect = apply
        await asyncio.gather(
            self.player.set_option("opus_bitrate", 128),
            self.player.set_option("opus_fallback", False),
        )
        self.assertEqual(
            self.player.node.codec, replace(CODEC, bitrate_kbps=128, fallback=False)
        )
        self.assertIs(self.options()["opus_fallback"], False)

    async def test_invalid_or_unavailable(self):
        for key, value in (
            ("priority_2", 0),
            ("priority_3", -1),
            ("priority_3", True),
            ("latency_ms", 1271),
            ("opus_bitrate", 63),
            ("opus_fallback", 0),
            ("clock_sync", "both"),
            ("group_codec", "mp3"),
            ("channel_selection", "stereo"),
        ):
            with (
                self.subTest(key=key, value=value),
                self.assertRaises(PlayerCommandFailed),
            ):
                await self.player.set_option(key, value)
        self.client.set_settings.assert_not_awaited()
        self.client.set_codec.assert_not_awaited()
        self.client.set_source_priority.assert_not_awaited()
        self.client.get_node.return_value = None
        with self.assertRaises(PlayerUnavailableError):
            await self.player.set_option("opus_bitrate", 128)
