"""Bluetooth settings on a single physical speaker, including a follower."""

from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock

from music_assistant_models.config_entries import ConfigActionResult
from music_assistant_models.errors import ActionUnavailable

from uma import py_uma
from uma.player import UmaPlayer
from uma.py_uma import device_control
from uma.py_uma._generated.bridge_device_pb2 import DeviceReply
from uma.py_uma._runtime import CommandAck


class TestBluetooth(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.node = py_uma.NodeSnapshot(
            7,
            endpoint=py_uma.Endpoint("192.0.2.7"),
            availability=py_uma.Availability.ONLINE,
            role=py_uma.Role.FOLLOWER,
            leader_id=2,
        )
        self.client = Mock(spec=py_uma.UmaClient)
        self.client.get_node.return_value = self.node
        self.client.active_source.return_value = None
        self.runtime = self.client._active.return_value
        self.runtime.discovery.current_watch.return_value = (1, 2)
        self.send = self.runtime.transport.command = AsyncMock()
        self.player = UmaPlayer(Mock(client=self.client, instance_id="uma"), self.node)
        self.reply = DeviceReply()
        self.reply.devices.add(address=bytes.fromhex("AABBCC112233"), connected=True)
        self.reply.devices.add(address=bytes.fromhex("AABBCC445566"), connected=False)
        self.empty = CommandAck(1, py_uma.AckStatus.OK, 0, b"")

    async def test_buttons_use_the_existing_physical_speaker_session(self) -> None:
        self.send.return_value = self.empty
        entries = await self.player.get_config_entries()
        self.send.assert_not_awaited()
        buttons = {e.action_label: e.action for e in entries if e.action}
        for label, command in (
            ("Start pairing", "pairing-on"),
            ("Stop pairing", "pairing-off"),
        ):
            result = await self.player.handle_config_action(buttons[label])
            self.assertIsInstance(result, ConfigActionResult)
            self.assertEqual(
                self.send.await_args.args,
                (7, self.node.endpoint, device_control.command(command)),
            )
            self.assertEqual(self.send.await_args.kwargs["expected_watch"], (1, 2))

    async def test_refresh_and_forget_only_listed_device(self) -> None:
        self.send.side_effect = [
            replace(self.empty, application=self.reply.SerializeToString()),
            self.empty,
        ]
        await self.player.handle_config_action("uma_paired_devices")
        self.assertEqual(
            self.send.await_args.args[2], device_control.command("devices")
        )
        buttons = [e for e in await self.player.get_config_entries() if e.destructive]
        self.assertEqual(len(buttons), 2)
        self.assertIn("aa:bb:cc:11:22:33 (connected)", buttons[0].label)
        self.assertIn("(disconnected)", buttons[1].label)
        with self.assertRaises(ActionUnavailable):
            await self.player.handle_config_action("uma_forget_aa:bb:cc:00:00:00")
        await self.player.handle_config_action(buttons[0].action)
        self.assertEqual(
            self.send.await_args.args[2],
            device_control.command("forget", address="aa:bb:cc:11:22:33"),
        )
        self.assertEqual(
            [e for e in await self.player.get_config_entries() if e.destructive],
            buttons[1:],
        )
        self.player.update_node(
            replace(self.node, availability=py_uma.Availability.OFFLINE)
        )
        with self.assertRaises(ActionUnavailable):
            await self.player.handle_config_action(buttons[1].action)
        with self.assertRaises(ActionUnavailable):
            await self.player.handle_config_action("factory-reset")
        self.assertEqual(self.send.await_count, 2)

    async def test_pairing_change_refreshes_a_visible_list(self) -> None:
        self.send.side_effect = [
            replace(self.empty, application=self.reply.SerializeToString()),
            self.empty,
        ]
        await self.player.handle_config_action("uma_paired_devices")
        entries = await self.player.handle_config_action("uma_pairing_open")
        self.assertIsInstance(entries, list)
        self.assertFalse(any(e.destructive for e in entries))

    async def test_actions_after_provider_unload(self) -> None:
        self.client._active.side_effect = RuntimeError("closed")
        with self.assertRaises(ActionUnavailable):
            await self.player.handle_config_action("uma_pairing_open")
        self.send.assert_not_awaited()

    async def test_unavailable_refused_or_malformed(self) -> None:
        self.runtime.discovery.current_watch.return_value = None
        with self.assertRaises(ActionUnavailable):
            await self.player.handle_config_action("uma_pairing_open")
        self.send.assert_not_awaited()
        self.runtime.discovery.current_watch.return_value = (1, 3)
        for failure in (
            replace(self.empty, status=py_uma.AckStatus.NOT_SUPPORTED),
            replace(self.empty, application=b"\xff"),
            replace(self.empty, application=DeviceReply(error=259).SerializeToString()),
        ):
            self.send.return_value = failure
            with self.assertRaises(ActionUnavailable):
                await self.player.handle_config_action("uma_paired_devices")
        self.send.side_effect = TimeoutError
        with self.assertRaises(ActionUnavailable):
            await self.player.handle_config_action("uma_pairing_open")
