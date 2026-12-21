"""Rename a physical Uma speaker with a one-shot MA setup form."""

import asyncio
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock

from music_assistant.models.setup_flow import (
    SetupFlowContext,
    SetupFlowError,
    SetupSession,
)
from music_assistant_models.enums import FlowStepType

from uma import py_uma
from uma.player import UmaPlayer
from uma.py_uma import device_control
from uma.py_uma._runtime import CommandAck


class TestRename(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.node = py_uma.NodeSnapshot(
            7,
            name="Den",
            endpoint=py_uma.Endpoint("192.0.2.7"),
            availability=py_uma.Availability.ONLINE,
            role=py_uma.Role.FOLLOWER,
            leader_id=2,
        )
        client = Mock(spec=py_uma.UmaClient)
        client.get_node.return_value = self.node
        client.active_source.return_value = None
        runtime = client._active.return_value
        runtime.discovery.current_watch.return_value = (1, 2)
        self.send = runtime.transport.command = AsyncMock(
            return_value=CommandAck(1, py_uma.AckStatus.OK, 0, b"")
        )
        self.player = UmaPlayer(Mock(client=client, instance_id="uma"), self.node)
        self.player.set_player(Mock())
        self.finish = AsyncMock(return_value={"player_id": self.player.protocol_id})
        self.session = SetupSession(
            self.player.mass,
            "rename",
            SetupFlowContext(
                kind="reconfigure",
                reason="user",
                domain="uma",
                player_id=self.player.protocol_id,
            ),
            self.finish,
        )

    async def start(self) -> asyncio.Task:
        task = asyncio.create_task(self.player.run_setup_flow(self.session))
        await asyncio.sleep(0)
        self.assertEqual(self.session.current_step.type, FlowStepType.FORM)
        self.assertEqual(self.session.current_step.entries[0].default_value, "Den")
        self.send.assert_not_awaited()
        return task

    async def test_invalid_then_rename_follower(self) -> None:
        task = await self.start()
        self.assertTrue(self.player.has_setup_flow)
        for value in ("ä" * 16, "a\tb", "   "):
            self.session.handle_submit({"uma_speaker_name": value})
            await asyncio.sleep(0)
            self.assertTrue(self.session.current_step.errors)
            self.send.assert_not_awaited()
        name = "ä" * 15 + "1"
        self.session.handle_submit({"uma_speaker_name": name})
        await task
        self.assertEqual(
            self.send.await_args.args,
            (7, self.node.endpoint, device_control.command("set-name", name=name)),
        )
        self.assertEqual(self.send.await_args.kwargs["expected_watch"], (1, 2))
        self.finish.assert_awaited_once_with(self.session, {})
        self.assertEqual(self.player.name, "Den")
        self.player.update_node(replace(self.node, name=name))
        self.assertEqual(self.player.name, name)
        self.send.assert_awaited_once()

    async def test_noop(self) -> None:
        task = await self.start()
        self.session.handle_submit({"uma_speaker_name": "Den"})
        await task
        self.send.assert_not_awaited()

    async def test_concurrent_change(self) -> None:
        task = await self.start()
        self.player.update_node(replace(self.node, name="Hall"))
        self.session.handle_submit({"uma_speaker_name": "Room"})
        with self.assertRaises(SetupFlowError):
            await task
        self.send.assert_not_awaited()
        self.finish.assert_not_awaited()

    async def test_detached_while_rename_form_is_open(self) -> None:
        task = await self.start()
        self.player.set_player(None)
        self.session.handle_submit({"uma_speaker_name": "Room"})
        with self.assertRaises(SetupFlowError):
            await task
        self.send.assert_not_awaited()
        self.finish.assert_not_awaited()

    async def test_unconfirmed_is_not_replayed(self) -> None:
        task = await self.start()
        self.send.side_effect = TimeoutError
        self.session.handle_submit({"uma_speaker_name": "Room"})
        with self.assertRaises(SetupFlowError):
            await task
        self.send.assert_awaited_once()
        self.finish.assert_not_awaited()
        self.player.update_node(
            replace(self.node, availability=py_uma.Availability.OFFLINE)
        )
        self.assertFalse(self.player.has_setup_flow)
