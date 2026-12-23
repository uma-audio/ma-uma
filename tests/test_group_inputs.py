"""Group input ranking, including a real Conductor exchange on loopback."""

import asyncio
import socket
import time
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from music_assistant_models.enums import PlayerFeature
from music_assistant_models.errors import PlayerCommandFailed

from uma.group_inputs import GROUP_INPUT, watch_inputs
from uma.player import UmaPlayer
from uma.py_uma import (
    AckStatus,
    Availability,
    ChannelSelection,
    Endpoint,
    GroupMember,
    NodeSettings,
    NodeSnapshot,
    Role,
    UmaClient,
    conductor,
)
from uma.py_uma.diagnostics import DiagnosticTopic

pb = conductor.pb
KITCHEN = pb.GroupInput(node=1, source=1, node_name="Kitchen", name="usb", ready=True)
HALL = pb.GroupInput(node=2, source=1, node_name="Hall", name="usb")
HTTP = pb.GroupInput(node=1, source=3, node_name="Kitchen", name="http")
INPUTS = (KITCHEN, HALL, HTTP)
WATCH = (7, 1)


def page(sequence, inputs=INPUTS, **kwargs):
    fields = {
        "sequence": sequence,
        "revision": 12,
        "complete": True,
        "total": 3,
        "inputs": inputs,
    }
    return pb.GroupInputs(**(fields | kwargs)).SerializeToString()


class TestGroupInputs(IsolatedAsyncioTestCase):
    def setUp(self):
        node = NodeSnapshot(
            1,
            endpoint=Endpoint("127.0.0.1"),
            role=Role.LEADER,
            single_speaker=False,
            availability=Availability.ONLINE,
            members=(GroupMember(2),),
        )
        self.client = Mock()
        self.client.get_node.return_value = node
        self.client.active_source.return_value = None
        self.client._directory.observe.return_value.watch = WATCH
        self.runtime = self.client._active()
        self.runtime.discovery.current_watch.return_value = WATCH
        self.runtime.transport.command = self.command = AsyncMock()
        self.player = UmaPlayer(Mock(instance_id="uma", client=self.client), node)
        self.addCleanup(self.player.group_inputs.clear)

    def send(self, *args, watch=WATCH, **kwargs):
        self.player.group_inputs.receive(watch, page(*args, **kwargs), time.monotonic())

    def choice(self, index):
        return self.player.options[0].options[index].value

    async def test_node_settings_and_input_order_refresh_independently(self):
        self.send(1)
        before = self.player.options[0]
        self.player.update_node(
            replace(
                self.player.node,
                settings=NodeSettings(channel_selection=ChannelSelection.LEFT),
            )
        )
        self.assertIn(before, self.player.options)
        self.assertIn("channel_selection", {o.key for o in self.player.options})
        self.send(2, custom=True, revision=13)
        self.assertEqual(len(self.player.options), 2)
        self.player.group_inputs.clear()
        self.assertEqual([o.key for o in self.player.options], ["channel_selection"])

    async def test_complete_order_duplicates_loss_and_wrap(self):
        self.send(0xFFFFFFFE, [KITCHEN])
        self.send(0xFFFFFFFF, [HALL, HTTP], offset=1)
        self.send(0xFFFFFFFF, [HALL, HTTP], offset=1)
        self.send(0xFFFFFFFE, [KITCHEN])
        self.assertFalse(self.player.options)
        self.send(0xFFFFFFFF, [KITCHEN])
        self.assertIn(PlayerFeature.OPTIONS, self.player.supported_features)
        choices = self.player.options[0].options
        self.assertEqual(
            [o.name for o in choices],
            ["Use speaker priorities", "Kitchen · USB", "Hall · USB", "Kitchen · HTTP"],
        )
        self.assertEqual(self.player.options[0].value, self.choice(0))
        self.assertNotEqual(self.choice(1), self.choice(2))
        old = self.choice(2)
        self.send(0, revision=13, custom=True)
        self.send(0xFFFFFFFF, revision=12)
        self.assertEqual(self.player.options[0].value, self.choice(1))
        with self.assertRaises(PlayerCommandFailed):
            await self.player.set_option(GROUP_INPUT, old)
        self.command.assert_not_awaited()

    async def test_unusable_snapshots(self):
        self.send(1, [KITCHEN])
        self.send(1, [HALL, HTTP], offset=1, custom=True)
        self.send(1)
        self.assertFalse(self.player.options)
        self.send(2, [KITCHEN, KITCHEN, HALL])
        self.assertFalse(self.player.options)
        self.send(3, complete=False)
        self.send(4, total=89)
        self.send(5, revision=0)
        self.send(6, [KITCHEN, HTTP, pb.GroupInput(node=99, source=1)])
        self.assertFalse(self.player.options)
        self.send(7)
        self.assertTrue(self.player.options)
        self.send(8, complete=False)
        self.assertFalse(self.player.options)

    async def test_late_page_cannot_refresh_an_expired_order(self):
        self.send(100)
        self.player.group_inputs.clear()
        self.send(100)
        self.assertFalse(self.player.options)
        self.send(101)
        stale = self.choice(2)
        self.send(102, [KITCHEN], revision=13)
        with self.assertRaises(PlayerCommandFailed):
            await self.player.set_option(GROUP_INPUT, stale)
        self.command.assert_not_awaited()
        self.send(102, [HALL, HTTP], offset=1, revision=13)
        self.assertNotEqual(stale, self.choice(2))
        self.player.update_node(replace(self.player.node, members=(GroupMember(3),)))
        self.assertFalse(self.player.options)

    async def test_lost_membership_and_reboot(self):
        self.send(200)
        stale = self.choice(1)
        watch = (7, 2)
        self.runtime.discovery.current_watch.return_value = watch
        self.client._directory.observe.return_value.watch = watch
        self.send(1, watch=watch)
        self.send(201)
        with self.assertRaises(PlayerCommandFailed):
            await self.player.set_option(GROUP_INPUT, stale)
        self.command.assert_not_awaited()
        self.player.update_node(
            replace(self.player.node, role=Role.STANDALONE, members=())
        )
        self.assertFalse(self.player.options)

    async def test_rejection_discards_order_and_does_not_retry_new_revision(self):
        for sequence, status in enumerate(
            (AckStatus.INCOMPLETE, AckStatus.STALE_REVISION)
        ):
            self.send(sequence)
            self.command.return_value = Mock(status=status)
            with self.assertRaisesRegex(PlayerCommandFailed, "changed"):
                await self.player.set_option(GROUP_INPUT, self.choice(2))
            self.assertFalse(self.player.options)
        self.assertEqual(self.command.await_count, 2)

    async def test_reset_waits_for_current_group_readback(self):
        self.send(1, custom=True)
        self.command.return_value = Mock(
            status=AckStatus.OK, watch=WATCH, sent_at=time.monotonic()
        )
        task = asyncio.create_task(self.player.set_option(GROUP_INPUT, self.choice(0)))
        await asyncio.sleep(0)
        request = self.command.await_args.args[2]
        self.assertEqual(
            pb.SetGroupInputOrder.FromString(request[1]),
            pb.SetGroupInputOrder(revision=12),
        )
        self.send(2, custom=True)
        self.send(3, watch=(7, 0))
        await asyncio.sleep(0)
        self.assertFalse(task.done())
        self.send(4, revision=23)
        await asyncio.wait_for(task, 1)
        self.assertEqual(self.player.options[0].value, self.choice(0))


class TestConductorGroupInputs(IsolatedAsyncioTestCase):
    async def test_partial_grant_and_page_queued_at_unload(self):
        on_page = Mock()
        state = pb.State(sequence=1, group=pb.Group(followers=[pb.GroupMember(id=2)]))
        grant = pb.TOPIC_GROUP | pb.TOPIC_GROUP_INPUTS
        sub = conductor.Subscription(
            "127.0.0.1",
            4011,
            state=conductor.decode_state(1, state.SerializeToString(), _granted=grant),
            subscribed=True,
            topics=grant,
            granted=grant,
        )
        self.assertNotIn("role", sub.state)
        async with UmaClient(installation_id=42, discover=False) as client:
            wire = client._active().transport._client
            with watch_inputs(client, on_page), patch.object(wire, "_send") as send:
                wire._send_subscribe(sub)
                send.assert_called_once()
                self.assertEqual(sub.topics, pb.TOPIC_GROUP)
                wire._receive_sample(
                    sub, conductor.GROUP_INPUTS, 1, page(1), time.monotonic()
                )
        await asyncio.sleep(0)
        on_page.assert_not_called()

    async def test_shared_subscription_with_device_feed_and_command(self):
        loop = asyncio.get_running_loop()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
            peer.bind(("127.0.0.1", 0))
            peer.setblocking(False)
            endpoint = Endpoint(*peer.getsockname())

            async def receive(expected):
                packet, addr = await loop.sock_recvfrom(peer, conductor.MAX_DATAGRAM)
                kind, client_id, payload = conductor.decode_header(packet)
                self.assertEqual((kind, client_id), (expected, 42))
                return payload, addr

            def send(kind, payload, sender=1):
                peer.sendto(conductor.encode(sender, kind, payload), addr)

            async with (
                asyncio.timeout(4),
                UmaClient(installation_id=42, discover=False) as client,
            ):
                event = asyncio.Event()

                def on_page(node, watch, payload, now):
                    self.assertEqual(node, 1)
                    player.group_inputs.receive(watch, payload, now)
                    event.set()

                with watch_inputs(client, on_page):
                    task = asyncio.create_task(
                        client.connect(endpoint, expected_node_id=1)
                    )
                    raw, addr = await receive(conductor.SUBSCRIBE)
                    sub = pb.Subscribe.FromString(raw)
                    send(
                        conductor.SUBSCRIBE_REPLY,
                        pb.SubscribeReply(
                            session=sub.session, cookie=77, topics=sub.topics
                        ).SerializeToString(),
                    )
                    state = pb.State(
                        sequence=1,
                        revision=1,
                        node=pb.Node(role=pb.ROLE_LEADER, single_speaker=False),
                        group=pb.Group(followers=[pb.GroupMember(id=2)]),
                        sources=pb.Sources(),
                    )
                    send(conductor.STATE, state.SerializeToString())
                    player = UmaPlayer(
                        Mock(instance_id="uma", client=client), await task
                    )
                    self.addCleanup(player.group_inputs.clear)
                    async with client.diagnostics.subscribe(
                        1, DiagnosticTopic.DEVICE
                    ) as feed:
                        raw, route = await receive(conductor.SUBSCRIBE)
                        self.assertEqual(route, addr)
                        request = pb.Subscribe.FromString(raw)
                        self.assertEqual(request.session, sub.session)
                        self.assertEqual(
                            request.topics,
                            conductor.PLAYER_TOPICS
                            | pb.TOPIC_GROUP_INPUTS
                            | pb.TOPIC_DEVICE,
                        )
                        send(
                            conductor.SUBSCRIBE_REPLY,
                            pb.SubscribeReply(
                                session=sub.session, cookie=77, topics=request.topics
                            ).SerializeToString(),
                        )
                        grant = await feed.wait_for_grant(timeout=1)
                        self.assertFalse(grant.denied)
                        send(conductor.GROUP_INPUTS, page(25), sender=99)
                        wrong_version = conductor.HEADER.pack(
                            conductor.MAGIC,
                            conductor.AUDIO_VERSION,
                            conductor.GROUP_INPUTS,
                            0,
                            0,
                            1,
                        )
                        peer.sendto(wrong_version + page(25, revision=99), addr)
                        send(conductor.GROUP_INPUTS, page(1))
                        await event.wait()
                        value = (
                            next(o for o in player.options if o.key == GROUP_INPUT)
                            .options[2]
                            .value
                        )
                        edit = asyncio.create_task(
                            player.set_option(GROUP_INPUT, value)
                        )
                        raw, route = await receive(conductor.COMMAND)
                        self.assertEqual(route, addr)
                        command = pb.Command.FromString(raw)
                        self.assertEqual(
                            command.set_group_input_order,
                            pb.SetGroupInputOrder(
                                revision=12, nodes=[2, 1, 1], sources=[1, 1, 3]
                            ),
                        )
                        send(
                            conductor.GROUP_INPUTS,
                            page(2, [HALL, KITCHEN, HTTP], custom=True, revision=13),
                        )
                        send(
                            conductor.ACK,
                            pb.Ack(
                                request_id=command.request_id, revision=600
                            ).SerializeToString(),
                        )
                        await edit
                        option = next(o for o in player.options if o.key == GROUP_INPUT)
                        self.assertEqual(option.value, option.options[1].value)
                        self.assertEqual(option.options[1].name, "Hall · USB")
