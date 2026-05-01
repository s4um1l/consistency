"""Tests for Chapter 00: Foundations infrastructure."""

from __future__ import annotations

import asyncio
import unittest

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network, NetworkConfig
from consistency.node import Node


class EchoNode(Node):
    """Simple node that echoes back any message."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.received: list[Message] = []

    async def on_message(self, msg: Message) -> None:
        self.received.append(msg)
        if msg.msg_type != "echo_reply":
            await self.reply(msg, "echo_reply", echoed=msg.payload)


class TestMessage(unittest.TestCase):
    def test_message_creation(self):
        m = Message(src="a", dst="b", msg_type="test", payload={"x": 1})
        self.assertEqual(m.src, "a")
        self.assertEqual(m.dst, "b")
        self.assertEqual(m.msg_type, "test")
        self.assertEqual(m.payload, {"x": 1})

    def test_message_reply(self):
        m = Message(src="a", dst="b", msg_type="request")
        r = m.reply("response", {"ok": True})
        self.assertEqual(r.src, "b")
        self.assertEqual(r.dst, "a")
        self.assertEqual(r.msg_type, "response")

    def test_message_ids_unique(self):
        m1 = Message(src="a", dst="b", msg_type="t")
        m2 = Message(src="a", dst="b", msg_type="t")
        self.assertNotEqual(m1.msg_id, m2.msg_id)


class TestEventLog(unittest.TestCase):
    def test_record_and_export(self):
        log = EventLog()
        log.record(0.1, "send", "node-a", dst="node-b")
        log.record(0.2, "receive", "node-b", src="node-a")

        dicts = log.to_dicts()
        self.assertEqual(len(dicts), 2)
        self.assertEqual(dicts[0]["event_type"], "send")
        self.assertEqual(dicts[1]["event_type"], "receive")

    def test_events_sorted_by_time(self):
        log = EventLog()
        log.record(0.5, "late", "a")
        log.record(0.1, "early", "a")
        dicts = log.to_dicts()
        self.assertLess(dicts[0]["time"], dicts[1]["time"])


class TestNetwork(unittest.TestCase):
    def test_message_delivery(self):
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.002, seed=1)
            net = Network(config=config)
            net.register("a")
            net.register("b")
            net.start()

            msg = Message(src="a", dst="b", msg_type="hello")
            await net.send(msg)
            received = await asyncio.wait_for(net.receive("b"), timeout=1.0)

            self.assertEqual(received.msg_type, "hello")
            self.assertEqual(received.src, "a")
            await net.stop()

        asyncio.run(_test())

    def test_partition_drops_messages(self):
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.002, seed=1)
            net = Network(config=config)
            net.register("a")
            net.register("b")
            net.start()

            net.partition("a", "b")
            msg = Message(src="a", dst="b", msg_type="hello")
            await net.send(msg)

            result = await net.receive_timeout("b", timeout=0.1)
            self.assertIsNone(result)  # message was dropped due to partition
            await net.stop()

        asyncio.run(_test())

    def test_heal_allows_messages(self):
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.002, seed=1)
            net = Network(config=config)
            net.register("a")
            net.register("b")
            net.start()

            net.partition("a", "b")
            net.heal("a", "b")

            msg = Message(src="a", dst="b", msg_type="hello")
            await net.send(msg)
            received = await asyncio.wait_for(net.receive("b"), timeout=1.0)
            self.assertEqual(received.msg_type, "hello")
            await net.stop()

        asyncio.run(_test())

    def test_isolate_blocks_all(self):
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.002, seed=1)
            net = Network(config=config)
            net.register("a")
            net.register("b")
            net.register("c")
            net.start()

            net.isolate("a")

            await net.send(Message(src="a", dst="b", msg_type="t"))
            await net.send(Message(src="a", dst="c", msg_type="t"))
            await net.send(Message(src="b", dst="a", msg_type="t"))

            r1 = await net.receive_timeout("b", timeout=0.1)
            r2 = await net.receive_timeout("c", timeout=0.1)
            r3 = await net.receive_timeout("a", timeout=0.1)

            self.assertIsNone(r1)
            self.assertIsNone(r2)
            self.assertIsNone(r3)
            await net.stop()

        asyncio.run(_test())


class TestNode(unittest.TestCase):
    def test_node_receives_messages(self):
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.002, seed=1)
            net = Network(config=config)
            node_a = EchoNode("a", net, peers=["b"])
            node_b = EchoNode("b", net, peers=["a"])

            net.start()
            task_a = asyncio.ensure_future(node_a.start())
            task_b = asyncio.ensure_future(node_b.start())

            await node_a.send("b", "hello", greeting="hi")
            await asyncio.sleep(0.3)

            self.assertTrue(len(node_b.received) >= 1)
            self.assertEqual(node_b.received[0].msg_type, "hello")

            # node_b should have echoed back
            self.assertTrue(len(node_a.received) >= 1)
            self.assertEqual(node_a.received[0].msg_type, "echo_reply")

            node_a.crash()
            node_b.crash()
            await net.stop()

        asyncio.run(_test())

    def test_node_crash_stops_processing(self):
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.002, seed=1)
            net = Network(config=config)
            node = EchoNode("a", net)
            net.start()

            task = asyncio.ensure_future(node.start())
            await asyncio.sleep(0.05)
            self.assertTrue(node.running)

            node.crash()
            await asyncio.sleep(0.1)
            self.assertFalse(node.running)
            await net.stop()

        asyncio.run(_test())


if __name__ == "__main__":
    unittest.main()
