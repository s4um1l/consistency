"""Tests for Chapter 01: Single Leader Replication."""

from __future__ import annotations

import asyncio
import unittest

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node

from chapters.ch01_single_leader.leader import ReplicationMode, SingleLeaderNode


def make_cluster(
    mode: ReplicationMode = ReplicationMode.ASYNC,
) -> tuple[Network, dict[str, SingleLeaderNode]]:
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)
    ids = ["leader", "follower1", "follower2"]
    nodes = {}
    for nid in ids:
        peers = [p for p in ids if p != nid]
        nodes[nid] = SingleLeaderNode(
            nid, net, peers, net.event_log,
            is_leader=(nid == "leader"),
            replication_mode=mode,
        )
    return net, nodes


class TestSingleLeaderAsync(unittest.TestCase):
    def test_leader_accepts_writes(self):
        async def _test():
            net, nodes = make_cluster(ReplicationMode.ASYNC)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await nodes["leader"].send(
                "leader", "client_write", key="x", value=42,
            )
            await asyncio.sleep(0.2)

            self.assertEqual(nodes["leader"].data["x"], 42)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_followers_replicate(self):
        async def _test():
            net, nodes = make_cluster(ReplicationMode.ASYNC)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await nodes["leader"].send(
                "leader", "client_write", key="x", value=42,
            )
            await asyncio.sleep(0.3)

            self.assertEqual(nodes["follower1"].data.get("x"), 42)
            self.assertEqual(nodes["follower2"].data.get("x"), 42)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_follower_rejects_writes(self):
        async def _test():
            net, nodes = make_cluster(ReplicationMode.ASYNC)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await nodes["follower1"].send(
                "follower1", "client_write", key="x", value=99,
            )
            await asyncio.sleep(0.2)

            # follower should not have accepted the write locally
            self.assertNotIn("x", nodes["follower1"].data)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_read_from_any_node(self):
        async def _test():
            net, nodes = make_cluster(ReplicationMode.ASYNC)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # write then wait for replication
            await nodes["leader"].send(
                "leader", "client_write", key="y", value="hello",
            )
            await asyncio.sleep(0.3)

            # read from follower
            self.assertEqual(nodes["follower1"].data.get("y"), "hello")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestSingleLeaderSync(unittest.TestCase):
    def test_sync_replication_all_followers_get_data(self):
        async def _test():
            net, nodes = make_cluster(ReplicationMode.SYNC)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await nodes["leader"].send(
                "leader", "client_write", key="z", value=100,
            )
            await asyncio.sleep(0.3)

            self.assertEqual(nodes["leader"].data.get("z"), 100)
            self.assertEqual(nodes["follower1"].data.get("z"), 100)
            self.assertEqual(nodes["follower2"].data.get("z"), 100)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_sync_blocked_by_partition(self):
        """If a follower is partitioned, sync writes can't complete."""
        async def _test():
            net, nodes = make_cluster(ReplicationMode.SYNC)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # partition one follower
            net.partition("leader", "follower2")

            await nodes["leader"].send(
                "leader", "client_write", key="blocked", value=True,
            )
            await asyncio.sleep(0.3)

            # leader has the data locally but pending_acks should not be cleared
            self.assertEqual(nodes["leader"].data.get("blocked"), True)
            # follower2 should NOT have the data (partitioned)
            self.assertNotIn("blocked", nodes["follower2"].data)
            # write should still be pending (only 1 of 2 acks received)
            self.assertTrue(len(nodes["leader"].pending_acks) > 0)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


if __name__ == "__main__":
    unittest.main()
