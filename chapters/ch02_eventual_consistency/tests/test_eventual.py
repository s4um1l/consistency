"""Tests for Chapter 02: Eventual Consistency."""

from __future__ import annotations

import asyncio
import unittest

from consistency.network import Network, NetworkConfig

from chapters.ch02_eventual_consistency.anti_entropy import EventualNode


def make_cluster(
    n: int = 3, gossip_interval: float = 0.05,
) -> tuple[Network, dict[str, EventualNode]]:
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)
    ids = [f"node-{i}" for i in range(n)]
    nodes = {}
    for nid in ids:
        peers = [p for p in ids if p != nid]
        nodes[nid] = EventualNode(
            nid, net, peers, net.event_log,
            gossip_interval=gossip_interval,
        )
    return net, nodes


class TestEventualConsistency(unittest.TestCase):
    def test_local_write_is_readable(self):
        async def _test():
            net, nodes = make_cluster()
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            nodes["node-0"].write("x", 42)
            self.assertEqual(nodes["node-0"].data["x"]["value"], 42)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_gossip_converges(self):
        async def _test():
            net, nodes = make_cluster(gossip_interval=0.03)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            nodes["node-0"].write("x", "hello")
            await asyncio.sleep(0.5)

            for nid, node in nodes.items():
                self.assertIn("x", node.data, f"{nid} missing key 'x'")
                self.assertEqual(node.data["x"]["value"], "hello")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_lww_higher_timestamp_wins(self):
        async def _test():
            net, nodes = make_cluster(gossip_interval=0.03)
            # give node-0 a clock offset so it has higher timestamps
            nodes["node-0"].clock_offset = 0.01
            nodes["node-1"].clock_offset = -0.01

            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # both write same key — node-0 has higher timestamp
            nodes["node-0"].write("k", "from-0")
            nodes["node-1"].write("k", "from-1")

            await asyncio.sleep(0.5)

            # node-0's write should win because it has higher timestamp
            for node in nodes.values():
                self.assertEqual(node.data["k"]["value"], "from-0")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_partition_prevents_sync(self):
        async def _test():
            net, nodes = make_cluster(gossip_interval=0.03)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # partition node-0 from everyone
            net.isolate("node-0")

            nodes["node-0"].write("isolated_key", "value")
            await asyncio.sleep(0.3)

            # other nodes should NOT have the key
            self.assertNotIn("isolated_key", nodes["node-1"].data)
            self.assertNotIn("isolated_key", nodes["node-2"].data)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_convergence_after_partition_heals(self):
        async def _test():
            net, nodes = make_cluster(gossip_interval=0.03)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            net.isolate("node-0")
            nodes["node-0"].write("key", "during_partition")
            await asyncio.sleep(0.2)

            # heal and wait for gossip
            net.reconnect("node-0")
            await asyncio.sleep(0.5)

            for node in nodes.values():
                self.assertIn("key", node.data)
                self.assertEqual(node.data["key"]["value"], "during_partition")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


if __name__ == "__main__":
    unittest.main()
