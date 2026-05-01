"""Tests for Chapter 06: Paxos."""

from __future__ import annotations

import asyncio
import unittest

from consistency.network import Network, NetworkConfig
from chapters.ch06_paxos.paxos import PaxosNode


def make_cluster(n: int = 5) -> tuple[Network, dict[str, PaxosNode]]:
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)
    ids = [f"node-{i}" for i in range(n)]
    nodes = {}
    for nid in ids:
        peers = [p for p in ids if p != nid]
        nodes[nid] = PaxosNode(nid, net, peers, net.event_log)
    return net, nodes


class TestPaxosConsensus(unittest.TestCase):
    def test_single_proposer_reaches_consensus(self):
        """One proposer should get consensus from a majority."""
        async def _test():
            net, nodes = make_cluster(5)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await nodes["node-0"].propose("value_A")
            await asyncio.sleep(0.3)

            # proposer should have decided
            self.assertTrue(nodes["node-0"].decided)
            self.assertEqual(nodes["node-0"].decided_value, "value_A")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_consensus_survives_minority_failure(self):
        """Consensus works even if 2 of 5 nodes are unreachable."""
        async def _test():
            net, nodes = make_cluster(5)
            net.start()

            # isolate 2 nodes (minority)
            net.isolate("node-3")
            net.isolate("node-4")

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await nodes["node-0"].propose("value_B")
            await asyncio.sleep(0.3)

            # should still reach consensus with 3 of 5
            self.assertTrue(nodes["node-0"].decided)
            self.assertEqual(nodes["node-0"].decided_value, "value_B")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_safety_no_two_values_decided(self):
        """Even with competing proposers, at most one value can be decided."""
        async def _test():
            net, nodes = make_cluster(5)
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # two competing proposers
            await asyncio.gather(
                nodes["node-0"].propose("value_X"),
                nodes["node-1"].propose("value_Y"),
            )
            await asyncio.sleep(0.5)

            # collect all decided values
            decided_values = set()
            for n in nodes.values():
                if n.decided:
                    decided_values.add(n.decided_value)

            # at most one value should be decided
            self.assertLessEqual(
                len(decided_values), 1,
                f"Safety violation! Multiple values decided: {decided_values}",
            )

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_majority_required(self):
        """Cannot reach consensus without a majority of acceptors."""
        async def _test():
            net, nodes = make_cluster(5)
            net.start()

            # isolate 3 nodes — only 2 remain (not a majority of 5)
            net.isolate("node-2")
            net.isolate("node-3")
            net.isolate("node-4")

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await nodes["node-0"].propose("value_C")
            await asyncio.sleep(0.3)

            # should NOT have decided (only 2 of 5 available)
            self.assertFalse(nodes["node-0"].decided)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


if __name__ == "__main__":
    unittest.main()
