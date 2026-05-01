"""Tests for Chapter 05: Leader Election."""

from __future__ import annotations

import asyncio
import unittest

from consistency.network import Network, NetworkConfig

from chapters.ch05_leader_election.bully import BullyNode
from chapters.ch05_leader_election.fencing import FencedResource, FencingTokenGenerator


class TestBullyElection(unittest.TestCase):
    def test_election_reaches_agreement(self):
        """All nodes eventually agree on a leader."""
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
            net = Network(config=config)
            ids = ["node-0", "node-1", "node-2"]
            nodes = {}
            for nid in ids:
                peers = [p for p in ids if p != nid]
                nodes[nid] = BullyNode(
                    nid, net, peers, net.event_log,
                    heartbeat_interval=0.1, election_timeout=0.15,
                )
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # trigger election
            await nodes["node-0"].start_election()
            await asyncio.sleep(1.0)

            # all nodes should agree on a leader, and that leader should be alive
            leaders = set(n.leader for n in nodes.values() if n.leader is not None)
            self.assertEqual(len(leaders), 1, f"Nodes disagree on leader: {leaders}")
            leader = leaders.pop()
            self.assertTrue(nodes[leader].running, "Elected leader is not running")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_new_leader_after_crash(self):
        """After leader crashes, surviving nodes elect a new leader."""
        async def _test():
            config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
            net = Network(config=config)
            ids = ["node-0", "node-1", "node-2"]
            nodes = {}
            for nid in ids:
                peers = [p for p in ids if p != nid]
                nodes[nid] = BullyNode(
                    nid, net, peers, net.event_log,
                    heartbeat_interval=0.1, election_timeout=0.15,
                )
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # node-2 becomes leader
            await nodes["node-2"]._declare_victory()
            await asyncio.sleep(0.3)

            # crash node-2
            nodes["node-2"].crash()
            net.isolate("node-2")

            # wait for timeout detection and re-election
            await asyncio.sleep(1.5)

            # surviving nodes should agree on a new leader that is alive
            alive = {nid: n for nid, n in nodes.items() if n.running}
            leaders = set(n.leader for n in alive.values() if n.leader is not None)
            self.assertEqual(len(leaders), 1, f"Surviving nodes disagree: {leaders}")
            leader = leaders.pop()
            self.assertNotEqual(leader, "node-2", "Dead node should not be leader")
            self.assertIn(leader, alive, "Leader must be an alive node")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestFencingTokens(unittest.TestCase):
    def test_token_monotonically_increases(self):
        gen = FencingTokenGenerator()
        t1 = gen.issue()
        t2 = gen.issue()
        t3 = gen.issue()
        self.assertLess(t1, t2)
        self.assertLess(t2, t3)

    def test_resource_accepts_valid_token(self):
        resource = FencedResource("db")
        self.assertTrue(resource.write("k", "v", fencing_token=1))
        self.assertEqual(resource.read("k"), "v")

    def test_resource_rejects_stale_token(self):
        resource = FencedResource("db")
        resource.write("k", "new_value", fencing_token=5)
        result = resource.write("k", "stale_value", fencing_token=3)
        self.assertFalse(result)
        self.assertEqual(resource.read("k"), "new_value")

    def test_resource_accepts_equal_token(self):
        resource = FencedResource("db")
        resource.write("k", "v1", fencing_token=3)
        self.assertTrue(resource.write("k", "v2", fencing_token=3))

    def test_rejected_ops_logged(self):
        resource = FencedResource("db")
        resource.write("k", "v", fencing_token=5)
        resource.write("k", "stale", fencing_token=2)
        self.assertEqual(len(resource.rejected_ops), 1)
        self.assertEqual(resource.rejected_ops[0]["reason"], "stale_token")


if __name__ == "__main__":
    unittest.main()
