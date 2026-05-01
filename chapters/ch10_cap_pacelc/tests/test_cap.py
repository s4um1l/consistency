"""Tests for Chapter 10: CAP Theorem and PACELC."""

from __future__ import annotations

import asyncio
import unittest

from consistency.network import Network, NetworkConfig

from chapters.ch10_cap_pacelc.cap_nodes import CPNode, APNode


def make_cp_cluster(
    num_nodes: int = 3,
) -> tuple[Network, dict[str, CPNode]]:
    """Create a CP cluster with quorum = majority."""
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)

    node_ids = [f"n-{i}" for i in range(num_nodes)]
    nodes: dict[str, CPNode] = {}
    for nid in node_ids:
        peers = [p for p in node_ids if p != nid]
        node = CPNode(nid, net, peers, event_log=net.event_log)
        node.configure_quorum(num_nodes)
        nodes[nid] = node

    return net, nodes


def make_ap_cluster(
    num_nodes: int = 3,
) -> tuple[Network, dict[str, APNode]]:
    """Create an AP cluster."""
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)

    node_ids = [f"n-{i}" for i in range(num_nodes)]
    nodes: dict[str, APNode] = {}
    for nid in node_ids:
        peers = [p for p in node_ids if p != nid]
        node = APNode(nid, net, peers, event_log=net.event_log)
        nodes[nid] = node

    return net, nodes


# ── CP Tests ────────────────────────────────────────────────────────


class TestCPNodeRejectsWritesDuringPartition(unittest.TestCase):
    def test_minority_write_rejected(self):
        """CP node in minority partition rejects writes (can't reach quorum)."""
        async def _test():
            net, nodes = make_cp_cluster(3)
            net.start()

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]
            await asyncio.sleep(0.1)

            # Isolate n-2 from everyone
            net.partition("n-2", "n-0")
            net.partition("n-2", "n-1")

            await asyncio.sleep(0.1)

            # n-2 tries to write — should fail (only itself = 1, need 2)
            ok = await nodes["n-2"].handle_write("key", "value")
            self.assertFalse(ok, "CP node in minority should reject writes")
            self.assertEqual(len(nodes["n-2"].rejected_writes), 1)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestCPNodeAcceptsWriteWithQuorum(unittest.TestCase):
    def test_majority_write_accepted(self):
        """CP node in majority partition accepts writes."""
        async def _test():
            net, nodes = make_cp_cluster(3)
            net.start()

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]
            await asyncio.sleep(0.1)

            # Isolate n-2 from everyone (n-0 and n-1 still connected)
            net.partition("n-2", "n-0")
            net.partition("n-2", "n-1")

            await asyncio.sleep(0.1)

            # n-0 writes — should succeed (n-0 + n-1 = quorum of 2)
            ok = await nodes["n-0"].handle_write("key", "majority-value")
            self.assertTrue(ok, "CP node in majority should accept writes")
            self.assertEqual(nodes["n-0"].data.get("key"), "majority-value")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestCPNodeConsistentAfterHeal(unittest.TestCase):
    def test_nodes_converge_after_partition_heals(self):
        """After partition heals, CP nodes sync to the same consistent state."""
        async def _test():
            net, nodes = make_cp_cluster(3)
            net.start()

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]
            await asyncio.sleep(0.1)

            # Write before partition
            ok = await nodes["n-0"].handle_write("key", "original")
            self.assertTrue(ok)
            await asyncio.sleep(0.2)

            # Partition n-2
            net.partition("n-2", "n-0")
            net.partition("n-2", "n-1")
            await asyncio.sleep(0.1)

            # Write from majority side
            ok = await nodes["n-0"].handle_write("key", "updated")
            self.assertTrue(ok)
            await asyncio.sleep(0.1)

            # n-2 is stale
            self.assertNotEqual(nodes["n-2"].data.get("key"), "updated")

            # Heal partition
            net.heal("n-2", "n-0")
            net.heal("n-2", "n-1")

            # Sync
            await nodes["n-2"].request_sync()
            await asyncio.sleep(0.3)

            # All nodes should agree
            self.assertEqual(nodes["n-0"].data.get("key"), "updated")
            self.assertEqual(nodes["n-1"].data.get("key"), "updated")
            self.assertEqual(nodes["n-2"].data.get("key"), "updated")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


# ── AP Tests ────────────────────────────────────────────────────────


class TestAPNodeAcceptsWritesDuringPartition(unittest.TestCase):
    def test_partitioned_write_accepted(self):
        """AP node always accepts writes, even when partitioned."""
        async def _test():
            net, nodes = make_ap_cluster(3)
            net.start()

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]
            await asyncio.sleep(0.1)

            # Isolate n-2
            net.partition("n-2", "n-0")
            net.partition("n-2", "n-1")
            await asyncio.sleep(0.1)

            # n-2 writes — should always succeed
            ok = await nodes["n-2"].handle_write("key", "ap-value")
            self.assertTrue(ok, "AP node should always accept writes")
            self.assertEqual(nodes["n-2"].data.get("key"), "ap-value")
            self.assertEqual(len(nodes["n-2"].rejected_writes), 0)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestAPNodeServesStaleReadsDuringPartition(unittest.TestCase):
    def test_stale_reads_during_partition(self):
        """AP node may serve stale reads during partition."""
        async def _test():
            net, nodes = make_ap_cluster(3)
            net.start()

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]
            await asyncio.sleep(0.1)

            # Write from n-0 before partition
            await nodes["n-0"].handle_write("key", "v1")
            await asyncio.sleep(0.2)

            # Partition n-2
            net.partition("n-2", "n-0")
            net.partition("n-2", "n-1")
            await asyncio.sleep(0.1)

            # Write new value from n-0 (majority side)
            await nodes["n-0"].handle_write("key", "v2")
            await asyncio.sleep(0.1)

            # n-2 should still see the old value (stale read)
            stale_value = nodes["n-2"].read("key")
            current_value = nodes["n-0"].read("key")
            self.assertEqual(current_value, "v2")
            self.assertNotEqual(stale_value, "v2",
                "AP node should serve stale reads during partition")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestAPNodeConvergesAfterHeal(unittest.TestCase):
    def test_gossip_convergence(self):
        """After partition heals, AP nodes converge via gossip (LWW)."""
        async def _test():
            net, nodes = make_ap_cluster(3)
            net.start()

            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]
            await asyncio.sleep(0.1)

            # Write different values from both sides during partition
            await nodes["n-0"].handle_write("key", "v1")
            await asyncio.sleep(0.2)

            net.partition("n-2", "n-0")
            net.partition("n-2", "n-1")
            await asyncio.sleep(0.1)

            # Both sides write
            await nodes["n-0"].handle_write("key", "majority-val")
            await asyncio.sleep(0.05)
            await nodes["n-2"].handle_write("key", "minority-val")
            await asyncio.sleep(0.1)

            # Heal
            net.heal("n-2", "n-0")
            net.heal("n-2", "n-1")

            # Wait for gossip convergence
            await asyncio.sleep(1.0)

            # All nodes should agree (LWW picks the latest timestamp)
            vals = {nid: n.read("key") for nid, n in nodes.items()}
            unique_vals = set(vals.values())
            self.assertEqual(len(unique_vals), 1,
                f"AP nodes should converge after heal, got {vals}")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestCPvsAPWriteRejectionCount(unittest.TestCase):
    def test_cp_rejects_ap_never_rejects(self):
        """Under the same partition, CP rejects writes while AP never does."""
        async def _test():
            # CP cluster
            cp_net, cp_nodes = make_cp_cluster(3)
            cp_net.start()
            cp_tasks = [asyncio.ensure_future(n.start()) for n in cp_nodes.values()]
            await asyncio.sleep(0.1)

            # AP cluster
            ap_net, ap_nodes = make_ap_cluster(3)
            ap_net.start()
            ap_tasks = [asyncio.ensure_future(n.start()) for n in ap_nodes.values()]
            await asyncio.sleep(0.1)

            # Partition both clusters the same way
            for net in [cp_net, ap_net]:
                net.partition("n-2", "n-0")
                net.partition("n-2", "n-1")
            await asyncio.sleep(0.1)

            # Write from minority side in both
            cp_ok = await cp_nodes["n-2"].handle_write("key", "val")
            ap_ok = await ap_nodes["n-2"].handle_write("key", "val")

            self.assertFalse(cp_ok, "CP should reject from minority")
            self.assertTrue(ap_ok, "AP should always accept")

            for n in list(cp_nodes.values()) + list(ap_nodes.values()):
                n.running = False
            await cp_net.stop()
            await ap_net.stop()

        asyncio.run(_test())


if __name__ == "__main__":
    unittest.main()
