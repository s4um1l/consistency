"""Tests for Chapter 07: Raft."""

from __future__ import annotations

import asyncio
import unittest

from consistency.network import Network, NetworkConfig
from chapters.ch07_raft.raft import RaftNode, Role


def make_cluster(
    n: int = 5,
    election_timeout: tuple[float, float] = (0.15, 0.3),
    heartbeat: float = 0.05,
) -> tuple[Network, dict[str, RaftNode]]:
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)
    ids = [f"node-{i}" for i in range(n)]
    nodes = {}
    for i, nid in enumerate(ids):
        peers = [p for p in ids if p != nid]
        nodes[nid] = RaftNode(
            nid, net, peers, net.event_log,
            election_timeout_range=election_timeout,
            heartbeat_interval=heartbeat,
            seed=i * 100 + 42,
        )
    return net, nodes


class TestRaftElection(unittest.TestCase):
    def test_leader_elected(self):
        """A leader should be elected within a reasonable time."""
        async def _test():
            net, nodes = make_cluster()
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await asyncio.sleep(1.5)

            leaders = [n for n in nodes.values() if n.role == Role.LEADER]
            self.assertGreaterEqual(len(leaders), 1, "No leader elected")

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_at_most_one_leader_per_term(self):
        """Safety: at most one leader per term."""
        async def _test():
            net, nodes = make_cluster()
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await asyncio.sleep(1.5)

            # group leaders by term
            leaders_by_term: dict[int, list[str]] = {}
            for nid, n in nodes.items():
                if n.role == Role.LEADER:
                    term = n.current_term
                    if term not in leaders_by_term:
                        leaders_by_term[term] = []
                    leaders_by_term[term].append(nid)

            for term, leaders in leaders_by_term.items():
                self.assertLessEqual(
                    len(leaders), 1,
                    f"Term {term} has multiple leaders: {leaders}",
                )

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestRaftLogReplication(unittest.TestCase):
    def test_command_replicated(self):
        """A command submitted to the leader should be replicated to followers."""
        async def _test():
            net, nodes = make_cluster()
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            # wait for leader
            await asyncio.sleep(1.0)
            leader = next((n for n in nodes.values() if n.role == Role.LEADER), None)
            self.assertIsNotNone(leader, "No leader elected")

            # submit command
            await leader.send(
                leader.node_id, "client_command",
                command="test_command",
            )
            await asyncio.sleep(1.0)

            # leader should have the command in log
            self.assertTrue(len(leader.log) >= 1)
            self.assertEqual(leader.log[0].command, "test_command")

            # majority should have replicated
            replicated = sum(
                1 for n in nodes.values()
                if len(n.log) >= 1 and n.log[0].command == "test_command"
            )
            majority = len(nodes) // 2 + 1
            self.assertGreaterEqual(replicated, majority)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_committed_command_applied(self):
        """Committed commands should be applied to the state machine."""
        async def _test():
            net, nodes = make_cluster()
            net.start()
            tasks = [asyncio.ensure_future(n.start()) for n in nodes.values()]

            await asyncio.sleep(1.0)
            leader = next((n for n in nodes.values() if n.role == Role.LEADER), None)
            self.assertIsNotNone(leader)

            await leader.send(
                leader.node_id, "client_command",
                command="apply_me",
            )
            await asyncio.sleep(1.5)

            # leader should have applied the command
            self.assertIn("apply_me", leader.applied_commands)

            for n in nodes.values():
                n.running = False
            await net.stop()

        asyncio.run(_test())


if __name__ == "__main__":
    unittest.main()
