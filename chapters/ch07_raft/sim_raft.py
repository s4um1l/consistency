"""Simulation: Raft consensus — leader election and log replication.

Five nodes elect a leader, then process client commands through the
replicated log.

Run:
    uv run python -m chapters.ch07_raft.sim_raft
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch07_raft.raft import RaftNode, Role


def node_factory(node_id, network, peers, event_log):
    seed = hash(node_id) % 10000
    return RaftNode(
        node_id, network, peers, event_log,
        election_timeout_range=(0.3, 0.6),
        heartbeat_interval=0.1,
        seed=seed,
    )


async def scenario(nodes, network, event_log):
    await asyncio.sleep(0.1)

    print("\n--- Waiting for leader election ---")
    # wait for a leader to emerge
    for _ in range(20):
        await asyncio.sleep(0.2)
        leaders = [nid for nid, n in nodes.items() if n.role == Role.LEADER]
        if leaders:
            print(f"  Leader elected: {leaders[0]} (term {nodes[leaders[0]].current_term})")
            break

    await asyncio.sleep(0.3)

    # find the leader
    leader = None
    for nid, node in nodes.items():
        if node.role == Role.LEADER:
            leader = node
            break

    if not leader:
        print("  No leader elected!")
        return

    # submit client commands
    print(f"\n--- Submitting commands to leader ({leader.node_id}) ---")

    commands = [
        "place_order(id=42, item='Butter Chicken')",
        "assign_driver(order=42, driver='Rajesh')",
        "update_status(order=42, status='dispatched')",
    ]

    for cmd in commands:
        print(f"  Command: {cmd}")
        await leader.send(leader.node_id, "client_command", command=cmd)
        await asyncio.sleep(0.3)

    # wait for replication
    await asyncio.sleep(1.0)

    print(f"\n--- Replicated log state ---")
    for nid, node in sorted(nodes.items()):
        role = node.role.name
        log_len = len(node.log)
        committed = node.commit_index + 1
        applied = len(node.applied_commands)
        print(
            f"  [{nid}] role={role} term={node.current_term} "
            f"log={log_len} committed={committed} applied={applied}"
        )

    print(f"\n--- Applied commands on each node ---")
    for nid, node in sorted(nodes.items()):
        if node.applied_commands:
            for i, cmd in enumerate(node.applied_commands):
                print(f"    [{nid}] [{i}] {cmd}")


async def main():
    print("=" * 60)
    print("Ch07: Raft — Understandable Consensus")
    print("=" * 60)
    print("\nFive nodes. Randomized election timeouts.")
    print("Watch leader election, then log replication.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["node-0", "node-1", "node-2", "node-3", "node-4"],
        scenario=scenario,
        network_config=config,
        duration=6.0,
    )

    print_trace_summary(events)
    export_trace(
        events,
        ["node-0", "node-1", "node-2", "node-3", "node-4"],
        "chapters/ch07_raft/trace_raft.json",
        chapter="ch07", title="Raft — Leader Election & Log Replication",
    )
    print("Trace written to chapters/ch07_raft/trace_raft.json")


if __name__ == "__main__":
    asyncio.run(main())
