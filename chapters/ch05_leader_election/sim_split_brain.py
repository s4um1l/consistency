"""Simulation: Split-brain — two nodes both think they're leader.

A network partition splits the cluster. Each side elects its own leader.
When the partition heals, there are two leaders. Fencing tokens prevent
the stale leader from causing damage.

Run:
    uv run python -m chapters.ch05_leader_election.sim_split_brain
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch05_leader_election.bully import BullyNode
from chapters.ch05_leader_election.fencing import FencedResource, FencingTokenGenerator


async def scenario(nodes, network, event_log):
    await asyncio.sleep(0.1)

    # node-4 starts as leader
    print("\n--- Initial: node-4 is leader ---")
    leader = nodes["node-4"]
    await leader._declare_victory()
    await asyncio.sleep(0.5)

    # set up fencing
    token_gen = FencingTokenGenerator()
    resource = FencedResource("order_database")
    leader_token = token_gen.issue()
    print(f"  node-4 gets fencing token: {leader_token}")

    # leader writes with token
    resource.write("order_42", "confirmed", leader_token)
    print(f"  node-4 writes order_42=confirmed (token={leader_token})")

    # PARTITION: split into {node-0,1,2} and {node-3,4}
    print("\n--- Network partition: {0,1,2} | {3,4} ---")
    for a in ["node-0", "node-1", "node-2"]:
        for b in ["node-3", "node-4"]:
            network.partition(a, b)

    await asyncio.sleep(1.0)

    # the {0,1,2} side detects leader (node-4) is gone
    print("\n--- Side {0,1,2}: detects leader timeout, starts election ---")
    await asyncio.sleep(0.8)

    # check: do we have two leaders?
    leaders = [
        nid for nid, n in nodes.items()
        if n.running and n.leader == n.node_id
    ]
    print(f"\n  Active leaders: {leaders}")
    if len(leaders) > 1:
        print("  SPLIT BRAIN! Multiple leaders detected!")

    # new leader gets a new (higher) fencing token
    new_leader_id = max(
        nid for nid in ["node-0", "node-1", "node-2"]
        if nodes[nid].leader == nodes[nid].node_id
    ) if any(
        nodes[nid].leader == nodes[nid].node_id
        for nid in ["node-0", "node-1", "node-2"]
    ) else None

    if new_leader_id:
        new_token = token_gen.issue()
        print(f"\n  {new_leader_id} gets new fencing token: {new_token}")

        # new leader writes with new token
        ok = resource.write("order_42", "dispatched", new_token)
        print(f"  {new_leader_id} writes order_42=dispatched (token={new_token}): {'OK' if ok else 'REJECTED'}")

    # heal partition
    print("\n--- Partition healed ---")
    network.heal_all()
    await asyncio.sleep(0.5)

    # old leader (node-4) tries to write with stale token
    print(f"\n  node-4 (stale leader) tries to write with token={leader_token}")
    ok = resource.write("order_42", "old_value", leader_token)
    print(f"  Result: {'OK' if ok else 'REJECTED — stale fencing token!'}")

    if resource.rejected_ops:
        print(f"\n  Fencing prevented damage:")
        for op in resource.rejected_ops:
            print(f"    Rejected: {op['key']}={op['value']} "
                  f"(token={op['token']} < required={op['required']})")

    print(f"\n  Final value: order_42 = {resource.read('order_42')}")
    print(f"  Highest fencing token: {resource.highest_token}")


def node_factory(node_id, network, peers, event_log):
    return BullyNode(
        node_id, network, peers, event_log,
        heartbeat_interval=0.15,
        election_timeout=0.2,
    )


async def main():
    print("=" * 60)
    print("Ch05: Split Brain + Fencing Tokens")
    print("=" * 60)
    print("\nPartition splits the cluster. Two leaders emerge.")
    print("Fencing tokens prevent the stale leader from corrupting data.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["node-0", "node-1", "node-2", "node-3", "node-4"],
        scenario=scenario,
        network_config=config,
        duration=5.0,
    )

    print_trace_summary(events)
    export_trace(
        events,
        ["node-0", "node-1", "node-2", "node-3", "node-4"],
        "chapters/ch05_leader_election/trace_split_brain.json",
        chapter="ch05", title="Split Brain + Fencing Tokens",
    )


if __name__ == "__main__":
    asyncio.run(main())
