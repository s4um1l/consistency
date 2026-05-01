"""Simulation: Single-decree Paxos — achieving consensus.

Five nodes attempt to agree on which order to process. One proposer
drives consensus. Watch the two phases play out.

Run:
    uv run python -m chapters.ch06_paxos.sim_paxos
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch06_paxos.paxos import PaxosNode


def node_factory(node_id, network, peers, event_log):
    return PaxosNode(node_id, network, peers, event_log)


async def scenario(nodes, network, event_log):
    await asyncio.sleep(0.1)

    print("\n--- Single proposer: node-0 proposes 'process_order_42' ---")
    await nodes["node-0"].propose("process_order_42")
    await asyncio.sleep(0.5)

    print("\n--- Consensus state ---")
    for nid, node in sorted(nodes.items()):
        decided = node.decided
        value = node.decided_value
        print(f"  [{nid}] decided={decided} value={value}")

    decided_nodes = [n for n in nodes.values() if n.decided]
    if decided_nodes:
        values = set(n.decided_value for n in decided_nodes)
        print(f"\n  {len(decided_nodes)}/{len(nodes)} nodes decided")
        print(f"  Agreed value: {values}")
        if len(values) == 1:
            print("  CONSENSUS ACHIEVED!")
    else:
        print("\n  No consensus reached (need more time or fewer failures)")


async def main():
    print("=" * 60)
    print("Ch06: Paxos — Single-Decree Consensus")
    print("=" * 60)
    print("\nFive nodes. One proposer. Two phases: prepare/promise + accept/accepted.")
    print("Watch them agree on a single value.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["node-0", "node-1", "node-2", "node-3", "node-4"],
        scenario=scenario,
        network_config=config,
        duration=2.0,
    )

    print_trace_summary(events)
    export_trace(
        events,
        ["node-0", "node-1", "node-2", "node-3", "node-4"],
        "chapters/ch06_paxos/trace_paxos.json",
        chapter="ch06", title="Single-Decree Paxos",
    )
    print("Trace written to chapters/ch06_paxos/trace_paxos.json")


if __name__ == "__main__":
    asyncio.run(main())
