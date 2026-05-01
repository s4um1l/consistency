"""Simulation: Dueling proposers in Paxos (potential livelock).

Two proposers compete. Each keeps increasing proposal numbers to
preempt the other. This can lead to livelock — neither makes progress.

Run:
    uv run python -m chapters.ch06_paxos.sim_paxos_dueling
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch06_paxos.paxos import PaxosNode


class AggressiveProposer(PaxosNode):
    """A proposer that retries on failure, potentially causing livelock."""

    def __init__(self, *args, max_retries: int = 3, **kwargs):
        super().__init__(*args, **kwargs)
        self.max_retries = max_retries
        self.retry_count = 0

    async def propose_with_retry(self, value):
        """Try to get consensus, retrying if preempted."""
        for attempt in range(self.max_retries):
            self.retry_count = attempt
            print(f"  [{self.node_id}] Attempt {attempt + 1}: proposing '{value}'")
            await self.propose(value)
            await asyncio.sleep(0.3)

            if self.decided:
                print(f"  [{self.node_id}] Decided: {self.decided_value}")
                return
            print(f"  [{self.node_id}] Not decided yet, retrying...")


def node_factory(node_id, network, peers, event_log):
    return AggressiveProposer(node_id, network, peers, event_log, max_retries=3)


async def scenario(nodes, network, event_log):
    await asyncio.sleep(0.1)

    print("\n--- Two competing proposers ---")
    print("  node-0 wants: 'process_order_42'")
    print("  node-1 wants: 'process_order_99'\n")

    # both propose simultaneously
    t0 = asyncio.ensure_future(
        nodes["node-0"].propose_with_retry("process_order_42"),
    )
    t1 = asyncio.ensure_future(
        nodes["node-1"].propose_with_retry("process_order_99"),
    )

    await asyncio.sleep(2.0)

    print("\n--- Final state ---")
    for nid, node in sorted(nodes.items()):
        print(
            f"  [{nid}] decided={node.decided} "
            f"value={node.decided_value} "
            f"accepted=({node.accepted_proposal}, {node.accepted_value!r})"
        )

    decided = [n for n in nodes.values() if n.decided]
    if decided:
        values = set(n.decided_value for n in decided)
        print(f"\n  Decided nodes: {len(decided)}/{len(nodes)}")
        if len(values) == 1:
            print(f"  CONSENSUS: all decided on '{values.pop()}'")
            print("  (Even with dueling proposers, Paxos guarantees")
            print("   that at most one value can be decided.)")
        else:
            print(f"  ERROR: multiple values decided! {values}")
            print("  (This should NEVER happen with correct Paxos.)")
    else:
        print("\n  No consensus! Dueling proposers caused livelock.")
        print("  This is the liveness problem with basic Paxos —")
        print("  safety is always guaranteed, but progress is not.")


async def main():
    print("=" * 60)
    print("Ch06: Dueling Proposers — Paxos Livelock")
    print("=" * 60)
    print("\nTwo nodes propose different values simultaneously.")
    print("Watch them preempt each other.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.04, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["node-0", "node-1", "node-2", "node-3", "node-4"],
        scenario=scenario,
        network_config=config,
        duration=4.0,
    )

    print_trace_summary(events)
    export_trace(
        events,
        ["node-0", "node-1", "node-2", "node-3", "node-4"],
        "chapters/ch06_paxos/trace_dueling.json",
        chapter="ch06", title="Dueling Proposers",
    )


if __name__ == "__main__":
    asyncio.run(main())
