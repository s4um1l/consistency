"""Simulation: Leader election with bully algorithm.

Five FoodDash nodes. The leader crashes. Remaining nodes detect the
failure and elect a new leader using the bully algorithm.

Run:
    uv run python -m chapters.ch05_leader_election.sim_election
"""

from __future__ import annotations

import asyncio

from consistency.failures import FailureInjector
from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch05_leader_election.bully import BullyNode


def node_factory(node_id, network, peers, event_log):
    return BullyNode(
        node_id, network, peers, event_log,
        heartbeat_interval=0.15,
        election_timeout=0.2,
    )


def setup_failures(injector: FailureInjector) -> None:
    injector.schedule_crash("node-4", at_time=1.0)  # crash the leader


async def scenario(nodes, network, event_log):
    await asyncio.sleep(0.1)

    # node-4 starts as leader (highest ID)
    leader = nodes["node-4"]
    print("\n--- Initial state: node-4 is leader ---")
    await leader._declare_victory()
    await asyncio.sleep(0.5)

    for nid, node in sorted(nodes.items()):
        print(f"  [{nid}] leader = {node.leader}")

    # leader crashes at t=1.0
    print("\n--- node-4 crashes at t=1.0 ---")
    await asyncio.sleep(0.8)

    print("  Waiting for failure detection and election...")
    await asyncio.sleep(1.5)

    print("\n--- After election ---")
    for nid, node in sorted(nodes.items()):
        status = "CRASHED" if not node.running else f"leader={node.leader}"
        print(f"  [{nid}] {status}")


async def main():
    print("=" * 60)
    print("Ch05: Leader Election — Bully Algorithm")
    print("=" * 60)
    print("\nFive nodes. Highest ID (node-4) starts as leader.")
    print("node-4 crashes. Watch the bully election.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["node-0", "node-1", "node-2", "node-3", "node-4"],
        scenario=scenario,
        network_config=config,
        failure_injector_setup=setup_failures,
        duration=4.0,
    )

    print_trace_summary(events)
    export_trace(
        events,
        ["node-0", "node-1", "node-2", "node-3", "node-4"],
        "chapters/ch05_leader_election/trace_election.json",
        chapter="ch05", title="Bully Election — Leader Crash",
    )
    print("Trace written to chapters/ch05_leader_election/trace_election.json")


if __name__ == "__main__":
    asyncio.run(main())
