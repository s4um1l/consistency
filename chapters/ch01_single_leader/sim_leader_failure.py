"""Simulation: What happens when the leader dies?

Mumbai (leader) crashes after accepting writes. Followers have stale data.
No one can accept new writes. The system is stuck.

Run:
    uv run python -m chapters.ch01_single_leader.sim_leader_failure
"""

from __future__ import annotations

import asyncio

from consistency.failures import FailureInjector
from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch01_single_leader.leader import ReplicationMode, SingleLeaderNode


class ClientAwareNode(SingleLeaderNode):
    """Tracks write confirmations and rejections for the simulation."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.write_results: list[str] = []

    async def _handle_write_confirmed(self, msg):
        self.write_results.append(f"CONFIRMED: {msg.payload['key']}={msg.payload['value']}")
        print(f"  [{self.node_id}] Write CONFIRMED: {msg.payload['key']}={msg.payload['value']}")

    async def _handle_write_rejected(self, msg):
        self.write_results.append(f"REJECTED: {msg.payload.get('reason')}")
        print(f"  [{self.node_id}] Write REJECTED by {msg.src}: {msg.payload.get('reason')}")


def node_factory(node_id, network, peers, event_log):
    is_leader = node_id == "mumbai"
    return ClientAwareNode(
        node_id, network, peers, event_log,
        is_leader=is_leader,
        replication_mode=ReplicationMode.ASYNC,
    )


def setup_failures(injector: FailureInjector) -> None:
    """Crash the leader at t=0.6 — after first write, during second."""
    injector.schedule_crash("mumbai", at_time=0.6)


async def scenario(nodes, network, event_log):
    mumbai: ClientAwareNode = nodes["mumbai"]
    singapore: ClientAwareNode = nodes["singapore"]
    frankfurt: ClientAwareNode = nodes["frankfurt"]

    await asyncio.sleep(0.1)

    # Write 1 — succeeds, replicates before crash
    print("\n--- Write 1: order_status = 'confirmed' (before crash) ---")
    await mumbai.send("mumbai", "client_write", key="order_status", value="confirmed")
    await asyncio.sleep(0.3)

    # Write 2 — leader will crash mid-replication
    print("\n--- Write 2: order_status = 'dispatched' (leader crashes!) ---")
    await mumbai.send("mumbai", "client_write", key="order_status", value="dispatched")
    await asyncio.sleep(0.5)

    # Leader is now dead — try to write to a follower
    print("\n--- Attempting write to follower (singapore) ---")
    await singapore.send("singapore", "client_write", key="order_status", value="delivered")
    await asyncio.sleep(0.3)

    # Check state
    print("\n--- State after leader crash ---")
    for node in [mumbai, singapore, frankfurt]:
        status = node.data.get("order_status", "NOT SET")
        running = node.running
        role = "LEADER (CRASHED)" if node.is_leader and not running else (
            "leader" if node.is_leader else "follower"
        )
        print(f"  [{node.node_id}] role={role} order_status={status} running={running}")

    print("\n  Problems:")
    print("    1. Leader is dead — no one can accept new writes")
    print("    2. Write 2 may or may not have replicated to followers")
    print("    3. Followers don't know the leader is dead (slow ≠ dead)")
    print("    4. Even if a follower becomes leader, it might have stale data")
    print("\n  This is why we need LEADER ELECTION (Ch05) and CONSENSUS (Ch06-07).")


async def main():
    print("=" * 60)
    print("Ch01: Leader Failure Simulation")
    print("=" * 60)
    print("\nMumbai (leader) accepts writes then crashes.")
    print("Watch what happens to the cluster.\n")

    config = NetworkConfig(delay_min=0.02, delay_max=0.05, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["mumbai", "singapore", "frankfurt"],
        scenario=scenario,
        network_config=config,
        failure_injector_setup=setup_failures,
        duration=2.5,
    )

    print_trace_summary(events)
    export_trace(
        events, ["mumbai", "singapore", "frankfurt"],
        "chapters/ch01_single_leader/trace_leader_failure.json",
        chapter="ch01", title="Single Leader — Leader Failure",
    )
    print("Trace written to chapters/ch01_single_leader/trace_leader_failure.json")


if __name__ == "__main__":
    asyncio.run(main())
