"""Simulation: Single-leader replication — sync vs async modes.

Shows how sync replication is safe but slow (leader waits for all acks),
while async replication is fast but can lose writes if the leader crashes
before replication completes.

Run:
    uv run python -m chapters.ch01_single_leader.sim_replication
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch01_single_leader.leader import ReplicationMode, SingleLeaderNode


class TrackingNode(SingleLeaderNode):
    """Extends SingleLeaderNode with write confirmation tracking."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.confirmed_writes: list[dict] = []
        self.rejected_writes: list[dict] = []

    async def _handle_write_confirmed(self, msg):
        self.confirmed_writes.append(msg.payload)
        print(
            f"  [{self.node_id}] Write CONFIRMED: "
            f"{msg.payload['key']}={msg.payload['value']}"
        )

    async def _handle_write_rejected(self, msg):
        self.rejected_writes.append(msg.payload)
        print(
            f"  [{self.node_id}] Write REJECTED: {msg.payload.get('reason')}"
        )


async def run_mode(mode: ReplicationMode) -> None:
    """Run the simulation with the given replication mode."""
    mode_name = mode.name

    def node_factory(node_id, network, peers, event_log):
        is_leader = node_id == "mumbai"
        return TrackingNode(
            node_id, network, peers, event_log,
            is_leader=is_leader,
            replication_mode=mode,
        )

    async def scenario(nodes, network, event_log):
        client = nodes["mumbai"]  # client sends to leader
        mumbai = nodes["mumbai"]
        singapore = nodes["singapore"]
        frankfurt = nodes["frankfurt"]

        await asyncio.sleep(0.1)

        # write 1
        print(f"\n  Sending write: menu_price=299")
        await client.send("mumbai", "client_write", key="menu_price", value=299)
        await asyncio.sleep(0.3)

        # write 2
        print(f"  Sending write: menu_price=349")
        await client.send("mumbai", "client_write", key="menu_price", value=349)
        await asyncio.sleep(0.3)

        # read from follower
        print(f"\n  Reading from follower (singapore)...")
        await client.send("singapore", "client_read", key="menu_price")
        await asyncio.sleep(0.2)

        # check state
        print(f"\n  Final state:")
        for node in [mumbai, singapore, frankfurt]:
            price = node.data.get("menu_price", "NOT SET")
            print(f"    [{node.node_id}] menu_price = {price}")

    config = NetworkConfig(delay_min=0.01, delay_max=0.05, seed=42)

    print(f"\n{'='*60}")
    print(f"  Replication Mode: {mode_name}")
    print(f"{'='*60}")

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["mumbai", "singapore", "frankfurt"],
        scenario=scenario,
        network_config=config,
        duration=2.0,
    )

    print_trace_summary(events)
    export_trace(
        events, ["mumbai", "singapore", "frankfurt"],
        f"chapters/ch01_single_leader/trace_replication_{mode_name.lower()}.json",
        chapter="ch01", title=f"Single Leader — {mode_name} Replication",
    )


async def main():
    print("=" * 60)
    print("Ch01: Single Leader Replication — Sync vs Async")
    print("=" * 60)
    print("\nMumbai is the leader. Singapore and Frankfurt are followers.")
    print("Compare sync (wait for acks) vs async (fire and forget).")

    await run_mode(ReplicationMode.ASYNC)
    await run_mode(ReplicationMode.SYNC)


if __name__ == "__main__":
    asyncio.run(main())
