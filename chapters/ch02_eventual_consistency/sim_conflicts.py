"""Simulation: Write conflicts in eventual consistency.

Two DCs accept conflicting writes to the same order. Customer cancels
on one DC, driver accepts on another. LWW picks a winner — but both
operations are legitimate.

Run:
    uv run python -m chapters.ch02_eventual_consistency.sim_conflicts
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch02_eventual_consistency.anti_entropy import EventualNode


def node_factory(node_id, network, peers, event_log):
    offsets = {"mumbai": 0.008, "singapore": -0.005, "frankfurt": 0.002}
    return EventualNode(
        node_id, network, peers, event_log,
        clock_offset=offsets.get(node_id, 0),
        gossip_interval=0.15,
    )


async def scenario(nodes, network, event_log):
    mumbai: EventualNode = nodes["mumbai"]
    singapore: EventualNode = nodes["singapore"]
    frankfurt: EventualNode = nodes["frankfurt"]

    await asyncio.sleep(0.1)

    # initial order placed
    print("\n--- Order #42 placed ---")
    mumbai.write("order_42_status", "placed")
    mumbai.write("order_42_driver", "unassigned")
    await asyncio.sleep(0.4)

    print("  All nodes synced: order is 'placed', driver is 'unassigned'")
    for node in [mumbai, singapore, frankfurt]:
        status = node.data.get("order_42_status", {}).get("value", "?")
        print(f"    [{node.node_id}] order_42_status = {status}")

    # now simulate a brief partition
    network.partition("mumbai", "singapore")
    network.partition("mumbai", "frankfurt")
    print("\n--- Mumbai partitioned from Singapore and Frankfurt ---")

    await asyncio.sleep(0.1)

    # conflicting operations happen simultaneously
    print("\n--- Conflicting writes during partition ---")
    print("  Mumbai: Customer CANCELS order #42")
    mumbai.write("order_42_status", "cancelled")

    await asyncio.sleep(0.02)
    print("  Singapore: Driver ACCEPTS order #42")
    singapore.write("order_42_status", "driver_accepted")
    singapore.write("order_42_driver", "Rajesh")

    await asyncio.sleep(0.3)

    # state during partition
    print("\n--- State during partition ---")
    for node in [mumbai, singapore, frankfurt]:
        status = node.data.get("order_42_status", {}).get("value", "?")
        driver = node.data.get("order_42_driver", {}).get("value", "?")
        print(f"  [{node.node_id}] status={status}, driver={driver}")

    # heal partition
    network.heal("mumbai", "singapore")
    network.heal("mumbai", "frankfurt")
    print("\n--- Partition healed — gossip converging ---")
    await asyncio.sleep(1.0)

    # final state
    print("\n--- Final state after convergence ---")
    for node in [mumbai, singapore, frankfurt]:
        status = node.data.get("order_42_status", {}).get("value", "?")
        ts = node.data.get("order_42_status", {}).get("timestamp", 0)
        driver = node.data.get("order_42_driver", {}).get("value", "?")
        print(f"  [{node.node_id}] status={status} (ts={ts:.3f}), driver={driver}")

    # the real problem
    print("\n  The Real Problem:")
    print("    Both operations are legitimate:")
    print("    - The customer genuinely wants to cancel")
    print("    - The driver genuinely accepted the job")
    print("    LWW picks ONE winner based on clock timestamps.")
    print("    The loser's operation silently vanishes.")
    print("    If 'cancelled' wins → driver drove to restaurant for nothing")
    print("    If 'driver_accepted' wins → customer is charged for cancelled order")
    print("\n    We need a way to DETECT these conflicts, not just pick a winner.")
    print("    That's what logical clocks give us → Chapter 03")


async def main():
    print("=" * 60)
    print("Ch02: Write Conflicts in Eventual Consistency")
    print("=" * 60)
    print("\nCustomer cancels on one DC, driver accepts on another.")
    print("LWW conflict resolution — someone loses.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.04, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["mumbai", "singapore", "frankfurt"],
        scenario=scenario,
        network_config=config,
        duration=3.0,
    )

    print_trace_summary(events)
    export_trace(
        events, ["mumbai", "singapore", "frankfurt"],
        "chapters/ch02_eventual_consistency/trace_conflicts.json",
        chapter="ch02", title="Write Conflicts — LWW Is Lossy",
    )
    print("Trace written to chapters/ch02_eventual_consistency/trace_conflicts.json")


if __name__ == "__main__":
    asyncio.run(main())
