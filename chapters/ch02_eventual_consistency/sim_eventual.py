"""Simulation: Eventual consistency — convergence after partition heals.

Three DCs write independently during a partition. When the partition
heals, gossip brings all nodes to the same state — but some writes
are silently lost due to LWW conflict resolution.

Run:
    uv run python -m chapters.ch02_eventual_consistency.sim_eventual
"""

from __future__ import annotations

import asyncio

from consistency.failures import FailureInjector
from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch02_eventual_consistency.anti_entropy import EventualNode


def node_factory(node_id, network, peers, event_log):
    offsets = {"mumbai": 0.005, "singapore": -0.003, "frankfurt": 0.001}
    return EventualNode(
        node_id, network, peers, event_log,
        clock_offset=offsets.get(node_id, 0),
        gossip_interval=0.15,
    )


def setup_failures(injector: FailureInjector) -> None:
    """Partition mumbai from the others for 1 second."""
    injector.schedule_isolate("mumbai", at_time=0.3, duration=1.0)


async def scenario(nodes, network, event_log):
    mumbai: EventualNode = nodes["mumbai"]
    singapore: EventualNode = nodes["singapore"]
    frankfurt: EventualNode = nodes["frankfurt"]

    await asyncio.sleep(0.1)

    # all three nodes write different menu items
    print("\n--- Phase 1: All nodes write (no partition yet) ---")
    mumbai.write("item_a", "Butter Chicken")
    singapore.write("item_b", "Laksa")
    frankfurt.write("item_c", "Schnitzel")
    await asyncio.sleep(0.3)

    # partition starts at t=0.3 — mumbai is isolated
    print("\n--- Phase 2: Mumbai is partitioned! ---")
    await asyncio.sleep(0.2)

    # concurrent writes to the SAME key from different DCs
    print("  Mumbai writes: special_dish = 'Biryani'")
    mumbai.write("special_dish", "Biryani")

    await asyncio.sleep(0.1)
    print("  Singapore writes: special_dish = 'Chili Crab'")
    singapore.write("special_dish", "Chili Crab")

    await asyncio.sleep(0.5)

    # check state during partition
    print("\n--- State during partition ---")
    for node in [mumbai, singapore, frankfurt]:
        dish = node.data.get("special_dish", {}).get("value", "NOT SET")
        items = [k for k in node.data if k.startswith("item_")]
        print(f"  [{node.node_id}] special_dish={dish}, items={items}")

    # partition heals at t=1.3, gossip converges
    print("\n--- Phase 3: Partition healed, waiting for gossip convergence ---")
    await asyncio.sleep(1.5)

    print("\n--- Final state (after convergence) ---")
    for node in [mumbai, singapore, frankfurt]:
        dish = node.data.get("special_dish", {}).get("value", "NOT SET")
        ts = node.data.get("special_dish", {}).get("timestamp", 0)
        items = sorted(k for k in node.data if k.startswith("item_"))
        print(f"  [{node.node_id}] special_dish={dish} (ts={ts:.3f}), items={items}")

    # show conflicts
    print("\n--- Conflict log ---")
    for node in [mumbai, singapore, frankfurt]:
        for c in node.conflict_log:
            print(
                f"  [{node.node_id}] key={c['key']}: "
                f"kept '{c['kept_value']}' (ts={c['kept_ts']:.3f}), "
                f"rejected '{c['rejected_value']}' (ts={c['rejected_ts']:.3f})"
            )

    if not any(n.conflict_log for n in [mumbai, singapore, frankfurt]):
        print("  (no conflicts detected — try different clock offsets!)")

    print("\n  The problem with LWW:")
    print("    - The 'loser' write is silently dropped")
    print("    - A customer's update just vanishes with no error")
    print("    - Clock skew decides the winner, not causal order")


async def main():
    print("=" * 60)
    print("Ch02: Eventual Consistency — Gossip Convergence")
    print("=" * 60)
    print("\nAll nodes accept writes. Gossip syncs state.")
    print("Watch what happens with concurrent writes during a partition.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.04, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["mumbai", "singapore", "frankfurt"],
        scenario=scenario,
        network_config=config,
        failure_injector_setup=setup_failures,
        duration=4.0,
    )

    print_trace_summary(events)
    export_trace(
        events, ["mumbai", "singapore", "frankfurt"],
        "chapters/ch02_eventual_consistency/trace_eventual.json",
        chapter="ch02", title="Eventual Consistency — Gossip Convergence",
    )
    print("Trace written to chapters/ch02_eventual_consistency/trace_eventual.json")


if __name__ == "__main__":
    asyncio.run(main())
