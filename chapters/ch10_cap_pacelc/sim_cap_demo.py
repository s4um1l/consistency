"""Simulation: CAP Theorem — CP vs AP behavior under the same partition.

Demonstrates the core CAP trade-off: during a network partition, you must
choose between consistency (CP) and availability (AP). This simulation runs
the SAME scenario with both node types and compares outcomes.

Scenario:
  1. Three nodes (dc-east, dc-west, dc-eu) form a cluster.
  2. Writes succeed normally before the partition.
  3. Network partition isolates dc-eu from dc-east and dc-west.
  4. Writes are attempted during the partition.
  5. Partition heals, nodes reconcile.
  6. Compare: CP rejected writes during partition; AP accepted but diverged.

Run:
    uv run python -m chapters.ch10_cap_pacelc.sim_cap_demo
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch10_cap_pacelc.cap_nodes import CPNode, APNode


NODE_IDS = ["dc-east", "dc-west", "dc-eu"]


# ── CP Scenario ────────────────────────────────────────────────────


def cp_factory(node_id, network, peers, event_log):
    node = CPNode(node_id, network, peers, event_log)
    node.configure_quorum(len(NODE_IDS))  # majority = 2
    return node


async def cp_scenario(nodes, network, event_log):
    """CP system under partition: writes that can't reach quorum are rejected."""
    await asyncio.sleep(0.2)

    east: CPNode = nodes["dc-east"]
    west: CPNode = nodes["dc-west"]
    eu: CPNode = nodes["dc-eu"]

    # ── Phase 1: Normal operation — write succeeds with quorum ──
    print("\n  [CP] Phase 1: Writing 'menu=v1' (no partition)")
    ok = await east.handle_write("menu", "v1")
    print(f"  [CP] Write accepted: {ok}")
    await asyncio.sleep(0.3)

    # ── Phase 2: Partition dc-eu from the others ──
    print("\n  [CP] Phase 2: Partitioning dc-eu from dc-east and dc-west")
    network.partition("dc-eu", "dc-east")
    network.partition("dc-eu", "dc-west")
    event_log.record(network.time, "partition", "dc-eu", peer="dc-east")
    event_log.record(network.time, "partition", "dc-eu", peer="dc-west")

    await asyncio.sleep(0.2)

    # Write from the majority side (dc-east can reach dc-west) — should succeed
    print("\n  [CP] Writing 'menu=v2' from dc-east (majority side)")
    ok = await east.handle_write("menu", "v2")
    print(f"  [CP] Write from majority accepted: {ok}")

    # Write from the minority side (dc-eu alone) — should FAIL
    print("\n  [CP] Writing 'menu=v2-eu' from dc-eu (minority side)")
    ok = await eu.handle_write("menu", "v2-eu")
    print(f"  [CP] Write from minority accepted: {ok}")

    await asyncio.sleep(0.3)

    # ── Phase 3: Heal and sync ──
    print("\n  [CP] Phase 3: Healing partition")
    network.heal("dc-eu", "dc-east")
    network.heal("dc-eu", "dc-west")
    event_log.record(network.time, "heal", "dc-eu", peer="dc-east")
    event_log.record(network.time, "heal", "dc-eu", peer="dc-west")

    await eu.request_sync()
    await asyncio.sleep(0.5)

    # ── Results ──
    print("\n  --- CP Results ---")
    for nid in NODE_IDS:
        node: CPNode = nodes[nid]
        print(f"  [{nid}] data={node.data} version={node.version}")
    print(f"  Rejected writes: {len(eu.rejected_writes)}")
    print(f"  All nodes consistent: {east.data == west.data == eu.data}")


# ── AP Scenario ────────────────────────────────────────────────────


def ap_factory(node_id, network, peers, event_log):
    return APNode(node_id, network, peers, event_log)


async def ap_scenario(nodes, network, event_log):
    """AP system under partition: writes always accepted, but nodes may diverge."""
    await asyncio.sleep(0.2)

    east: APNode = nodes["dc-east"]
    west: APNode = nodes["dc-west"]
    eu: APNode = nodes["dc-eu"]

    # ── Phase 1: Normal operation ──
    print("\n  [AP] Phase 1: Writing 'menu=v1' (no partition)")
    ok = await east.handle_write("menu", "v1")
    print(f"  [AP] Write accepted: {ok}")
    await asyncio.sleep(0.3)

    # ── Phase 2: Partition dc-eu ──
    print("\n  [AP] Phase 2: Partitioning dc-eu from dc-east and dc-west")
    network.partition("dc-eu", "dc-east")
    network.partition("dc-eu", "dc-west")
    event_log.record(network.time, "partition", "dc-eu", peer="dc-east")
    event_log.record(network.time, "partition", "dc-eu", peer="dc-west")

    await asyncio.sleep(0.2)

    # Both sides accept writes — divergence!
    print("\n  [AP] Writing 'menu=v2-east' from dc-east")
    await east.handle_write("menu", "v2-east")
    await asyncio.sleep(0.05)

    print("  [AP] Writing 'menu=v2-eu' from dc-eu (partitioned)")
    await eu.handle_write("menu", "v2-eu")

    await asyncio.sleep(0.3)

    # Show divergence
    print("\n  [AP] During partition:")
    print(f"    dc-east sees menu={east.read('menu')}")
    print(f"    dc-west sees menu={west.read('menu')}")
    print(f"    dc-eu   sees menu={eu.read('menu')}")
    print(f"    Nodes diverged: {east.read('menu') != eu.read('menu')}")

    # ── Phase 3: Heal — gossip will converge (LWW) ──
    print("\n  [AP] Phase 3: Healing partition")
    network.heal("dc-eu", "dc-east")
    network.heal("dc-eu", "dc-west")
    event_log.record(network.time, "heal", "dc-eu", peer="dc-east")
    event_log.record(network.time, "heal", "dc-eu", peer="dc-west")

    # Wait for gossip to converge
    await asyncio.sleep(1.0)

    # ── Results ──
    print("\n  --- AP Results ---")
    for nid in NODE_IDS:
        node: APNode = nodes[nid]
        print(f"  [{nid}] data={node.data}")
    print(f"  Rejected writes: {len(eu.rejected_writes)}")
    winner = east.read("menu")
    all_same = all(nodes[nid].read("menu") == winner for nid in NODE_IDS)
    print(f"  All nodes converged: {all_same} (LWW winner: {winner})")


# ── Main ───────────────────────────────────────────────────────────


async def main():
    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    # ── CP System ──
    print("=" * 60)
    print("Ch10: CAP Theorem — CP System Under Partition")
    print("=" * 60)
    print("\nCP chooses Consistency over Availability.")
    print("During partition, writes that can't reach quorum are REJECTED.")

    events_cp, nodes_cp = await run_simulation(
        node_factory=cp_factory,
        node_ids=NODE_IDS,
        scenario=cp_scenario,
        network_config=config,
        duration=4.0,
    )
    print_trace_summary(events_cp)

    # ── AP System ──
    print("=" * 60)
    print("Ch10: CAP Theorem — AP System Under Partition")
    print("=" * 60)
    print("\nAP chooses Availability over Consistency.")
    print("During partition, writes are ALWAYS accepted. Nodes may diverge.")

    events_ap, nodes_ap = await run_simulation(
        node_factory=ap_factory,
        node_ids=NODE_IDS,
        scenario=ap_scenario,
        network_config=config,
        duration=4.0,
    )
    print_trace_summary(events_ap)

    # ── Comparison ──
    print("=" * 60)
    print("COMPARISON: Same partition, different trade-offs")
    print("=" * 60)
    cp_eu: CPNode = nodes_cp["dc-eu"]
    ap_eu: APNode = nodes_ap["dc-eu"]
    print(f"\n  CP system: {len(cp_eu.rejected_writes)} write(s) rejected during partition")
    print(f"  AP system: {len(ap_eu.rejected_writes)} write(s) rejected during partition")
    print(f"\n  CP: All nodes agree after heal: {nodes_cp['dc-east'].data == nodes_cp['dc-eu'].data}")
    print(f"  AP: Nodes converged via LWW:    {nodes_ap['dc-east'].data == nodes_ap['dc-eu'].data}")
    print()
    print("  KEY INSIGHT: CAP is not 'pick 2 of 3'. Partitions WILL happen.")
    print("  The real question: when a partition occurs, do you sacrifice")
    print("  Consistency (AP) or Availability (CP)?")

    # Export traces
    all_events = events_cp + events_ap
    export_trace(
        all_events, NODE_IDS,
        "chapters/ch10_cap_pacelc/trace_cap.json",
        chapter="ch10", title="CAP Theorem: CP vs AP",
    )
    print("\nTrace written to chapters/ch10_cap_pacelc/trace_cap.json")


if __name__ == "__main__":
    asyncio.run(main())
