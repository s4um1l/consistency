"""Simulation: Quorum Reads & Writes — configurable consistency levels.

Demonstrates:
1. Strict quorum (W=2, R=2, N=3): always see latest write
2. Fast writes (W=1, R=3, N=3): one-node write, read from all
3. Fast reads (W=3, R=1, N=3): write to all, one-node read
4. Weak quorum (W=1, R=1, N=3): stale reads possible
5. Sloppy quorum with hinted handoff during partition

Run:
    uv run python -m chapters.ch08_quorums.sim_quorum
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch08_quorums.quorum import QuorumNode


# ---------------------------------------------------------------------------
# Scenario 1: Strict quorum (W=2, R=2, N=3)
# ---------------------------------------------------------------------------

async def scenario_strict(nodes, network, event_log):
    """W=2, R=2, N=3 — write + read quorum overlap guarantees freshness."""
    await asyncio.sleep(0.1)

    coordinator = nodes["node-0"]
    print("\n  Writing key='order:100' value='Biryani' via node-0 (W=2)")
    await coordinator.send(
        coordinator.node_id, "write_request",
        key="order:100", value="Biryani",
    )
    await asyncio.sleep(0.5)

    print("  Reading key='order:100' via node-0 (R=2)")
    await coordinator.send(
        coordinator.node_id, "read_request",
        key="order:100",
    )
    await asyncio.sleep(0.5)

    # verify all replicas
    print("\n  Replica state after strict quorum write:")
    for nid, node in sorted(nodes.items()):
        val = node.store.get("order:100", (None, 0))[0]
        print(f"    [{nid}] order:100 = {val}")


# ---------------------------------------------------------------------------
# Scenario 2: Fast writes (W=1, R=N)
# ---------------------------------------------------------------------------

async def scenario_fast_writes(nodes, network, event_log):
    """W=1 returns immediately, R=3 reads from all to find latest."""
    await asyncio.sleep(0.1)

    coordinator = nodes["node-0"]
    print("\n  Writing key='driver:loc' value='Koramangala' via node-0 (W=1)")
    await coordinator.send(
        coordinator.node_id, "write_request",
        key="driver:loc", value="Koramangala",
    )
    await asyncio.sleep(0.3)

    print("  Write returned with W=1 (fast!)")
    print("  Reading key='driver:loc' via node-0 (R=3, reading all replicas)")
    await coordinator.send(
        coordinator.node_id, "read_request",
        key="driver:loc",
    )
    await asyncio.sleep(0.5)

    print("\n  Replica state:")
    for nid, node in sorted(nodes.items()):
        val = node.store.get("driver:loc", (None, 0))[0]
        print(f"    [{nid}] driver:loc = {val}")


# ---------------------------------------------------------------------------
# Scenario 3: Weak quorum — stale read
# ---------------------------------------------------------------------------

async def scenario_stale_read(nodes, network, event_log):
    """W=1, R=1 — no overlap, stale reads possible."""
    await asyncio.sleep(0.1)

    # write via node-0 with W=1 (only node-0 gets it immediately)
    coordinator = nodes["node-0"]
    print("\n  Writing key='menu:special' value='Dosa' via node-0 (W=1)")
    await coordinator.send(
        coordinator.node_id, "write_request",
        key="menu:special", value="Dosa",
    )
    # very short wait — replication hasn't reached other nodes
    await asyncio.sleep(0.05)

    # read from node-2 with R=1 — might get stale (empty) result
    reader = nodes["node-2"]
    print("  Reading key='menu:special' via node-2 immediately (R=1)")
    await reader.send(
        reader.node_id, "read_request",
        key="menu:special",
    )
    await asyncio.sleep(0.3)

    val_0 = nodes["node-0"].store.get("menu:special", (None, 0))[0]
    val_2 = nodes["node-2"].store.get("menu:special", (None, 0))[0]
    print(f"\n  node-0 has: {val_0}")
    print(f"  node-2 has: {val_2}")
    if val_2 is None:
        print("  ^ STALE READ! node-2 hasn't received the write yet (W+R<=N)")
    else:
        print("  (Replication was fast enough this time — but not guaranteed)")


# ---------------------------------------------------------------------------
# Scenario 4: Sloppy quorum with hinted handoff
# ---------------------------------------------------------------------------

async def scenario_sloppy(nodes, network, event_log):
    """Partition a preferred replica; sloppy quorum uses a hint node."""
    await asyncio.sleep(0.1)

    # partition node-2 from everyone
    print("\n  Partitioning node-2 from all other nodes...")
    for nid in ["node-0", "node-1", "node-3"]:
        network.partition("node-2", nid)
    await asyncio.sleep(0.1)

    coordinator = nodes["node-0"]
    print("  Writing key='order:200' value='Paneer Tikka' via node-0 (W=2, sloppy)")
    await coordinator.send(
        coordinator.node_id, "write_request",
        key="order:200", value="Paneer Tikka",
    )
    await asyncio.sleep(0.5)

    print("\n  Replica state (node-2 partitioned):")
    for nid, node in sorted(nodes.items()):
        val = node.store.get("order:200", (None, 0))[0]
        hints = len(node.hints)
        extra = f" (has {hints} pending hints)" if hints else ""
        print(f"    [{nid}] order:200 = {val}{extra}")

    # heal partition
    print("\n  Healing partition — node-2 rejoins...")
    for nid in ["node-0", "node-1", "node-3"]:
        network.heal("node-2", nid)
    await asyncio.sleep(1.0)

    print("  After hinted handoff:")
    for nid, node in sorted(nodes.items()):
        val = node.store.get("order:200", (None, 0))[0]
        print(f"    [{nid}] order:200 = {val}")


# ---------------------------------------------------------------------------
# Main: run all scenarios
# ---------------------------------------------------------------------------

async def main():
    print("=" * 60)
    print("Ch08: Quorum Reads & Writes")
    print("=" * 60)

    node_ids = ["node-0", "node-1", "node-2"]

    # --- Scenario 1: Strict quorum ---
    print("\n--- Scenario 1: Strict Quorum (W=2, R=2, N=3) ---")
    config = NetworkConfig(delay_min=0.005, delay_max=0.02, seed=42)
    events, nodes = await run_simulation(
        node_factory=lambda nid, net, peers, elog: QuorumNode(
            nid, net, peers, elog, n_replicas=3, write_quorum=2, read_quorum=2,
        ),
        node_ids=node_ids,
        scenario=scenario_strict,
        network_config=config,
        duration=2.0,
    )
    print_trace_summary(events)

    # --- Scenario 2: Fast writes ---
    print("\n--- Scenario 2: Fast Writes (W=1, R=3, N=3) ---")
    config = NetworkConfig(delay_min=0.005, delay_max=0.02, seed=43)
    events2, _ = await run_simulation(
        node_factory=lambda nid, net, peers, elog: QuorumNode(
            nid, net, peers, elog, n_replicas=3, write_quorum=1, read_quorum=3,
        ),
        node_ids=node_ids,
        scenario=scenario_fast_writes,
        network_config=config,
        duration=2.0,
    )
    print_trace_summary(events2)

    # --- Scenario 3: Weak quorum (stale reads) ---
    print("\n--- Scenario 3: Weak Quorum / Stale Reads (W=1, R=1, N=3) ---")
    config = NetworkConfig(delay_min=0.05, delay_max=0.15, seed=44)
    events3, _ = await run_simulation(
        node_factory=lambda nid, net, peers, elog: QuorumNode(
            nid, net, peers, elog, n_replicas=3, write_quorum=1, read_quorum=1,
        ),
        node_ids=node_ids,
        scenario=scenario_stale_read,
        network_config=config,
        duration=2.0,
    )
    print_trace_summary(events3)

    # --- Scenario 4: Sloppy quorum ---
    print("\n--- Scenario 4: Sloppy Quorum + Hinted Handoff ---")
    sloppy_ids = ["node-0", "node-1", "node-2", "node-3"]
    config = NetworkConfig(delay_min=0.005, delay_max=0.02, seed=45)
    events4, _ = await run_simulation(
        node_factory=lambda nid, net, peers, elog: QuorumNode(
            nid, net, peers, elog,
            n_replicas=3, write_quorum=2, read_quorum=2,
            sloppy=True, hint_nodes=["node-3"],
        ),
        node_ids=sloppy_ids,
        scenario=scenario_sloppy,
        network_config=config,
        duration=3.0,
    )
    print_trace_summary(events4)

    # export trace from scenario 1
    export_trace(
        events,
        node_ids,
        "chapters/ch08_quorums/trace_quorum.json",
        chapter="ch08",
        title="Quorum Reads & Writes",
    )
    print("Trace written to chapters/ch08_quorums/trace_quorum.json")


if __name__ == "__main__":
    asyncio.run(main())
