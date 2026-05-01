"""Simulation: PACELC — Latency vs Consistency when there is NO partition.

The PACELC framework extends CAP: even when the network is healthy,
you still must choose between Latency and Consistency.

This simulation runs two systems side by side with NO partition:
  - PC/EC (Spanner-like): quorum writes + quorum reads = consistent but slower
  - PA/EL (Cassandra-like): local writes + local reads = fast but eventually consistent

Run:
    uv run python -m chapters.ch10_cap_pacelc.sim_pacelc
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch10_cap_pacelc.pacelc_nodes import PCECNode, PAELNode


NODE_IDS = ["node-a", "node-b", "node-c"]


# ── PC/EC Scenario ─────────────────────────────────────────────────


def pcec_factory(node_id, network, peers, event_log):
    node = PCECNode(node_id, network, peers, event_log)
    node.configure_quorum(len(NODE_IDS))
    return node


async def pcec_scenario(nodes, network, event_log):
    """PC/EC: every operation waits for quorum. Consistent, but slower."""
    await asyncio.sleep(0.2)

    writer: PCECNode = nodes["node-a"]
    reader: PCECNode = nodes["node-c"]

    print("\n  [PC/EC] Performing 5 writes with quorum...")
    for i in range(5):
        key = f"item-{i}"
        await writer.handle_write(key, f"value-{i}")
        await asyncio.sleep(0.05)

    await asyncio.sleep(0.2)

    print("  [PC/EC] Performing 5 quorum reads from a different node...")
    stale_count = 0
    for i in range(5):
        key = f"item-{i}"
        value, latency = await reader.handle_read(key)
        expected = f"value-{i}"
        if value != expected:
            stale_count += 1
        await asyncio.sleep(0.05)

    await asyncio.sleep(0.3)

    avg_write = sum(writer.write_latencies) / len(writer.write_latencies) if writer.write_latencies else 0
    avg_read = sum(reader.read_latencies) / len(reader.read_latencies) if reader.read_latencies else 0

    print(f"\n  --- PC/EC Results ---")
    print(f"  Writes: {len(writer.write_latencies)}, avg latency: {avg_write*1000:.1f}ms")
    print(f"  Reads:  {len(reader.read_latencies)}, avg latency: {avg_read*1000:.1f}ms")
    print(f"  Stale reads: {stale_count}")
    print(f"  Consistency: STRONG (quorum reads always return latest)")


# ── PA/EL Scenario ─────────────────────────────────────────────────


def pael_factory(node_id, network, peers, event_log):
    return PAELNode(node_id, network, peers, event_log)


async def pael_scenario(nodes, network, event_log):
    """PA/EL: every operation is local. Fast, but may read stale data."""
    await asyncio.sleep(0.2)

    writer: PAELNode = nodes["node-a"]
    reader: PAELNode = nodes["node-c"]

    print("\n  [PA/EL] Performing 5 writes (local, async replication)...")
    for i in range(5):
        key = f"item-{i}"
        await writer.handle_write(key, f"value-{i}")
        await asyncio.sleep(0.05)

    # Read IMMEDIATELY — before replication completes
    print("  [PA/EL] Reading immediately from a different node...")
    stale_count = 0
    for i in range(5):
        key = f"item-{i}"
        value, latency = await reader.handle_read(key)
        expected = f"value-{i}"
        if value != expected:
            stale_count += 1
        # No delay between reads — testing staleness

    immediate_stale = stale_count

    # Wait for async replication to complete
    await asyncio.sleep(0.5)

    # Read again — should be consistent now
    print("  [PA/EL] Reading again after replication settles...")
    stale_count_after = 0
    for i in range(5):
        key = f"item-{i}"
        value, latency = await reader.handle_read(key)
        expected = f"value-{i}"
        if value != expected:
            stale_count_after += 1

    avg_write = sum(writer.write_latencies) / len(writer.write_latencies) if writer.write_latencies else 0
    avg_read = sum(reader.read_latencies) / len(reader.read_latencies) if reader.read_latencies else 0

    print(f"\n  --- PA/EL Results ---")
    print(f"  Writes: {len(writer.write_latencies)}, avg latency: {avg_write*1000:.1f}ms")
    print(f"  Reads:  {len(reader.read_latencies)}, avg latency: {avg_read*1000:.1f}ms")
    print(f"  Stale reads (immediate): {immediate_stale}/5")
    print(f"  Stale reads (after settling): {stale_count_after}/5")
    print(f"  Consistency: EVENTUAL (reads may be stale until replication completes)")


# ── Main ───────────────────────────────────────────────────────────


async def main():
    # Use noticeable delays to make latency differences visible
    config = NetworkConfig(delay_min=0.02, delay_max=0.06, seed=42)

    # ── PC/EC System ──
    print("=" * 60)
    print("Ch10: PACELC — PC/EC System (Spanner-like)")
    print("=" * 60)
    print("\nEven without partitions: quorum ops = consistent + higher latency")

    events_pcec, nodes_pcec = await run_simulation(
        node_factory=pcec_factory,
        node_ids=NODE_IDS,
        scenario=pcec_scenario,
        network_config=config,
        duration=4.0,
    )
    print_trace_summary(events_pcec)

    # ── PA/EL System ──
    print("=" * 60)
    print("Ch10: PACELC — PA/EL System (Cassandra-like)")
    print("=" * 60)
    print("\nEven without partitions: local ops = low latency + eventual consistency")

    events_pael, nodes_pael = await run_simulation(
        node_factory=pael_factory,
        node_ids=NODE_IDS,
        scenario=pael_scenario,
        network_config=config,
        duration=4.0,
    )
    print_trace_summary(events_pael)

    # ── Comparison ──
    print("=" * 60)
    print("COMPARISON: PACELC — No Partition, Still a Trade-off")
    print("=" * 60)

    pcec_writer: PCECNode = nodes_pcec["node-a"]
    pcec_reader: PCECNode = nodes_pcec["node-c"]
    pael_writer: PAELNode = nodes_pael["node-a"]
    pael_reader: PAELNode = nodes_pael["node-c"]

    pcec_avg_w = sum(pcec_writer.write_latencies) / len(pcec_writer.write_latencies) if pcec_writer.write_latencies else 0
    pcec_avg_r = sum(pcec_reader.read_latencies) / len(pcec_reader.read_latencies) if pcec_reader.read_latencies else 0
    pael_avg_w = sum(pael_writer.write_latencies) / len(pael_writer.write_latencies) if pael_writer.write_latencies else 0
    pael_avg_r = sum(pael_reader.read_latencies) / len(pael_reader.read_latencies) if pael_reader.read_latencies else 0

    print(f"\n  {'Metric':<25} {'PC/EC':>12} {'PA/EL':>12}")
    print(f"  {'-'*25} {'-'*12} {'-'*12}")
    print(f"  {'Avg write latency':<25} {pcec_avg_w*1000:>10.1f}ms {pael_avg_w*1000:>10.1f}ms")
    print(f"  {'Avg read latency':<25} {pcec_avg_r*1000:>10.1f}ms {pael_avg_r*1000:>10.1f}ms")
    print(f"  {'Consistency':<25} {'strong':>12} {'eventual':>12}")
    print()
    print("  KEY INSIGHT: PACELC says the trade-off exists even WITHOUT partitions.")
    print("  CAP only tells you about the partition case. Most of the time, your")
    print("  system is running normally — and you STILL must choose between")
    print("  latency and consistency.")

    # Export traces
    all_events = events_pcec + events_pael
    export_trace(
        all_events, NODE_IDS,
        "chapters/ch10_cap_pacelc/trace_pacelc.json",
        chapter="ch10", title="PACELC: Latency vs Consistency",
    )
    print("\nTrace written to chapters/ch10_cap_pacelc/trace_pacelc.json")


if __name__ == "__main__":
    asyncio.run(main())
