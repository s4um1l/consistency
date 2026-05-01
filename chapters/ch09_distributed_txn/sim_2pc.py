"""Simulation: Two-Phase Commit — success and coordinator crash.

Scenario 1: Happy path — all participants vote YES, transaction commits.
Scenario 2: Coordinator crashes after PREPARE — participants become BLOCKED.

Run:
    uv run python -m chapters.ch09_distributed_txn.sim_2pc
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch09_distributed_txn.two_phase_commit import (
    CoordinatorNode,
    ParticipantNode,
)


# ── Scenario 1: Happy path ──────────────────────────────────────────

async def scenario_happy(nodes, network, event_log):
    """All participants vote YES — transaction commits."""
    await asyncio.sleep(0.2)

    coordinator = nodes["coordinator"]
    await coordinator.begin_transaction(
        txn_id="txn-001",
        operation="place_order(id=42, item='Butter Chicken')",
    )

    # wait for completion
    await asyncio.sleep(1.5)

    print("\n--- 2PC Happy Path Results ---")
    for nid, node in sorted(nodes.items()):
        print(f"  [{nid}] state={node.txn_state.name}")
        if hasattr(node, "committed_txns") and node.committed_txns:
            print(f"         committed: {node.committed_txns}")
        if hasattr(node, "transactions_completed") and node.transactions_completed:
            print(f"         decisions: {node.transactions_completed}")


def factory_happy(node_id, network, peers, event_log):
    if node_id == "coordinator":
        return CoordinatorNode(node_id, network, peers, event_log)
    return ParticipantNode(node_id, network, peers, event_log)


# ── Scenario 2: Coordinator crash ───────────────────────────────────

async def scenario_crash(nodes, network, event_log):
    """Coordinator crashes after sending PREPARE — participants block."""
    await asyncio.sleep(0.2)

    coordinator = nodes["coordinator"]

    # Send PREPAREs, then crash the coordinator immediately.
    # The PREPARE messages are already in the network send queue —
    # they will be delivered by the network's delivery loop.
    # But the coordinator will NOT be running to receive vote replies.
    await coordinator.begin_transaction(
        txn_id="txn-002",
        operation="charge_payment(order=42, amount=499)",
    )

    # Crash immediately — coordinator stops its message loop before
    # any vote replies can be processed
    print("\n  ** Coordinator crashes right after sending PREPAREs! **")
    coordinator.crash()

    # Let PREPAREs be delivered and participants send votes
    await asyncio.sleep(0.1)

    # Now isolate coordinator so it can't receive anything even if restarted
    network.isolate("coordinator")

    # wait and watch participants become blocked
    await asyncio.sleep(3.0)

    print("\n--- 2PC Coordinator Crash Results ---")
    for nid, node in sorted(nodes.items()):
        state_name = node.txn_state.name if hasattr(node, "txn_state") else "N/A"
        print(f"  [{nid}] state={state_name} running={node.running}")
        if hasattr(node, "committed_txns"):
            print(f"         committed: {node.committed_txns}")
            print(f"         aborted:   {node.aborted_txns}")


def factory_crash(node_id, network, peers, event_log):
    if node_id == "coordinator":
        return CoordinatorNode(node_id, network, peers, event_log)
    return ParticipantNode(node_id, network, peers, event_log, block_timeout=2.0)


# ── Scenario 3: Participant votes NO ────────────────────────────────

async def scenario_vote_no(nodes, network, event_log):
    """One participant votes NO — transaction aborts."""
    await asyncio.sleep(0.2)

    coordinator = nodes["coordinator"]
    await coordinator.begin_transaction(
        txn_id="txn-003",
        operation="assign_driver(order=42, driver='Rajesh')",
    )

    await asyncio.sleep(1.5)

    print("\n--- 2PC Vote-NO Results ---")
    for nid, node in sorted(nodes.items()):
        state_name = node.txn_state.name if hasattr(node, "txn_state") else "N/A"
        print(f"  [{nid}] state={state_name}")
        if hasattr(node, "aborted_txns") and node.aborted_txns:
            print(f"         aborted: {node.aborted_txns}")
        if hasattr(node, "transactions_completed") and node.transactions_completed:
            print(f"         decisions: {node.transactions_completed}")


def factory_vote_no(node_id, network, peers, event_log):
    if node_id == "coordinator":
        return CoordinatorNode(node_id, network, peers, event_log)
    if node_id == "svc-driver":
        # driver service votes NO (no drivers available)
        return ParticipantNode(
            node_id, network, peers, event_log, should_vote_no=True,
        )
    return ParticipantNode(node_id, network, peers, event_log)


async def main():
    node_ids = ["coordinator", "svc-order", "svc-payment", "svc-driver"]
    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    # ── Scenario 1: Happy path ──
    print("=" * 60)
    print("Ch09: Two-Phase Commit — Happy Path")
    print("=" * 60)
    print("\nCoordinator + 3 participants. All vote YES.")

    events1, nodes1 = await run_simulation(
        node_factory=factory_happy,
        node_ids=node_ids,
        scenario=scenario_happy,
        network_config=config,
        duration=3.0,
    )
    print_trace_summary(events1)

    # ── Scenario 2: Coordinator crash ──
    print("=" * 60)
    print("Ch09: Two-Phase Commit — Coordinator Crash")
    print("=" * 60)
    print("\nCoordinator crashes after PREPARE. Participants block.")

    events2, nodes2 = await run_simulation(
        node_factory=factory_crash,
        node_ids=node_ids,
        scenario=scenario_crash,
        network_config=config,
        duration=5.0,
    )
    print_trace_summary(events2)

    # ── Scenario 3: Vote NO ──
    print("=" * 60)
    print("Ch09: Two-Phase Commit — Participant Votes NO")
    print("=" * 60)
    print("\nDriver service votes NO. Transaction aborts.")

    events3, nodes3 = await run_simulation(
        node_factory=factory_vote_no,
        node_ids=node_ids,
        scenario=scenario_vote_no,
        network_config=config,
        duration=3.0,
    )
    print_trace_summary(events3)

    # export combined trace
    all_events = events1 + events2 + events3
    export_trace(
        all_events,
        node_ids,
        "chapters/ch09_distributed_txn/trace_2pc.json",
        chapter="ch09", title="Two-Phase Commit",
    )
    print("Trace written to chapters/ch09_distributed_txn/trace_2pc.json")


if __name__ == "__main__":
    asyncio.run(main())
