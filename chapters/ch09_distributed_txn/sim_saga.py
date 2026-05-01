"""Simulation: Saga pattern — success and partial failure with compensation.

Scenario 1: Happy path — all three steps succeed (place_order, charge_payment, assign_driver).
Scenario 2: Failure at step 3 — assign_driver fails, compensations roll back steps 2 and 1.

Run:
    uv run python -m chapters.ch09_distributed_txn.sim_saga
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch09_distributed_txn.saga import (
    SagaOrchestratorNode,
    SagaServiceNode,
    SagaState,
    SagaStep,
)


FOODDASH_STEPS = [
    SagaStep(
        service="svc-order",
        action="place_order",
        compensate="cancel_order",
        payload={"order_id": "42", "item": "Butter Chicken"},
    ),
    SagaStep(
        service="svc-payment",
        action="charge_payment",
        compensate="refund_payment",
        payload={"order_id": "42", "amount": 499},
    ),
    SagaStep(
        service="svc-driver",
        action="assign_driver",
        compensate="unassign_driver",
        payload={"order_id": "42", "driver": "Rajesh"},
    ),
]


# ── Scenario 1: Happy path ──────────────────────────────────────────

async def scenario_happy(nodes, network, event_log):
    """All saga steps succeed — order is placed, paid, and assigned."""
    await asyncio.sleep(0.2)

    orchestrator = nodes["orchestrator"]
    await orchestrator.start_saga("saga-001", FOODDASH_STEPS)

    await asyncio.sleep(2.0)

    print("\n--- Saga Happy Path Results ---")
    print(f"  Orchestrator state: {orchestrator.saga_state.name}")
    print(f"  Completed sagas: {orchestrator.sagas_completed}")
    for nid in ["svc-order", "svc-payment", "svc-driver"]:
        svc = nodes[nid]
        print(f"  [{nid}] actions={svc.actions_executed} compensations={svc.compensations_executed}")


def factory_happy(node_id, network, peers, event_log):
    if node_id == "orchestrator":
        return SagaOrchestratorNode(node_id, network, peers, event_log)
    return SagaServiceNode(node_id, network, peers, event_log)


# ── Scenario 2: Failure with compensation ───────────────────────────

async def scenario_failure(nodes, network, event_log):
    """Step 3 (assign_driver) fails — compensations undo steps 2 and 1."""
    await asyncio.sleep(0.2)

    orchestrator = nodes["orchestrator"]
    await orchestrator.start_saga("saga-002", FOODDASH_STEPS)

    await asyncio.sleep(3.0)

    print("\n--- Saga Failure + Compensation Results ---")
    print(f"  Orchestrator state: {orchestrator.saga_state.name}")
    print(f"  Completed steps (before failure): {orchestrator.completed_steps}")
    print(f"  Compensated steps: {orchestrator.compensated_steps}")
    print(f"  Sagas completed: {orchestrator.sagas_completed}")

    for nid in ["svc-order", "svc-payment", "svc-driver"]:
        svc = nodes[nid]
        print(
            f"  [{nid}] actions={svc.actions_executed} "
            f"compensations={svc.compensations_executed}"
        )


def factory_failure(node_id, network, peers, event_log):
    if node_id == "orchestrator":
        return SagaOrchestratorNode(node_id, network, peers, event_log)
    if node_id == "svc-driver":
        # driver service fails on assign_driver
        return SagaServiceNode(
            node_id, network, peers, event_log,
            fail_on_action="assign_driver",
        )
    return SagaServiceNode(node_id, network, peers, event_log)


async def main():
    node_ids = ["orchestrator", "svc-order", "svc-payment", "svc-driver"]
    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    # ── Scenario 1: Happy path ──
    print("=" * 60)
    print("Ch09: Saga — Happy Path (FoodDash Order)")
    print("=" * 60)
    print("\nplace_order -> charge_payment -> assign_driver")
    print("All steps succeed.\n")

    events1, nodes1 = await run_simulation(
        node_factory=factory_happy,
        node_ids=node_ids,
        scenario=scenario_happy,
        network_config=config,
        duration=4.0,
    )
    print_trace_summary(events1)

    # ── Scenario 2: Failure with compensation ──
    print("=" * 60)
    print("Ch09: Saga — Failure at Step 3 (No Driver Available)")
    print("=" * 60)
    print("\nplace_order -> charge_payment -> assign_driver (FAILS)")
    print("Compensations: refund_payment -> cancel_order\n")

    events2, nodes2 = await run_simulation(
        node_factory=factory_failure,
        node_ids=node_ids,
        scenario=scenario_failure,
        network_config=config,
        duration=5.0,
    )
    print_trace_summary(events2)

    # export trace
    all_events = events1 + events2
    export_trace(
        all_events,
        node_ids,
        "chapters/ch09_distributed_txn/trace_saga.json",
        chapter="ch09", title="Saga Pattern — Compensating Transactions",
    )
    print("Trace written to chapters/ch09_distributed_txn/trace_saga.json")


if __name__ == "__main__":
    asyncio.run(main())
