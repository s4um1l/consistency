"""Simulation: Combined FoodDash Architecture — Multiple Consistency Models.

Demonstrates how a real food-delivery platform uses different consistency
models for different subsystems, based on each subsystem's requirements.

  - Raft consensus for payment processing (CP — can't lose money)
  - CRDTs (G-Counter) for menu view counts (AP — eventual is fine)
  - Quorum reads for order status (tunable consistency)
  - Saga for order workflow (place -> charge -> assign driver)

Run:
    uv run python -m chapters.ch11_synthesis.sim_combined
"""

from __future__ import annotations

import asyncio
import time

from consistency.logger import EventLog
from consistency.network import Network, NetworkConfig
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary

from chapters.ch11_synthesis.decision_tree import recommend, Recommendation


# =====================================================================
# Subsystem 1: Payment Processing via Raft Consensus (CP)
# =====================================================================

class PaymentLog:
    """A simplified Raft-like replicated payment log.

    In a real system this would use the Raft implementation from Ch07.
    Here we show the essential idea: a leader serialises payments and
    replicates to a majority before acknowledging.
    """

    def __init__(self, replicas: int = 3):
        self.replicas = replicas
        self.majority = replicas // 2 + 1
        self.log: list[dict] = []
        self.committed: list[dict] = []

    def propose_payment(self, order_id: str, amount: float) -> dict:
        """Leader proposes a payment — appends to log."""
        entry = {
            "order_id": order_id,
            "amount": amount,
            "term": 1,
            "index": len(self.log),
            "status": "proposed",
        }
        self.log.append(entry)
        return entry

    def replicate(self, entry: dict) -> int:
        """Simulate replication to followers. Returns ack count."""
        # In real Raft, this waits for majority AppendEntries RPCs.
        # Here we simulate all replicas acknowledging.
        return self.replicas

    def commit(self, entry: dict) -> bool:
        """Commit if we have a majority of acks."""
        acks = self.replicate(entry)
        if acks >= self.majority:
            entry["status"] = "committed"
            self.committed.append(entry)
            return True
        return False


# =====================================================================
# Subsystem 2: Menu View Counter via G-Counter CRDT (AP)
# =====================================================================

class GCounterViewTracker:
    """A G-Counter CRDT for tracking menu item view counts.

    Each datacenter maintains its own counter and they merge via max().
    This is the same CRDT from Ch04 — here we show it in context.
    """

    def __init__(self, datacenters: list[str]):
        self.counters: dict[str, int] = {dc: 0 for dc in datacenters}

    def increment(self, datacenter: str) -> None:
        """Record a view at the given datacenter."""
        self.counters[datacenter] = self.counters.get(datacenter, 0) + 1

    def query(self) -> int:
        """Total views across all datacenters."""
        return sum(self.counters.values())

    def merge(self, other: GCounterViewTracker) -> None:
        """Merge with another replica's counter (element-wise max)."""
        for dc, count in other.counters.items():
            self.counters[dc] = max(self.counters.get(dc, 0), count)

    def state(self) -> dict[str, int]:
        return dict(self.counters)


# =====================================================================
# Subsystem 3: Order Status via Quorum Reads (Tunable)
# =====================================================================

class QuorumOrderStatus:
    """Quorum-based order status with tunable consistency.

    N replicas, configurable W and R. When W+R > N, every read
    is guaranteed to see the latest write (from Ch08).
    """

    def __init__(self, n: int = 3, w: int = 2, r: int = 2):
        self.n = n
        self.w = w
        self.r = r
        # Each replica stores {order_id: (status, timestamp)}
        self.replicas: list[dict[str, tuple[str, float]]] = [
            {} for _ in range(n)
        ]

    @property
    def strong(self) -> bool:
        """True if W+R > N (quorum overlap guarantees consistency)."""
        return self.w + self.r > self.n

    def write(self, order_id: str, status: str) -> int:
        """Write to W replicas. Returns number of acks."""
        ts = time.monotonic()
        acks = 0
        for i in range(self.n):
            if acks >= self.w:
                break
            existing = self.replicas[i].get(order_id)
            if existing is None or existing[1] < ts:
                self.replicas[i][order_id] = (status, ts)
                acks += 1
        return acks

    def read(self, order_id: str) -> str | None:
        """Read from R replicas, return value with highest timestamp."""
        results: list[tuple[str, float]] = []
        read_count = 0
        for i in range(self.n):
            if read_count >= self.r:
                break
            entry = self.replicas[i].get(order_id)
            if entry is not None:
                results.append(entry)
            read_count += 1

        if not results:
            return None
        # Return the value with the highest timestamp
        return max(results, key=lambda x: x[1])[0]


# =====================================================================
# Subsystem 4: Order Workflow via Saga Pattern
# =====================================================================

class SagaWorkflow:
    """Simplified saga demonstrating the compensating-transaction pattern.

    In a real system this would use the Saga implementation from Ch09.
    """

    def __init__(self):
        self.steps_completed: list[str] = []
        self.compensations_run: list[str] = []
        self.status: str = "pending"

    def execute(
        self,
        steps: list[tuple[str, str]],  # (action, compensation)
        fail_at: int | None = None,
    ) -> str:
        """Execute saga steps. If fail_at is set, simulate failure."""
        for i, (action, compensation) in enumerate(steps):
            if fail_at is not None and i == fail_at:
                # Step failed — compensate in reverse
                self.status = "compensating"
                for comp_action in reversed(self.steps_completed):
                    self.compensations_run.append(f"undo_{comp_action}")
                self.status = "compensated"
                return self.status

            self.steps_completed.append(action)

        self.status = "completed"
        return self.status


# =====================================================================
# Combined Simulation
# =====================================================================

def run_combined_simulation() -> None:
    """Run the full FoodDash combined architecture simulation."""

    print("=" * 68)
    print("Ch11: FoodDash Combined Architecture Simulation")
    print("=" * 68)
    print()
    print("FoodDash has grown to serve millions of orders across multiple")
    print("datacenters. Each subsystem uses the consistency model that best")
    print("fits its requirements.")
    print()

    # ── 1. Payment Processing (Raft / CP) ──────────────────────────

    print("-" * 68)
    print("SUBSYSTEM 1: Payment Processing (Raft Consensus — CP)")
    print("-" * 68)

    rec = recommend(
        operation_type="financial",
        strong_consistency_needed=True,
        partition_tolerant=True,
    )
    print(f"  Decision: {rec.approach} [{rec.category}]")
    print(f"  Why: {rec.rationale[:120]}")
    print()

    payments = PaymentLog(replicas=3)

    # Process a payment
    entry = payments.propose_payment("order-42", 499.0)
    print(f"  Proposed: {entry}")

    success = payments.commit(entry)
    print(f"  Committed: {success} (majority={payments.majority} acked)")
    print(f"  Payment log: {payments.committed}")
    print(f"  Guarantee: linearizable — once committed, all future reads")
    print(f"             see this payment. No double charges possible.")
    print()

    # ── 2. Menu View Counter (CRDT / AP) ───────────────────────────

    print("-" * 68)
    print("SUBSYSTEM 2: Menu View Counts (G-Counter CRDT — AP)")
    print("-" * 68)

    rec = recommend(
        latency_sensitive=True,
        strong_consistency_needed=False,
        conflict_resolution="merge",
        operation_type="write_heavy",
    )
    print(f"  Decision: {rec.approach} [{rec.category}]")
    print(f"  Why: {rec.rationale[:120]}")
    print()

    datacenters = ["dc-mumbai", "dc-delhi", "dc-bangalore"]
    dc_mumbai = GCounterViewTracker(datacenters)
    dc_delhi = GCounterViewTracker(datacenters)
    dc_bangalore = GCounterViewTracker(datacenters)

    # Simulate views at different datacenters
    for _ in range(150):
        dc_mumbai.increment("dc-mumbai")
    for _ in range(90):
        dc_delhi.increment("dc-delhi")
    for _ in range(60):
        dc_bangalore.increment("dc-bangalore")

    print(f"  Before merge:")
    print(f"    Mumbai:    {dc_mumbai.state()} -> total={dc_mumbai.query()}")
    print(f"    Delhi:     {dc_delhi.state()} -> total={dc_delhi.query()}")
    print(f"    Bangalore: {dc_bangalore.state()} -> total={dc_bangalore.query()}")

    # Merge (simulating async gossip replication)
    dc_mumbai.merge(dc_delhi)
    dc_mumbai.merge(dc_bangalore)
    dc_delhi.merge(dc_mumbai)
    dc_bangalore.merge(dc_mumbai)

    print(f"  After merge (gossip replication):")
    print(f"    Mumbai:    {dc_mumbai.state()} -> total={dc_mumbai.query()}")
    print(f"    Delhi:     {dc_delhi.state()} -> total={dc_delhi.query()}")
    print(f"    Bangalore: {dc_bangalore.state()} -> total={dc_bangalore.query()}")
    print(f"  Guarantee: all replicas converge to {dc_mumbai.query()} views.")
    print(f"             No coordination needed — merge is commutative.")
    print()

    # ── 3. Order Status (Quorum / Tunable) ─────────────────────────

    print("-" * 68)
    print("SUBSYSTEM 3: Order Status (Quorum Reads/Writes — Tunable)")
    print("-" * 68)

    rec = recommend(
        latency_sensitive=True,
        strong_consistency_needed=True,
        operation_type="read_heavy",
    )
    print(f"  Decision: {rec.approach} [{rec.category}]")
    print(f"  Why: {rec.rationale[:120]}")
    print()

    status_store = QuorumOrderStatus(n=3, w=2, r=2)
    print(f"  Config: N={status_store.n}, W={status_store.w}, R={status_store.r}")
    print(f"  W+R={status_store.w + status_store.r} > N={status_store.n}: "
          f"{'yes' if status_store.strong else 'no'} (strong consistency)")

    # Write and read order status
    acks = status_store.write("order-42", "preparing")
    print(f"  Write 'preparing': {acks} acks")

    current = status_store.read("order-42")
    print(f"  Read order-42: '{current}'")

    acks = status_store.write("order-42", "out_for_delivery")
    print(f"  Write 'out_for_delivery': {acks} acks")

    current = status_store.read("order-42")
    print(f"  Read order-42: '{current}'")
    print(f"  Guarantee: W+R > N means every read sees the latest write.")
    print()

    # ── 4. Order Workflow (Saga) ───────────────────────────────────

    print("-" * 68)
    print("SUBSYSTEM 4: Order Workflow (Saga — Compensating Transactions)")
    print("-" * 68)

    rec = recommend(
        strong_consistency_needed=False,
        conflict_resolution="manual",
        operation_type="mixed",
    )
    print(f"  Decision: {rec.approach} [{rec.category}]")
    print(f"  Why: {rec.rationale[:120]}")
    print()

    # Happy path
    saga_ok = SagaWorkflow()
    steps = [
        ("place_order", "cancel_order"),
        ("charge_payment", "refund_payment"),
        ("assign_driver", "unassign_driver"),
    ]
    result = saga_ok.execute(steps)
    print(f"  Happy path: {saga_ok.steps_completed} -> {result}")

    # Failure path
    saga_fail = SagaWorkflow()
    result = saga_fail.execute(steps, fail_at=2)
    print(f"  Failure at step 3:")
    print(f"    Completed: {saga_fail.steps_completed}")
    print(f"    Compensations: {saga_fail.compensations_run}")
    print(f"    Status: {result}")
    print(f"  Guarantee: if assign_driver fails, payment is refunded and")
    print(f"             order is cancelled. No orphaned charges.")
    print()

    # ── Summary ────────────────────────────────────────────────────

    print("=" * 68)
    print("ARCHITECTURE SUMMARY")
    print("=" * 68)
    print()
    print("  Subsystem            | Model      | Category | Chapter")
    print("  ---------------------|------------|----------|--------")
    print("  Payment processing   | Raft       | CP       | Ch07")
    print("  Menu view counts     | G-Counter  | AP       | Ch04")
    print("  Order status         | Quorum R/W | Tunable  | Ch08")
    print("  Order workflow       | Saga       | AP       | Ch09")
    print()
    print("  Key insight: there is no single 'best' consistency model.")
    print("  The right choice depends on the specific requirements of")
    print("  each subsystem. A well-designed distributed system uses")
    print("  MULTIPLE models, each where it fits best.")
    print()


def main() -> None:
    run_combined_simulation()


if __name__ == "__main__":
    main()
