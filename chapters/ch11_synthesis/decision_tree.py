"""Chapter 11: Synthesis — Decision Framework for Distributed Consistency.

A pure-function decision helper that recommends consistency approaches
based on system requirements. No external dependencies, no async.

Usage:
    uv run python -m chapters.ch11_synthesis.decision_tree
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Recommendation:
    """A consistency approach recommendation with rationale."""

    approach: str
    category: Literal["CP", "AP", "tunable"]
    description: str
    rationale: str
    real_world_examples: list[str]
    tradeoffs: str


# ── Decision logic ──────────────────────────────────────────────────

def recommend(
    *,
    latency_sensitive: bool = False,
    partition_tolerant: bool = True,
    strong_consistency_needed: bool = False,
    conflict_resolution: Literal["lww", "merge", "manual", "none"] = "none",
    operation_type: Literal["read_heavy", "write_heavy", "mixed", "financial"] = "mixed",
) -> Recommendation:
    """Recommend a consistency approach based on requirements.

    Args:
        latency_sensitive: True if the system must respond within
            low-millisecond budgets (e.g. view counters, analytics).
        partition_tolerant: True if the system must remain available
            during network partitions. Almost always True in practice.
        strong_consistency_needed: True if linearizability or
            serializability is required (e.g. payments, inventory).
        conflict_resolution: How concurrent writes should be resolved.
            "lww" = last-writer-wins, "merge" = automatic merge via CRDTs,
            "manual" = application-level resolution, "none" = conflicts
            are prevented by the protocol.
        operation_type: Dominant workload pattern.

    Returns:
        A Recommendation with the suggested approach and rationale.
    """

    # ── Financial / strict consistency ──────────────────────────────
    if operation_type == "financial":
        if partition_tolerant and strong_consistency_needed:
            return Recommendation(
                approach="Raft / Multi-Paxos consensus",
                category="CP",
                description=(
                    "Use a consensus protocol (Raft or Paxos) to "
                    "replicate a linearizable log. The leader serialises "
                    "all writes and the cluster rejects requests during "
                    "leader elections — sacrificing availability for "
                    "correctness."
                ),
                rationale=(
                    "Financial operations (payments, balance updates) "
                    "cannot tolerate lost or duplicated writes. Consensus "
                    "guarantees every committed entry is durable and "
                    "agreed upon by a majority."
                ),
                real_world_examples=[
                    "etcd (Kubernetes coordination)",
                    "CockroachDB (serializable SQL)",
                    "Google Spanner (external consistency via TrueTime)",
                ],
                tradeoffs=(
                    "Higher write latency (majority round-trip), "
                    "unavailable during leader elections, limited "
                    "write throughput (single leader bottleneck)."
                ),
            )
        # Financial but not partition-tolerant (single-DC)
        return Recommendation(
            approach="Two-Phase Commit (2PC)",
            category="CP",
            description=(
                "Coordinate an atomic commit across services using a "
                "transaction coordinator. All participants must vote "
                "YES for the transaction to commit."
            ),
            rationale=(
                "Within a single datacenter where partitions are rare, "
                "2PC provides strong atomicity across multiple services "
                "without the complexity of full consensus."
            ),
            real_world_examples=[
                "PostgreSQL prepared transactions",
                "MySQL XA transactions",
                "Oracle distributed transactions",
            ],
            tradeoffs=(
                "Blocking if coordinator crashes. Not suitable across "
                "wide-area networks where partitions are common."
            ),
        )

    # ── Strong consistency needed (non-financial) ──────────────────
    if strong_consistency_needed:
        if latency_sensitive:
            return Recommendation(
                approach="Quorum reads/writes (tunable: W+R>N)",
                category="tunable",
                description=(
                    "Set write and read quorum sizes so W+R > N, "
                    "guaranteeing every read sees the latest write. "
                    "Tune W and R to shift latency between reads and "
                    "writes."
                ),
                rationale=(
                    "You need strong consistency but also care about "
                    "latency. Quorum-based systems let you tune the "
                    "tradeoff: W=1,R=N for fast writes, or W=N,R=1 "
                    "for fast reads."
                ),
                real_world_examples=[
                    "Apache Cassandra (QUORUM consistency level)",
                    "Amazon DynamoDB (strongly consistent reads)",
                    "Riak (configurable N/R/W)",
                ],
                tradeoffs=(
                    "Must wait for slowest node in the quorum. "
                    "Sloppy quorums trade consistency for availability "
                    "under partitions."
                ),
            )
        return Recommendation(
            approach="Raft / Multi-Paxos consensus",
            category="CP",
            description=(
                "Leader-based consensus where the leader serialises "
                "writes and replicates to a majority before "
                "acknowledging."
            ),
            rationale=(
                "Strong consistency without latency constraints makes "
                "consensus protocols the natural choice — they provide "
                "linearizability with well-understood failure modes."
            ),
            real_world_examples=[
                "etcd",
                "Apache ZooKeeper (ZAB, Paxos-like)",
                "CockroachDB",
            ],
            tradeoffs=(
                "Writes go through a single leader, limiting "
                "throughput. Unavailable during leader elections."
            ),
        )

    # ── Latency-sensitive, eventual is acceptable ──────────────────
    if latency_sensitive and not strong_consistency_needed:
        if conflict_resolution == "merge":
            return Recommendation(
                approach="CRDTs (Conflict-free Replicated Data Types)",
                category="AP",
                description=(
                    "Use mathematically-guaranteed merge functions "
                    "(G-Counter, PN-Counter, OR-Set, LWW-Register) "
                    "so replicas converge without coordination."
                ),
                rationale=(
                    "When you need low-latency writes at every replica "
                    "and can express your data as a CRDT, you get "
                    "automatic conflict resolution with guaranteed "
                    "convergence — no coordination overhead."
                ),
                real_world_examples=[
                    "Redis CRDT (active-active geo-replication)",
                    "Riak (built-in CRDT types)",
                    "SoundCloud Roshi (CRDT-based feed)",
                ],
                tradeoffs=(
                    "Limited to data types with commutative/idempotent "
                    "merge. Growing state (tombstones, version vectors) "
                    "can increase memory usage over time."
                ),
            )
        return Recommendation(
            approach="Eventual consistency (async replication)",
            category="AP",
            description=(
                "Accept writes at any replica immediately, replicate "
                "asynchronously. Conflicts resolved by last-writer-wins "
                "or application-level logic."
            ),
            rationale=(
                "For read-heavy, latency-sensitive workloads where "
                "temporary staleness is acceptable (view counts, "
                "caches, user preferences), eventual consistency "
                "gives the best performance."
            ),
            real_world_examples=[
                "Amazon DynamoDB (eventually consistent reads)",
                "Apache Cassandra (ONE consistency level)",
                "DNS",
            ],
            tradeoffs=(
                "Stale reads possible. Concurrent writes may conflict — "
                "need a conflict resolution strategy (LWW, vector "
                "clocks, application merge)."
            ),
        )

    # ── Write-heavy with merge ─────────────────────────────────────
    if operation_type == "write_heavy" and conflict_resolution == "merge":
        return Recommendation(
            approach="CRDTs (Conflict-free Replicated Data Types)",
            category="AP",
            description=(
                "CRDT counters, sets, and registers let every replica "
                "accept writes locally and merge deterministically."
            ),
            rationale=(
                "Write-heavy workloads with mergeable data are the "
                "sweet spot for CRDTs — no coordination on writes, "
                "automatic convergence on reads."
            ),
            real_world_examples=[
                "Redis CRDT",
                "Riak data types",
                "Automerge / Yjs (collaborative editing)",
            ],
            tradeoffs=(
                "Not all data structures have CRDT equivalents. "
                "State-based CRDTs can grow large."
            ),
        )

    # ── Multi-service workflows ────────────────────────────────────
    if conflict_resolution == "manual":
        return Recommendation(
            approach="Saga pattern (choreography or orchestration)",
            category="AP",
            description=(
                "Break cross-service transactions into local steps, "
                "each with a compensating action. On failure, execute "
                "compensations in reverse order."
            ),
            rationale=(
                "When operations span multiple services and you need "
                "application-level conflict resolution, sagas provide "
                "eventual atomicity without distributed locking."
            ),
            real_world_examples=[
                "Uber trip lifecycle",
                "Airbnb booking workflow",
                "Order-payment-delivery pipelines",
            ],
            tradeoffs=(
                "Compensations must be idempotent. Intermediate "
                "states are visible (no isolation). Complex failure "
                "modes require careful design."
            ),
        )

    # ── Default: tunable quorum ────────────────────────────────────
    return Recommendation(
        approach="Quorum reads/writes (tunable consistency)",
        category="tunable",
        description=(
            "Configure N replicas with tunable W (write quorum) and "
            "R (read quorum). Adjust W+R relative to N based on your "
            "consistency vs. availability needs."
        ),
        rationale=(
            "When requirements don't clearly push toward CP or AP, "
            "a tunable quorum system gives you a dial between the "
            "two extremes. Start with W+R > N and relax as needed."
        ),
        real_world_examples=[
            "Apache Cassandra",
            "Amazon DynamoDB",
            "ScyllaDB",
        ],
        tradeoffs=(
            "Requires careful tuning. W+R > N ensures consistency "
            "but costs latency. W+R <= N gives speed but allows "
            "stale reads."
        ),
    )


# ── Database positioning on the consistency spectrum ────────────────

DATABASE_PROFILES: dict[str, dict] = {
    "etcd": {
        "consistency": "strong (linearizable)",
        "protocol": "Raft",
        "category": "CP",
        "use_case": "Configuration, coordination, leader election",
        "cap_position": "CP — refuses writes without quorum",
    },
    "Google Spanner": {
        "consistency": "external consistency (strongest)",
        "protocol": "Paxos + TrueTime",
        "category": "CP",
        "use_case": "Global SQL, financial systems",
        "cap_position": "CP — uses synchronized clocks to minimize unavailability",
    },
    "CockroachDB": {
        "consistency": "serializable",
        "protocol": "Raft + hybrid logical clocks",
        "category": "CP",
        "use_case": "Distributed SQL, multi-region OLTP",
        "cap_position": "CP — prefers consistency, uses leaseholder reads for speed",
    },
    "Apache Cassandra": {
        "consistency": "tunable (ONE to ALL)",
        "protocol": "Quorum replication, gossip",
        "category": "tunable (AP default)",
        "use_case": "Time-series, IoT, high-write workloads",
        "cap_position": "AP by default, CP with QUORUM or higher",
    },
    "Amazon DynamoDB": {
        "consistency": "tunable (eventual or strong)",
        "protocol": "Quorum + Paxos for transactions",
        "category": "tunable (AP default)",
        "use_case": "Serverless apps, gaming leaderboards, carts",
        "cap_position": "AP by default, CP for strongly consistent reads",
    },
    "Redis": {
        "consistency": "eventual (async replication)",
        "protocol": "Leader-follower async replication",
        "category": "AP",
        "use_case": "Caching, sessions, pub/sub, rate limiting",
        "cap_position": "AP — async replication can lose acknowledged writes",
    },
}


def print_database_profiles() -> None:
    """Print a comparison table of real database consistency profiles."""
    print("\n" + "=" * 72)
    print("Real Database Consistency Profiles")
    print("=" * 72)

    for name, profile in DATABASE_PROFILES.items():
        print(f"\n  {name}")
        print(f"    Consistency : {profile['consistency']}")
        print(f"    Protocol    : {profile['protocol']}")
        print(f"    Category    : {profile['category']}")
        print(f"    Use case    : {profile['use_case']}")
        print(f"    CAP position: {profile['cap_position']}")


# ── Interactive CLI ─────────────────────────────────────────────────

def main() -> None:
    """Run the decision tree interactively."""
    print("=" * 60)
    print("Ch11: Distributed Consistency Decision Framework")
    print("=" * 60)
    print()

    # Example scenarios demonstrating the decision tree
    scenarios = [
        {
            "name": "Payment processing",
            "args": {
                "latency_sensitive": False,
                "partition_tolerant": True,
                "strong_consistency_needed": True,
                "conflict_resolution": "none",
                "operation_type": "financial",
            },
        },
        {
            "name": "Menu view counter",
            "args": {
                "latency_sensitive": True,
                "partition_tolerant": True,
                "strong_consistency_needed": False,
                "conflict_resolution": "merge",
                "operation_type": "write_heavy",
            },
        },
        {
            "name": "Order status lookup",
            "args": {
                "latency_sensitive": True,
                "partition_tolerant": True,
                "strong_consistency_needed": True,
                "conflict_resolution": "none",
                "operation_type": "read_heavy",
            },
        },
        {
            "name": "Order workflow (place -> charge -> deliver)",
            "args": {
                "latency_sensitive": False,
                "partition_tolerant": True,
                "strong_consistency_needed": False,
                "conflict_resolution": "manual",
                "operation_type": "mixed",
            },
        },
        {
            "name": "User session cache",
            "args": {
                "latency_sensitive": True,
                "partition_tolerant": True,
                "strong_consistency_needed": False,
                "conflict_resolution": "lww",
                "operation_type": "read_heavy",
            },
        },
        {
            "name": "Single-DC database transaction",
            "args": {
                "latency_sensitive": False,
                "partition_tolerant": False,
                "strong_consistency_needed": True,
                "conflict_resolution": "none",
                "operation_type": "financial",
            },
        },
    ]

    for scenario in scenarios:
        rec = recommend(**scenario["args"])
        print(f"  Scenario: {scenario['name']}")
        print(f"  Requirements: {scenario['args']}")
        print(f"  --> {rec.approach} [{rec.category}]")
        print(f"      {rec.rationale[:100]}...")
        print(f"      Examples: {', '.join(rec.real_world_examples[:2])}")
        print()

    print_database_profiles()


if __name__ == "__main__":
    main()
