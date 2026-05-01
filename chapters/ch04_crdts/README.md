# Chapter 04: CRDTs — Conflict-Free Replicated Data Types

## The Scene

After implementing vector clocks (Ch03), FoodDash can now *detect* concurrent writes. But detection isn't resolution. When Mumbai and Singapore concurrently edit the same menu item, the system flags a conflict — and then what? Show it to the user? Roll back one? Let the application decide?

Arjun proposes a different approach: *"What if the data structures themselves were designed so that concurrent modifications always converge to the same result — automatically, without coordination?"*

That's not magic — it's math. A **CRDT** is a data structure where the merge operation is:
- **Commutative**: merge(A, B) = merge(B, A) — order doesn't matter
- **Associative**: merge(A, merge(B, C)) = merge(merge(A, B), C) — grouping doesn't matter  
- **Idempotent**: merge(A, A) = A — duplicates are harmless

These three properties guarantee that no matter what order replicas receive updates, they'll all converge to the same state. No coordination needed. No conflicts possible.

## The CRDTs

### G-Counter (Grow-only Counter)
**Use case**: counting total orders per restaurant across DCs.

Each node maintains its own counter. The global count is the sum. Merge = element-wise max.

```
Mumbai: {M:5, S:0, F:0}  → value = 5
Singapore: {M:0, S:3, F:0}  → value = 3
After merge: {M:5, S:3, F:0}  → value = 8
```

### PN-Counter (Positive-Negative)
**Use case**: inventory (stock added, items consumed).

Two G-Counters: P for increments, N for decrements. Value = P - N.

### OR-Set (Observed-Remove Set)
**Use case**: set of active menu items across DCs.

Each add is tagged with a unique ID. Remove only removes observed tags. Concurrent add + remove → add wins (the new tag wasn't observed by the remove).

### LWW-Register (Last-Writer-Wins Register)
**Use case**: order status field.

Simplest CRDT — highest timestamp wins. Still lossy, but at least it's a proper CRDT with defined merge semantics.

## Simulations

### `sim_crdt_merge.py`
Interactive demonstration of all four CRDTs. Watch concurrent edits merge automatically across DCs. The OR-Set demo is particularly satisfying — an item removed on one DC but concurrently added on another survives the merge.

## Production Depth

- **Riak**: ships built-in CRDTs (counters, sets, maps, flags, registers). Uses dotted version vectors for efficient OR-Set implementation.
- **Redis (CRDTs)**: Redis Enterprise supports CRDT-based active-active geo-distribution. G-Counter for counters, OR-Set for sets.
- **Automerge/Yjs**: CRDT-based libraries for collaborative editing (Google Docs-style). Text editing CRDTs (RGA, LSEQ) handle concurrent insertions.
- **Cassandra counters**: Use a distributed counter similar to PN-Counter. Known to have edge cases with counter resets.

## Systems Constraints

| CRDT | Space | Merge Time | Semantics |
|------|-------|-----------|-----------|
| G-Counter | O(N) — N nodes | O(N) | Grow only |
| PN-Counter | O(2N) | O(N) | Increment + decrement |
| OR-Set | O(elements × adds) | O(elements) | Add/remove, add-wins |
| LWW-Register | O(1) | O(1) | Last write wins (lossy) |

## Trade-offs

| Approach | Benefit | Cost |
|----------|---------|------|
| G-Counter | Simple, exact count | Can only grow |
| PN-Counter | Supports decrement | Can go negative, no reset |
| OR-Set | Add-wins, no data loss | Grows with unique adds (tombstone bloat) |
| LWW-Register | Simple, O(1) space | Lossy — drops concurrent writes |
| Custom merge functions | Application-specific resolution | Must be commutative/associative/idempotent |

## Bridge to Chapter 5

CRDTs beautifully solve data convergence for specific data structures. But not everything fits CRDT semantics:

- **Payment processing** needs exactly-once semantics — you can't "merge" two payment attempts
- **Leader designation** needs exactly one node to be in charge — you can't have two leaders
- **State machines** have valid transition rules — you can't merge "cancelled" and "dispatched" arbitrarily

For these cases, we need **coordination** — we need the cluster to agree on one answer. And the first step toward coordination is: who's in charge?

→ [Chapter 05: Leader Election](../ch05_leader_election/)
