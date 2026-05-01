# Chapter 02: Eventual Consistency

## The Scene

It's 2am in Mumbai. The US-East region just lost connectivity to Asia-Pacific. Two customers in different regions are modifying the same order — one is cancelling, the other's driver is accepting the delivery.

Priya's phone buzzes. The on-call engineer: *"Mumbai is partitioned from Singapore. Should we go read-only?"*

With single-leader replication, the answer is yes — if the leader is unreachable, the system is stuck. But FoodDash can't afford downtime. Customers ordering at 2am in Singapore shouldn't care about a network issue in Mumbai.

So Priya makes a decision: *"Let every data center accept writes independently. We'll sync them up when the partition heals."*

This is **eventual consistency** — the guarantee that if no new writes occur, all replicas will eventually converge to the same state. It's the foundation of systems like Cassandra, DynamoDB, and Riak.

## How It Works

**Multi-master replication**: every node accepts reads AND writes. No single point of failure.

**Anti-entropy (gossip)**: nodes periodically exchange state with random peers. Like rumor spreading in a village — eventually everyone hears the news.

```
Every T seconds:
    peer = random_choice(peers)
    send(peer, my_state)

On receive gossip(remote_state):
    for each key in remote_state:
        if remote_state[key].timestamp > my_state[key].timestamp:
            my_state[key] = remote_state[key]  # remote wins (LWW)
```

**Convergence**: given enough gossip rounds and no new writes, all nodes converge to the same state. The math works out — it's essentially epidemic spreading.

## The Conflict Problem

Convergence is great, but **what about conflicting writes?** When two DCs write different values for the same key during a partition, someone loses.

### Last-Writer-Wins (LWW)

The simplest resolution: the write with the highest timestamp wins.

```
Mumbai at t=100.008:  order_status = "cancelled"
Singapore at t=100.003: order_status = "driver_accepted"

LWW winner: "cancelled" (Mumbai's clock was ahead)
LWW loser: "driver_accepted" is silently dropped
```

**Problems with LWW:**
1. Clock skew determines the winner, not causality
2. The "losing" write vanishes with no trace — no error, no notification
3. Both operations were legitimate — LWW can't express "these are in conflict"

### When LWW Is Acceptable
- Caching: if you're caching data from a primary source, LWW is fine
- Last-touch-wins semantics: profile settings, preferences
- Idempotent writes: incrementing a counter isn't — but setting "last seen at" is

### When LWW Is Dangerous
- Financial transactions: you can't silently drop a payment
- State machines: order status transitions have valid/invalid sequences
- Anything where "both happened" is a meaningful answer

## Simulations

### `sim_eventual.py`
Three DCs write independently during a partition. Watch gossip converge after the partition heals — and notice that one conflicting write is silently dropped.

### `sim_conflicts.py`
The FoodDash nightmare: customer cancels order on Mumbai, driver accepts on Singapore. LWW picks a winner. Someone loses.

## Production Depth

- **Cassandra**: eventual consistency by default. Uses LWW with microsecond timestamps. Supports tunable consistency (ONE, QUORUM, ALL) per query. Anti-entropy via Merkle trees (`nodetool repair`).
- **DynamoDB**: offers eventual and strong consistency reads. Uses vector clocks for conflict detection (returns all conflicting versions to the application). Application must resolve conflicts.
- **Riak**: stores all conflicting versions (siblings). Uses dotted version vectors. Application chooses a resolution strategy.
- **CouchDB**: stores the full conflict history. Deterministic winner (highest rev hash) but conflicts are preserved for later resolution.

## Trade-offs

| Approach | Benefit | Cost |
|----------|---------|------|
| Multi-master writes | Available during partitions | Conflicts |
| LWW conflict resolution | Simple, automatic | Lossy — silently drops writes |
| Gossip anti-entropy | Eventually converges | Convergence time is O(log N) rounds |
| Store all versions | No data loss | Application must resolve conflicts |
| Merge function | Custom resolution | Complex, must be commutative/associative |

## Bridge to Chapter 3

Eventual consistency solves availability — every DC can accept writes even during partitions. But LWW conflict resolution is like a coin flip with extra steps. The "winner" depends on clock skew, not on what actually happened first.

We need a way to answer: **"Did event A happen before event B, or are they truly concurrent?"** Physical clocks can't answer this (they disagree). We need **logical clocks** — a way to track causality without synchronized time.

→ [Chapter 03: Logical Clocks](../ch03_logical_clocks/)
