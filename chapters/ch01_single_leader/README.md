# Chapter 01: Single Leader Replication

## The Scene

After the disaster scenarios from Chapter 0, Priya makes a pragmatic decision: *"Let's start simple. Mumbai is our primary data center — it handles all the writes. Singapore and Frankfurt just replicate from Mumbai and serve reads to local customers."*

This is **single-leader replication** — the most common distributed architecture in the real world. MySQL replication, PostgreSQL streaming replication, MongoDB replica sets, Redis replication — they all work this way at their core.

The idea is beautiful in its simplicity:
- **One leader** (Mumbai) handles all writes. There's exactly one source of truth.
- **Multiple followers** (Singapore, Frankfurt) replicate the leader's write log.
- **Reads** can go to any node — followers serve local customers with low latency.
- **Consistency** is guaranteed because all writes are serialized through the leader.

But there are two critical questions Priya hasn't answered yet:

1. **Sync or async replication?** Does the leader wait for followers to confirm before telling the client "your write succeeded"?
2. **What happens when the leader dies?**

## Synchronous vs Asynchronous Replication

### Synchronous (strong durability)
```
Client → Leader: write(order=42)
Leader → Follower1: replicate(order=42)
Leader → Follower2: replicate(order=42)
Follower1 → Leader: ack
Follower2 → Leader: ack
Leader → Client: confirmed ✓
```

**Benefit:** If the leader crashes right after confirming, the data is safe on followers.
**Cost:** Every write waits for the slowest follower. If Singapore has a network hiccup, Mumbai writes stall.

### Asynchronous (better latency)
```
Client → Leader: write(order=42)
Leader → Client: confirmed ✓  (immediate!)
Leader → Follower1: replicate(order=42)  (background)
Leader → Follower2: replicate(order=42)  (background)
```

**Benefit:** Writes are fast — client doesn't wait for replication.
**Cost:** If the leader crashes before replication completes, **confirmed writes can be lost.**

### Semi-synchronous (the compromise)
Wait for at least one follower to ack (not all). PostgreSQL calls this *synchronous_commit*. It's the sweet spot most production systems use.

## The Replication Lag Problem

Even with async replication working perfectly, followers are always slightly behind the leader. This creates **stale reads**:

```
t=0: Client writes order_status="confirmed" to leader (Mumbai)
t=0: Leader confirms to client
t=1: Client reads from follower (Singapore)  →  order_status=??? (not replicated yet!)
```

This is called **read-your-writes consistency** — you wrote something, but immediately reading it back gives you old data. Solutions:
- Read from the leader for recently-written keys
- Track replication position and wait for the follower to catch up
- Use *monotonic reads* — pin a client to one replica

## Simulations

### `sim_replication.py`
Compare sync and async replication. Watch the leader write, replicate to followers, and observe the latency difference. See how a follower read might return stale data with async replication.

### `sim_leader_failure.py`
The leader crashes after accepting a write. With async replication, the write might be confirmed to the client but lost when the leader dies. Followers are stuck with stale data and can't accept new writes.

## Production Depth

- **PostgreSQL streaming replication**: WAL (Write-Ahead Log) is shipped to followers. `synchronous_commit` controls whether the leader waits. `recovery_target_timeline` helps followers follow a new leader after failover.
- **MySQL replication**: Binary log (binlog) replication. Semi-sync replication (`rpl_semi_sync_master`) waits for at least one replica ack. GTID (Global Transaction IDs) track replication position.
- **MongoDB replica sets**: Oplog (operations log) is replicated. Write concern (`w: "majority"`) controls durability. Automatic failover with election (covered in Ch05).
- **Redis replication**: Async by default. `WAIT` command can block until replicas confirm. No automatic failover without Redis Sentinel or Cluster.

## Systems Constraints

| Metric | Sync Replication | Async Replication |
|--------|-----------------|-------------------|
| Write latency | RTT to slowest follower | Local only |
| Durability on leader crash | No data loss | Up to N seconds of writes lost |
| Availability during follower outage | Writes blocked | Writes continue |
| Read staleness | None (if reading from acked follower) | Replication lag (ms to seconds) |

## Trade-offs

| Approach | Benefit | Cost |
|----------|---------|------|
| Sync replication | No data loss on crash | High write latency, blocked by slow followers |
| Async replication | Low write latency | Data loss if leader crashes |
| Semi-sync (1 ack) | Balance of durability and speed | Still blocked by one follower |
| Read from leader | No stale reads | Leader becomes bottleneck for reads too |
| Sticky sessions | Monotonic reads | Uneven load distribution |

## Bridge to Chapter 2

Single-leader replication is simple and gives us strong consistency for writes. But it has a critical flaw: **the leader is a single point of failure.** When Mumbai goes down:

- No one can write.
- We need someone to detect the failure and promote a follower — that's **leader election** (which we'll cover in Ch05).
- But what if we don't want *any* downtime? What if we let *every* node accept writes?

That's **eventual consistency** — available, fast, but full of conflict. What happens when two customers modify the same order from different data centers at the same time?

→ [Chapter 02: Eventual Consistency](../ch02_eventual_consistency/)
