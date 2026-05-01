# Chapter 08: Quorum Reads & Writes

## The Scene

After deploying Raft for FoodDash's order-processing pipeline, Priya's team has strong consistency on critical writes. Every order mutation goes through the leader, gets replicated to a majority, and is committed in strict order. But not everything needs that level of rigor.

*"Our driver location updates are hammering the Raft leader,"* reports Arjun. *"Each driver pings every 2 seconds. With 5,000 active drivers, that's 2,500 writes/second through a single leader bottleneck."*

Priya nods. *"Driver locations don't need total ordering. If a customer sees a location that's 4 seconds stale instead of 2, nobody cares. But if they never see an update because the leader is overloaded, the whole app feels broken."*

The team needs a system where writes can go to **any** node, reads can come from **any** node, and they can **tune** the consistency guarantee per use case. Some data (order state) needs strong reads. Other data (driver locations, menu item popularity counts) can tolerate staleness for much higher throughput.

This is what **quorum reads and writes** give you.

## How Quorum R/W Works

### The Core Idea

You have **N** replicas of each piece of data. For every write, you wait for acknowledgment from **W** replicas. For every read, you query **R** replicas and take the value with the highest timestamp.

The magic number: **W + R > N**.

When this holds, the set of nodes you wrote to and the set of nodes you read from **must overlap by at least one node**. That overlapping node has the latest write, so your read is guaranteed to find it.

```
N = 3 replicas: [A] [B] [C]

Write W=2:  A gets it, B gets it
Read  R=2:              B gets queried, C gets queried
                        ^
                        B is in both sets — overlap!
                        B returns the latest value.
```

### Tuning the Knobs

The beauty of quorums is that W and R are independently configurable:

| Configuration | W | R | Property | Use Case |
|---|---|---|---|---|
| Balanced | 2 | 2 | Strong reads & writes | Default for most data |
| Fast writes | 1 | N | Writes return immediately | High-write workloads (driver locations) |
| Fast reads | N | 1 | Reads hit one node | Read-heavy, lookup-style data |
| Weak | 1 | 1 | **Stale reads possible** | Analytics, best-effort |

### Why W + R <= N Breaks

When W + R <= N, there exist sets of nodes where the writer and reader don't overlap:

```
N = 3, W = 1, R = 1

Write W=1:  A gets it
Read  R=1:              C gets queried
            ^                ^
            No overlap — C returns stale (or no) data!
```

This isn't a bug — it's a deliberate trade-off. Sometimes you want W=1, R=1 for maximum throughput and accept that reads might be stale.

### Timestamps and Last-Write-Wins

When a read quorum returns multiple values (from different replicas), the coordinator picks the one with the **highest timestamp**. This is a **Last-Write-Wins (LWW)** conflict resolution strategy.

LWW is simple but has a known risk: if two clients write concurrently to the same key, one write silently disappears. For FoodDash, this is fine for driver locations (latest position is all that matters) but dangerous for order state (you could lose a status update). That's why order state stays on Raft.

## Sloppy Quorums and Hinted Handoff

### The Availability Problem

Strict quorums have a hidden assumption: the **specific N preferred replicas** for a key must be reachable. If one of your 3 preferred replicas is down, a W=2 write can still succeed (2 of 3 are up). But if 2 are down, you're stuck — you can't reach your write quorum.

In a system like FoodDash, being unable to write driver locations because one data center is flaky is unacceptable. Enter **sloppy quorums**.

### How Sloppy Quorums Work

Instead of requiring W acks from the **preferred** N replicas, a sloppy quorum accepts acks from **any** N nodes in the cluster. If a preferred replica is unreachable, a non-preferred node temporarily accepts the write.

```
Preferred replicas for key "driver:42": [A, B, C]
Node C is partitioned.

Strict quorum W=2:   Write to A, B     -> succeeds (2/3 preferred)
                     Write to A only    -> FAILS if B also down

Sloppy quorum W=2:   Write to A, D     -> succeeds (D is stand-in for C)
                     D holds a "hint" that this data belongs to C
```

### Hinted Handoff

The stand-in node (D) doesn't keep the data forever. It stores a **hint**: "This value for key `driver:42` should really be on node C." Once C is reachable again, D forwards the data and deletes its local copy.

This is **hinted handoff** — the data finds its way home once the partition heals.

**Important caveat**: Sloppy quorums provide **durability** (the write is not lost) but NOT **consistency** in the strict quorum sense. The W nodes that acked are not all preferred replicas, so a strict R-quorum read might miss the value until handoff completes.

## Simulations

### `sim_quorum.py`

Four scenarios demonstrating different quorum configurations:

1. **Strict quorum (W=2, R=2, N=3)**: Write and read with guaranteed overlap. Every read sees the latest write.

2. **Fast writes (W=1, R=3, N=3)**: Write returns after a single replica ack. Read queries all three replicas to compensate.

3. **Weak quorum / stale reads (W=1, R=1, N=3)**: Demonstrates how W+R<=N can lead to stale reads. A write to node-0 hasn't propagated to node-2 when node-2 serves a read.

4. **Sloppy quorum + hinted handoff**: Partition a preferred replica, write via a hint node, then heal the partition and watch hinted handoff deliver the data.

Run:
```bash
uv run python -m chapters.ch08_quorums.sim_quorum
```

## Production Depth

### Apache Cassandra

Cassandra is the canonical quorum system in production. Every query specifies a **consistency level**:

- `ONE`: R=1 or W=1. Fastest, least consistent.
- `QUORUM`: R or W = floor(N/2) + 1. The default for most workloads.
- `ALL`: R=N or W=N. Strongest, least available.
- `LOCAL_QUORUM`: Quorum within a single data center. Cross-DC replication is async.
- `EACH_QUORUM`: Quorum in every data center. Strongest multi-DC consistency.

Cassandra uses **sloppy quorums by default** and runs **anti-entropy repair** (Merkle tree comparison) as a background process to catch any data that hinted handoff missed.

### Amazon DynamoDB

DynamoDB offers two read modes:
- **Eventually consistent reads**: Reads from any replica (R=1 effectively). Cheaper, faster, may be stale.
- **Strongly consistent reads**: Reads from the leader/primary replica. Costs 2x the RCUs.

Under the hood, DynamoDB uses quorum-like replication across three Availability Zones with a leader per partition for strongly consistent reads.

### Riak

Riak exposes N, R, W as per-bucket (and even per-request) parameters. Default is N=3, R=2, W=2. Riak pioneered sloppy quorums and hinted handoff in production, directly implementing the Dynamo paper.

Riak also supports **read repair**: when a read quorum detects that one replica has stale data, the coordinator sends the latest value back to that replica, healing the inconsistency on the read path.

### ScyllaDB

ScyllaDB is a C++ rewrite of Cassandra with the same quorum model but dramatically lower tail latencies. It adds **speculative retry**: if a replica is slow to respond, the coordinator sends the request to another replica, using whichever response arrives first.

## Trade-offs

| Aspect | Strict Quorum (W+R>N) | Sloppy Quorum | Full Consensus (Raft/Paxos) |
|---|---|---|---|
| Consistency | Linearizable reads | Eventual (until handoff) | Linearizable |
| Availability | Tolerates N-W write failures | Higher (any node accepts) | Requires majority |
| Write latency | Wait for W acks | Wait for W acks (from anyone) | Wait for majority + commit |
| Read latency | Wait for R responses | Same as strict | Leader read or read-index |
| Conflict resolution | LWW (timestamp) | LWW + handoff | Total ordering (no conflicts) |
| Throughput | High (no single leader) | Highest | Limited by leader |
| Complexity | Moderate | Moderate + repair | High |

### When to Use What

- **Quorum R/W**: Multi-master writes, tunable consistency, high throughput. Best for data that tolerates LWW conflicts (locations, counters, session data).
- **Sloppy quorum**: When availability matters more than immediate consistency. Best for write-heavy workloads in partition-prone environments.
- **Raft/Paxos**: When you need total ordering and cannot tolerate conflicting writes. Best for metadata, configuration, financial transactions.

## Bridge to Chapter 9

Quorums give us tunable consistency for individual keys. But what happens when a single operation needs to touch **multiple** keys atomically? A food order involves updating inventory, charging a payment, and creating the order record — if any one fails, they all must roll back.

Single-key quorums can't help here. We need **distributed transactions** — protocols that coordinate multi-key, multi-node operations with all-or-nothing semantics.

-> [Chapter 09: Distributed Transactions](../ch09_distributed_txn/)
