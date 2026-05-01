# Chapter 10: CAP Theorem and PACELC

## The Scene

After Chapter 09, Priya's team at FoodDash has built distributed transactions with 2PC and sagas. They've seen that 2PC gives strong atomicity but blocks when the coordinator crashes, while sagas trade isolation for availability. Arjun keeps asking: *"Why can't we just have both? Why can't we be consistent AND available?"*

The answer is a theorem that governs every distributed system ever built. Every choice the team has made — from single-leader replication to Raft to quorum reads — has been a choice forced by this theorem. Now it's time to understand *why*.

## CAP Theorem: What It Actually Says

### The Theorem (Brewer, 2000; Gilbert & Lynch, 2002)

In a distributed system, when a **network partition** occurs, you must choose between:

- **Consistency (C)**: Every read receives the most recent write or an error.
- **Availability (A)**: Every request receives a non-error response (though it may be stale).

That's it. CAP does **not** say "pick 2 of 3." The popular Venn diagram with three overlapping circles is misleading. Here's why:

### Why "Pick 2 of 3" Is Wrong

**Partition tolerance is not optional.** In any real distributed system, network partitions **will** happen — switches fail, cables get cut, cloud AZs lose connectivity. You can't choose to not have partitions. As Coda Hale put it: *"You cannot choose CA. 'I choose not to have network failures' is like choosing not to have gravity."*

So CAP is really:

> **During a partition, choose Consistency OR Availability.**

When there's no partition, you can have both! The interesting question is what happens when the network breaks.

### CP: Consistency During Partition

A **CP system** refuses to serve requests that might return stale data during a partition. It sacrifices availability for correctness.

```
     [dc-east]  ──── PARTITION ────  [dc-eu]
         |                               |
    ✓ Can write                    ✗ Rejects writes
    (has quorum)                   (no quorum — would
                                    be inconsistent)
```

Examples from this course:
- **Raft** (Ch07): Only the leader can accept writes, and only if it can reach a majority. Minority nodes are unavailable.
- **Quorum writes** (Ch08): Writes require W > N/2 acknowledgments. If you can't reach a quorum, you can't write.
- **2PC** (Ch09): If the coordinator can't reach a participant, the transaction blocks.

### AP: Availability During Partition

An **AP system** always responds to requests, even during a partition, but different nodes may return different values.

```
     [dc-east]  ──── PARTITION ────  [dc-eu]
         |                               |
    ✓ Accepts write:              ✓ Accepts write:
    menu = "v2-east"              menu = "v2-eu"
         |                               |
      DIVERGED — both nodes have different values
```

Examples from this course:
- **Eventual consistency** (Ch02): Writes are accepted locally and propagated asynchronously. Nodes may diverge.
- **CRDTs** (Ch04): Always accept operations locally. Convergence is guaranteed mathematically, but reads may be stale.
- **Sagas** (Ch09): Always available — each step commits locally. But intermediate states are visible (weaker isolation).

## PACELC: The Full Picture

CAP only tells you about the partition case. But partitions are rare — most of the time, your system is running normally. **PACELC** (Abadi, 2012) extends CAP:

> **If Partition:** choose **A**vailability or **C**onsistency.
> **Else (normal operation):** choose **L**atency or **C**onsistency.

This captures a truth CAP misses: **even without partitions, there's a fundamental trade-off between latency and consistency.**

### Why Latency vs Consistency?

To guarantee a read returns the latest write, you need coordination:
- Quorum reads contact multiple nodes and wait for responses.
- Linearizable reads may need to contact the leader.
- Synchronized clocks (like Spanner's TrueTime) add commit-wait delays.

All of this adds latency. If you skip the coordination and just read locally, you're fast but may be stale.

### The Four PACELC Categories

| Category | During Partition | Normal Operation | Example Systems |
|----------|-----------------|------------------|-----------------|
| **PA/EL** | Available | Low Latency | Cassandra, DynamoDB (default), Riak |
| **PC/EC** | Consistent | Consistent (higher latency) | Spanner, CockroachDB, VoltDB |
| **PA/EC** | Available | Consistent | MongoDB (default), Cosmos DB (strong) |
| **PC/EL** | Consistent | Low Latency | (rare, theoretical) |

## Real System Mappings

### Cassandra: PA/EL

Cassandra is the canonical PA/EL system:
- **During partition (PA)**: Writes are accepted by any available replica. Uses hinted handoff and read repair for eventual convergence.
- **Normal operation (EL)**: Reads/writes go to the closest replica. Consistency level ONE gives lowest latency.
- **Tunable**: Set `consistency_level = QUORUM` to shift toward EC behavior. Cassandra lets you choose per-query.

### Google Spanner: PC/EC

Spanner is the canonical PC/EC system:
- **During partition (PC)**: Refuses to serve if it can't guarantee consistency. TrueTime requires commit-wait (typically 7-10ms).
- **Normal operation (EC)**: Uses synchronized clocks (GPS + atomic clocks) to provide externally-consistent reads. Still pays the commit-wait tax.
- **Remarkable**: Spanner proves that global consistency is achievable, but at the cost of custom hardware (TrueTime) and higher latency.

### DynamoDB: PA/EL (with Optional PC Reads)

DynamoDB defaults to PA/EL but offers per-request consistency choices:
- **Eventually consistent reads** (default): 50% cheaper, lower latency, may be stale.
- **Strongly consistent reads**: Reads from the leader, pays latency cost, but guaranteed fresh.
- This is a **per-request PACELC dial** — not a system-wide setting.

### MongoDB: PA/EC (Default Config)

- **During partition (PA)**: With default write concern `w:1`, writes to the primary are acknowledged immediately. If the primary is in a minority partition, writes may be rolled back when a new primary is elected.
- **Normal operation (EC)**: Default `readConcern: local` gives you the latest data from the primary. With `readConcern: majority`, you get durable-majority consistency.

## Simulations

### `sim_cap_demo.py`

Runs the **same partition scenario** with two different node types:

1. **CP System**: 3 nodes, quorum = 2. When dc-eu is partitioned:
   - Majority side (dc-east + dc-west) can still write (quorum = 2).
   - Minority side (dc-eu alone) **rejects writes** (can't reach quorum).
   - After heal: all nodes sync to the same consistent state.

2. **AP System**: 3 nodes, no quorum requirement. When dc-eu is partitioned:
   - Both sides **accept writes** independently.
   - Reads on different sides may return different values.
   - After heal: nodes converge via gossip using last-writer-wins.

Run it:
```bash
uv run python -m chapters.ch10_cap_pacelc.sim_cap_demo
```

### `sim_pacelc.py`

Shows the latency vs consistency trade-off when there is **NO partition**:

1. **PC/EC (Spanner-like)**: Quorum writes + quorum reads. Every operation is consistent, but waits for peer acknowledgments.
2. **PA/EL (Cassandra-like)**: Local writes + local reads. Fast, but reading from a non-writer node may return stale data.

Run it:
```bash
uv run python -m chapters.ch10_cap_pacelc.sim_pacelc
```

## Production Depth

### Google Spanner's TrueTime

Spanner's "trick" for global consistency is TrueTime — a clock API that returns an interval `[earliest, latest]` instead of a single timestamp. When committing a transaction, Spanner waits until `TrueTime.now().latest` has passed the commit timestamp. This **commit-wait** (typically 7-10ms) guarantees that any subsequent transaction will see the commit. The cost: custom hardware (GPS receivers + atomic clocks in every datacenter) and unavoidable latency.

### CockroachDB's Hybrid Logical Clocks

CockroachDB takes a different approach to PC/EC: hybrid logical clocks (HLCs) combine a physical timestamp with a logical counter. No custom hardware needed, but clock skew creates an "uncertainty window" where reads may need to wait or restart. Default max clock offset is 500ms — any transaction that falls in the uncertainty window must retry.

### Cassandra's Tunable Consistency

Cassandra doesn't force a single PACELC position — it lets you choose per query:

| Consistency Level | PACELC Position | Behavior |
|-------------------|----------------|----------|
| ONE | EL | Read from nearest replica. Fastest, may be stale. |
| QUORUM | EC | Read from majority. Consistent, higher latency. |
| ALL | EC (extreme) | Read from all replicas. Highest latency, strictest. |
| LOCAL_QUORUM | EC (within DC) | Quorum within the local datacenter only. |

### DynamoDB's Per-Request Dial

DynamoDB exposes the PACELC trade-off as a per-request parameter:
```
# Eventually consistent (PA/EL) — default, half the cost
response = table.get_item(Key={'id': '42'})

# Strongly consistent (shifted toward PC/EC)
response = table.get_item(Key={'id': '42'}, ConsistentRead=True)
```

This is arguably the most pragmatic approach: let the application developer decide per-read whether they need consistency or speed.

## Trade-offs

| Aspect | CP / PC/EC (Spanner-like) | AP / PA/EL (Cassandra-like) |
|--------|--------------------------|---------------------------|
| Partition behavior | Reject requests (unavailable) | Accept all requests (may diverge) |
| Normal read latency | Higher (quorum/leader contact) | Minimal (local read) |
| Normal write latency | Higher (quorum ack required) | Minimal (local write) |
| Consistency guarantee | Linearizable / strong | Eventual / causal |
| Conflict resolution | Prevented (no conflicting writes) | Required (LWW, vector clocks, CRDTs) |
| Suitable for | Banking, inventory, coordination | Social feeds, analytics, caching |
| Failure mode | Partial unavailability | Stale/conflicting reads |
| Recovery after partition | Immediate (state never diverged) | Convergence delay (reconciliation) |

## The CAP Confusion Hall of Fame

Common misconceptions and corrections:

| Misconception | Reality |
|--------------|---------|
| "Pick any 2 of C, A, P" | P is not optional. Pick C or A during partitions. |
| "My system is CA" | If it's distributed, it's not CA. Single-node systems are CA but not distributed. |
| "CP means always unavailable" | CP means unavailable only DURING partitions. Normally it's fully available. |
| "AP means always inconsistent" | AP means inconsistent only DURING partitions. Gossip/CRDTs converge afterward. |
| "CAP covers all trade-offs" | CAP says nothing about latency vs consistency during normal operation. That's PACELC. |

## Bridge to Chapter 11

We've now mapped the entire landscape. From single-leader replication (Ch01) through eventual consistency (Ch02), logical clocks (Ch03), CRDTs (Ch04), leader election (Ch05), Paxos (Ch06), Raft (Ch07), quorums (Ch08), distributed transactions (Ch09), and now CAP/PACELC (Ch10) — every chapter has been a different answer to the same fundamental tension.

In **Chapter 11: Synthesis**, we'll step back and see the complete picture. We'll map every system and protocol from Chapters 1-10 onto the PACELC framework, trace the consistency-availability spectrum end to end, and build a decision framework for choosing the right trade-off for your specific problem.
