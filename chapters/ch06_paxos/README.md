# Chapter 06: Paxos — The First Consensus Protocol

## The Scene

After the split-brain incident in Chapter 5, Priya realizes that leader election alone isn't enough. Even with fencing tokens, the fundamental problem remains: **how do you get a group of unreliable nodes to agree on a single value?**

Not "eventually agree" (that's Ch02). Not "agree if everyone is healthy" (that's trivial). But: **agree on exactly one value, even if some nodes crash, even if messages are delayed, even if multiple nodes try to propose different values simultaneously.**

This is the **consensus problem**, and it's one of the hardest problems in distributed computing. Leslie Lamport solved it in 1989 with a protocol he called **Paxos** (named after a fictional Greek island where legislators had to agree on laws despite coming and going from the parliament).

## The Protocol

### Roles
- **Proposer**: Wants to get a value decided. Drives the protocol.
- **Acceptor**: Votes on proposals. The "memory" of the system.
- **Learner**: Learns what value was decided. (Often all nodes are all three.)

### Phase 1: Prepare / Promise

```
Proposer → all Acceptors: PREPARE(n)
    "I want to make proposal #n. Will you listen?"

Acceptor → Proposer: PROMISE(n, accepted_proposal, accepted_value)
    "I promise not to accept any proposal < n.
     Here's what I've already accepted (if anything)."
```

The proposer needs promises from a **majority** of acceptors.

### Phase 2: Accept / Accepted

```
Proposer → all Acceptors: ACCEPT(n, value)
    "Please accept value V with proposal #n."

Acceptor: if n >= highest_promised:
    Accept it. Reply ACCEPTED(n, value).

Proposer: if ACCEPTED from majority:
    VALUE IS DECIDED.
```

### The Key Insight

If the proposer learns that an acceptor already accepted a value in Phase 1, the proposer **must** use that value (the one with the highest accepted proposal number). This ensures that once a value is decided, no other value can be decided — even if a new proposer doesn't know a decision was made.

## Safety Properties

1. **Agreement**: No two nodes can decide on different values.
2. **Validity**: The decided value must have been proposed by some proposer.
3. **Termination**: If a majority of nodes are alive and can communicate, a value will eventually be decided. *(With the caveat below.)*

## The Dueling Proposers Problem (Livelock)

Two proposers can preempt each other indefinitely:

```
Proposer A: PREPARE(1) → gets promises
Proposer B: PREPARE(2) → gets promises (overriding A's)
Proposer A: ACCEPT(1, v) → REJECTED (acceptors promised #2)
Proposer A: PREPARE(3) → gets promises (overriding B's)
Proposer B: ACCEPT(2, v) → REJECTED
... (repeat forever)
```

Safety is never violated — no wrong value is ever decided. But **liveness** fails — no value is decided at all. This is why Multi-Paxos designates a single "distinguished proposer" (a leader) to avoid contention.

## Simulations

### `sim_paxos.py`
A single proposer drives consensus across five nodes. Watch both phases play out. Even with network delays, the majority agrees on a value.

### `sim_paxos_dueling.py`
Two proposers compete simultaneously. Sometimes one wins quickly. Sometimes they preempt each other. This shows why Paxos needs a leader (Multi-Paxos) for practical use.

## Production Depth

- **Google Chubby**: Built on Paxos. Provides distributed locking and leader election as a service. Internally uses Multi-Paxos for repeated consensus.
- **Apache ZooKeeper**: Uses Zab (ZooKeeper Atomic Broadcast), which is similar to Multi-Paxos but optimized for primary-backup replication.
- **Google Spanner**: Uses Paxos groups for replication within each shard. Each Paxos group has a long-lived leader (Multi-Paxos).
- **Microsoft Azure Storage**: Uses a variant of Paxos for metadata consensus.

## Trade-offs

| Aspect | Paxos |
|--------|-------|
| Safety | Always guaranteed (no two values decided) |
| Liveness | Not guaranteed (dueling proposers can livelock) |
| Message complexity | 2 rounds (4 message delays) in the best case |
| Fault tolerance | Tolerates f failures with 2f+1 nodes |
| Understandability | Notoriously difficult to understand and implement correctly |
| Practical use | Almost always Multi-Paxos with a stable leader |

## Bridge to Chapter 7

Paxos is correct. Provably so. But it's also famously difficult to understand and implement. Lamport's original paper used a Greek parliament metaphor that confused everyone. Dozens of papers have been written just to explain Paxos more clearly.

In 2014, Diego Ongaro and John Ousterhout designed **Raft** — a consensus protocol with the same guarantees as Multi-Paxos, but explicitly designed to be **understandable**. Instead of proposers/acceptors/learners, Raft uses a clear leader-based model with well-defined states: leader, follower, candidate.

→ [Chapter 07: Raft](../ch07_raft/)
