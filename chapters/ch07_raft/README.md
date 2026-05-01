# Chapter 07: Raft — Understandable Consensus

## The Scene

After wrestling with Paxos, Priya's team is frustrated. *"I've read the paper three times,"* says one engineer. *"I think I understand Phase 1, but then Phase 2 makes my head spin. And that's just single-decree — Multi-Paxos is worse."*

Arjun pulls up a paper from 2014: "In Search of an Understandable Consensus Algorithm" by Ongaro and Ousterhout. *"Same guarantees as Paxos. Completely different structure. You'll get it in one reading."*

**Raft** was designed with one explicit goal: **understandability.** Where Paxos is symmetric (any node can propose), Raft is leader-based. Where Paxos roles are confusing (proposer/acceptor/learner), Raft has three clear states: **Follower, Candidate, Leader.**

## The Protocol

### States

Every node is in exactly one state:
- **Follower**: Passive. Responds to leader and candidate RPCs.
- **Candidate**: Trying to become leader. Started an election.
- **Leader**: Handles all client requests. Replicates log to followers.

### Terms

Time is divided into **terms** (monotonically increasing integers). Each term has at most one leader. Terms act as a logical clock — if a node sees a higher term, it steps down.

### Leader Election

1. Follower doesn't hear from leader for `election_timeout` (randomized: 150-300ms)
2. Follower becomes **Candidate**, increments term, votes for itself
3. Candidate sends **RequestVote** to all peers
4. Peers vote if: candidate's term ≥ their term AND candidate's log is at least as up-to-date
5. If Candidate gets **majority** votes → becomes **Leader**
6. Leader sends periodic **heartbeats** (empty AppendEntries) to prevent new elections

**Randomized timeouts** prevent split votes: different nodes time out at different times, so typically only one starts an election per term.

### Log Replication

1. Client sends command to Leader
2. Leader appends to its log
3. Leader sends **AppendEntries** RPC to all followers with new entries
4. Followers append and respond
5. Once **majority** has replicated → entry is **committed**
6. Leader applies committed entry to state machine
7. Leader notifies followers of new commit index
8. Followers apply committed entries to their state machines

### Safety Properties

1. **Election Safety**: At most one leader per term
2. **Leader Append-Only**: Leader never overwrites or deletes its log entries
3. **Log Matching**: If two logs contain an entry with the same index and term, the logs are identical up to that point
4. **Leader Completeness**: If an entry is committed, it will be present in the logs of all future leaders
5. **State Machine Safety**: If a node applies a log entry at a given index, no other node will apply a different entry at that index

## Simulations

### `sim_raft.py`
Five nodes elect a leader, then process three FoodDash commands. Watch all nodes replicate and apply the same commands in the same order.

## Production Depth

- **etcd**: The poster child of Raft in production. Used by Kubernetes for cluster state. Implements full Raft with snapshots and log compaction.
- **CockroachDB**: Uses Raft for replication within each range (data shard). Each range is a Raft group with its own leader.
- **HashiCorp Consul/Nomad**: Raft for consensus among server nodes.
- **TiKV**: Raft-based distributed key-value store (storage layer of TiDB).

## Trade-offs

| Aspect | Raft | Paxos |
|--------|------|-------|
| Understandability | High (designed for it) | Low (notoriously confusing) |
| Leader requirement | Yes (single leader) | Optional (but Multi-Paxos uses one) |
| Failure tolerance | Same (f failures with 2f+1 nodes) | Same |
| Message complexity | Similar in practice | Similar |
| Log replication | Built-in | Separate concern (Multi-Paxos) |
| Real-world adoption | etcd, CockroachDB, Consul | Chubby, Spanner, ZooKeeper (Zab) |

## Bridge to Chapter 8

Raft gives us strong consensus — every committed entry is guaranteed to be replicated to a majority and applied in the same order everywhere. But consensus is expensive: every write requires a round-trip to a majority of nodes.

What if we don't always need full consensus? What if, for some operations, we just need to read from "enough" nodes to guarantee we see the latest write? What if we could **tune** the consistency level per operation?

That's **quorum reads and writes** — a lighter-weight consistency mechanism where W + R > N guarantees you always see the latest write.

→ [Chapter 08: Quorum Reads & Writes](../ch08_quorums/)
