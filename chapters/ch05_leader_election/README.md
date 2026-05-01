# Chapter 05: Leader Election

## The Scene

FoodDash has been running with single-leader replication (Ch01), and it works great — until 3am on a Tuesday when the Mumbai leader crashes. For 20 minutes, no writes are accepted. Customers see "Order Failed" errors. Revenue is lost.

Priya fires up the incident response: *"We need automatic failover. When the leader dies, the followers should detect it and elect a new leader — within seconds, not minutes."*

But leader election is harder than it sounds:

- **False positives**: A slow network looks like a dead leader. If you promote a follower prematurely, you get two leaders (split brain).
- **Split brain**: Two nodes both think they're the leader. Both accept writes. Data diverges. This is worse than downtime.
- **Zombie leaders**: The old leader wakes up from a partition, doesn't know it's been replaced, and keeps writing stale data.

## Bully Algorithm

The simplest election: the node with the **highest ID** always wins.

1. Node detects leader is unresponsive (heartbeat timeout)
2. Node sends ELECTION to all nodes with higher IDs
3. If a higher node responds (OK), back off — that node will handle it
4. If no higher node responds within timeout, declare victory
5. Send COORDINATOR message to all nodes

**Pros**: Simple, deterministic.
**Cons**: The highest-ID node always wins (even if it's the worst candidate). O(n²) messages in the worst case.

## Ring Election

Nodes are arranged in a logical ring. Election message travels around the ring collecting candidates. When it returns to the initiator, the highest candidate wins.

**Pros**: O(n) messages — more efficient than bully.
**Cons**: Slow (must traverse the full ring). Breaks if multiple nodes fail.

## The Split Brain Problem

Both algorithms assume the network is connected. During a partition, each side might elect its own leader:

```
[node-0] [node-1] [node-2]  |  PARTITION  |  [node-3] [node-4]
       leader: node-2        |             |       leader: node-4
```

Now there are two leaders. Both accept writes. When the partition heals, you have conflicting data with no way to reconcile.

## Fencing Tokens

The defense against stale leaders: each new leader gets a **fencing token** — a monotonically increasing number. All shared resources check the token:

```python
resource.write(key, value, fencing_token=7)  # OK
resource.write(key, value, fencing_token=5)  # REJECTED — stale token!
```

When the partition heals and the old leader (token=5) tries to write, the resource rejects it because it's already seen token=7 from the new leader.

## Simulations

### `sim_election.py`
Five nodes with bully election. The leader crashes. Watch the remaining nodes detect the failure and elect a new leader.

### `sim_split_brain.py`
A partition splits the cluster. Both sides elect a leader. Fencing tokens prevent the stale leader from corrupting the database when the partition heals.

## Production Depth

- **ZooKeeper**: Uses Zab (ZooKeeper Atomic Broadcast) for leader election. Ephemeral nodes + watches enable leader election as a primitive.
- **etcd**: Uses Raft (Ch07) for leader election. Lease-based leadership with automatic expiry.
- **Redis Sentinel**: Monitors Redis masters. Uses a quorum-based voting system. Sentinel is itself a distributed system that needs its own consensus.
- **Consul**: Uses Raft for leader election among Consul servers. Session-based locks for application-level leader election.

## Trade-offs

| Approach | Benefit | Cost |
|----------|---------|------|
| Bully algorithm | Simple, deterministic | O(n²) messages, fixed priority |
| Ring election | O(n) messages | Slow, fragile to multi-failure |
| Fencing tokens | Prevents stale leader damage | Resources must check tokens |
| Quorum-based | Prevents split brain | Needs majority (can't operate with minority) |
| Lease-based | Time-bounded leadership | Requires bounded clock skew |

## Bridge to Chapter 6

Leader election answers "who's in charge?" But it doesn't answer "what do we agree on?" Electing a leader is one thing. Getting the whole cluster to agree on a VALUE — a specific decision that everyone accepts — is **consensus**.

What if we could get 3 out of 5 nodes to agree on a value, even if 2 nodes are down? What if this agreement is provably correct — safe under any failure pattern?

That's **Paxos** — the first (and most famous) consensus protocol.

→ [Chapter 06: Paxos](../ch06_paxos/)
