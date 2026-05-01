# Chapter 00: Foundations — Why Distributed Systems Are Hard

## The Scene

It's a Friday evening in Mumbai. FoodDash — a food delivery startup — is celebrating. They've hit 10,000 orders per day from a single server running in a rack at a local data center. The CTO, Priya, gets a Slack message from the CEO: *"We just closed our Series A. We're expanding to Singapore and Frankfurt next month. Can the system handle it?"*

Priya stares at the ceiling. One server. One database. One point of failure.

She knows the answer: they need to replicate. Multiple servers, multiple regions, serving customers wherever they are. But the moment you put data on more than one machine, connected by a network, everything changes.

The network **lies**. Messages get lost, delayed, duplicated, reordered. A packet from Mumbai to Singapore might take 5ms — or 5 seconds — or never arrive at all.

The clock **drifts**. Each server's clock is slightly different. Server A thinks it's 14:00:00.000. Server B thinks it's 14:00:00.347. NTP corrections jump backwards. You can't trust `now()` to agree across machines.

Processes **die**. A server might crash mid-write. The OS might kill a process. A deployment might restart a service. And here's Lamport's devastating insight: **you can't tell the difference between a slow process and a dead one.** If Mumbai hasn't heard from Singapore in 200ms, is Singapore down? Or is the network just slow today?

These aren't edge cases. These are the **normal operating conditions** of a distributed system.

## The 8 Fallacies of Distributed Computing

Peter Deutsch (and others at Sun Microsystems) identified assumptions that engineers new to distributed systems always make — and that always turn out to be wrong:

1. **The network is reliable** — packets get dropped, cables get cut, switches fail
2. **Latency is zero** — a LAN roundtrip is ~0.5ms; cross-continent is ~100ms; that's a 200x difference
3. **Bandwidth is infinite** — you can saturate a link; backpressure is real
4. **The network is secure** — but that's a security chapter, not ours
5. **Topology doesn't change** — nodes join, leave, get rebalanced
6. **There is one administrator** — in practice, multiple teams, multiple clouds
7. **Transport cost is zero** — cross-region data transfer costs real money
8. **The network is homogeneous** — different hardware, different OS, different versions

## Systems Constraints

| Constraint | Reality |
|-----------|---------|
| Network RTT (same region) | 0.1 – 2 ms |
| Network RTT (cross-region) | 50 – 300 ms |
| Packet loss rate (typical) | 0.01% – 0.1% |
| Packet loss during congestion | 1% – 10% |
| Clock skew (NTP-synced) | 1 – 50 ms |
| Clock skew (GPS/atomic) | < 1 μs (Google Spanner) |
| Server crash frequency | ~1000 servers → ~1 crash/day |
| Mean time to detect failure | 1 – 30 seconds (depends on heartbeat interval) |

## Simulations

### `sim_unreliable_network.py`
Three FoodDash data centers (Mumbai, Singapore, Frankfurt) try to replicate an order. Watch messages get delayed, lost, and reordered. The simulation shows why "just send it again" isn't enough.

### `sim_clock_skew.py`
Each data center has a slightly different clock. When two DCs record the same event, their timestamps disagree. Which timestamp do you trust? (Spoiler: neither.)

### `sim_process_crash.py`
Mumbai accepts an order, starts replicating to Singapore, and crashes mid-way. Singapore has partial data. Frankfurt has nothing. Now what?

## Production Depth

- **TCP** handles retransmission and ordering within a connection, but connections themselves fail. TCP can't help if the remote process is dead.
- **NTP** synchronizes clocks to within ~10ms on the public internet, ~1ms on a LAN. Google's **TrueTime** (used in Spanner) uses GPS + atomic clocks to bound uncertainty to < 7ms.
- **Heartbeats** are the standard failure detection mechanism. ZooKeeper uses a session timeout (default: 6 seconds). etcd uses 1-second heartbeat intervals. But every heartbeat timeout is a trade-off: too short → false positives (network blip looks like a crash); too long → slow to detect real failures.
- **Phi Accrual Failure Detector** (used in Cassandra) adapts its suspicion threshold based on historical heartbeat arrival times, reducing false positives.

## Trade-offs

| Approach | Benefit | Cost |
|----------|---------|------|
| Retry on failure | Simple to implement | Duplicates, unbounded latency |
| Timeout + retry | Bounds waiting time | False positives (slow ≠ dead) |
| Heartbeats | Proactive failure detection | Network overhead, detection delay |
| Synchronized clocks (NTP) | Rough time agreement | Still 1-50ms uncertainty |
| GPS/atomic clocks | Tight time bounds | Expensive hardware, single vendor |

## Bridge to Chapter 1

We've established the enemy: networks lose messages, clocks disagree, processes crash, and you can't tell slow from dead.

FoodDash needs to serve customers from multiple data centers. The simplest approach: pick **one server** as the authority (the "leader"), and have all others copy from it. That's **single-leader replication** — simple, strong consistency, and our first real distributed architecture.

But what happens when the leader dies?

→ [Chapter 01: Single Leader Replication](../ch01_single_leader/)
