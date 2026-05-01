# Chapter 11: Synthesis — The Right Tool for the Right Job

## The Scene

It's been a year since Priya joined FoodDash. What started as a single-leader database in one Bangalore datacenter has grown into a global operation spanning Mumbai, Delhi, Bangalore, and Singapore. Millions of orders flow through the system daily.

Arjun pulls up the architecture diagram at the team all-hands. *"Look at this,"* he says. *"A year ago we had one PostgreSQL instance and a dream. Now we have Raft consensus for payments, CRDTs for analytics, quorum reads for order status, and sagas tying it all together."*

Priya smiles. *"The key insight was that there's no single 'best' consistency model. Each part of the system has different requirements — and deserves a different solution."*

This chapter is the synthesis of everything we've learned. We'll build a decision framework, see how real databases position themselves on the consistency spectrum, and tour the complete FoodDash architecture that uses multiple consistency models working together.

## The Decision Framework

The first question to ask isn't "which consistency model should I use?" — it's "what does this specific subsystem actually need?"

### Requirements Analysis

| Requirement | Key Question | Points Toward |
|---|---|---|
| **Can I lose this data?** | Would losing a write cost money or violate a contract? | Strong consistency (CP) |
| **How fresh must reads be?** | Is a 5-second-old value acceptable? | Eventual (AP) if yes |
| **What happens during partitions?** | Must the system keep accepting writes? | AP if yes, CP if no |
| **How are conflicts resolved?** | Can concurrent writes be merged automatically? | CRDTs if yes |
| **Does this span multiple services?** | Is this a cross-service workflow? | Saga or 2PC |
| **What's the latency budget?** | Sub-millisecond? Under 100ms? Doesn't matter? | AP for lowest, tunable for middle |

### Decision Tree

```
Start
 |
 +-- Is this a financial/critical operation?
 |    |
 |    +-- YES: Can you tolerate unavailability during partitions?
 |    |    |
 |    |    +-- YES --> Raft / Paxos consensus (CP)
 |    |    +-- NO  --> Reconsider: you can't have both (CAP theorem)
 |    |
 |    +-- Single datacenter? --> Two-Phase Commit (2PC)
 |
 +-- Is strong consistency needed?
 |    |
 |    +-- YES + latency-sensitive --> Quorum reads/writes (tunable)
 |    +-- YES + latency-flexible  --> Raft / Paxos consensus
 |
 +-- Is it latency-sensitive with eventual consistency OK?
 |    |
 |    +-- Can conflicts auto-merge? --> CRDTs
 |    +-- Last-writer-wins OK?      --> Eventual consistency
 |
 +-- Does it span multiple services?
 |    |
 |    +-- YES --> Saga pattern
 |
 +-- Default --> Quorum reads/writes (tunable W, R, N)
```

### Quick Reference Table

| Scenario | Approach | Category | Chapter |
|---|---|---|---|
| Payment processing | Raft consensus | CP | Ch07 |
| Configuration store | Raft / etcd | CP | Ch07 |
| Inventory count (exact) | Consensus or 2PC | CP | Ch06-07, Ch09 |
| Menu view counter | G-Counter CRDT | AP | Ch04 |
| User preferences | Eventual consistency | AP | Ch02 |
| Session cache | Eventual + TTL | AP | Ch02 |
| Order status | Quorum reads (W+R>N) | Tunable | Ch08 |
| Shopping cart | OR-Set CRDT or LWW | AP | Ch04 |
| Order workflow | Saga | AP (eventual atomicity) | Ch09 |
| Leader election | Raft / Paxos | CP | Ch05-07 |
| Cross-DC replication | Async + logical clocks | AP | Ch03 |

## Real Database Positioning

Every real database makes a choice on the consistency spectrum. Here's where the major players sit:

### CP Systems (Consistency + Partition Tolerance)

**etcd**
- Protocol: Raft consensus
- Consistency: Linearizable reads and writes
- Use case: Kubernetes coordination, service discovery, distributed locking
- Tradeoff: Unavailable during leader elections; limited write throughput (single leader)

**Google Spanner**
- Protocol: Paxos + TrueTime (synchronized atomic clocks)
- Consistency: External consistency (strongest possible — real-time ordering)
- Use case: Global financial systems, multi-region SQL
- Tradeoff: Requires specialized hardware (GPS/atomic clocks); higher write latency

**CockroachDB**
- Protocol: Raft + hybrid logical clocks
- Consistency: Serializable isolation
- Use case: Multi-region OLTP, distributed SQL without Spanner's hardware
- Tradeoff: Cross-region writes are slow; leaseholder reads trade some consistency for speed

### Tunable Systems

**Apache Cassandra**
- Protocol: Quorum replication with tunable consistency levels
- Default: AP (ONE consistency level — eventual)
- Tunable: QUORUM, ALL, LOCAL_QUORUM for stronger guarantees
- Use case: Time-series data, IoT, high-write workloads
- Key insight: Same cluster can serve both AP and CP workloads by varying consistency level per query

**Amazon DynamoDB**
- Protocol: Quorum replication + Paxos for transactions
- Default: AP (eventually consistent reads)
- Tunable: Strongly consistent reads, ACID transactions (added later)
- Use case: Serverless applications, gaming, ad-tech
- Key insight: Started as pure AP (Dynamo paper), evolved to offer CP options

### AP Systems (Availability + Partition Tolerance)

**Redis**
- Protocol: Asynchronous leader-follower replication
- Consistency: Eventual (acknowledged writes can be lost if leader fails before replication)
- Use case: Caching, sessions, pub/sub, rate limiting
- Tradeoff: Speed over durability; Redis Cluster adds some consistency but still async

### The Spectrum

```
Strong ←────────────────────────────────────────────→ Eventual

Spanner   CockroachDB   etcd   Cassandra(Q)   DynamoDB(E)   Redis
  |           |           |         |              |           |
  External    Serializable  Linear.   Tunable      Eventual    Async
  consistency                                                  repl.
```

## The FoodDash Architecture

Here's how FoodDash uses all the techniques we've learned, each where it fits best:

```
                        ┌─────────────────────┐
                        │   Customer App       │
                        └─────────┬───────────┘
                                  │
                    ┌─────────────┴──────────────┐
                    │      API Gateway           │
                    └─────┬──────┬──────┬────────┘
                          │      │      │
          ┌───────────────┘      │      └───────────────┐
          │                      │                      │
    ┌─────┴─────┐         ┌──────┴──────┐        ┌──────┴──────┐
    │  Payment  │         │   Order     │        │   Menu      │
    │  Service  │         │   Service   │        │   Service   │
    │           │         │             │        │             │
    │  Raft     │         │  Quorum R/W │        │  G-Counter  │
    │  (CP)     │         │  (Tunable)  │        │  CRDT (AP)  │
    └─────┬─────┘         └──────┬──────┘        └──────┬──────┘
          │                      │                      │
          │               ┌──────┴──────┐               │
          │               │    Saga     │               │
          └───────────────┤ Orchestrator├───────────────┘
                          │  (Ch09)     │
                          └─────────────┘
```

### Subsystem Details

**Payment Service — Raft Consensus (CP)**
```
Why: Payments are financial operations. A lost or duplicated charge
     is unacceptable. We need linearizability.
How: 3-node Raft cluster. Leader serialises all payment writes.
     Entry is committed only after majority (2/3) acknowledges.
Cost: Higher latency (~50ms), unavailable during leader elections
     (~seconds). Worth it for correctness.
From: Chapter 07 (Raft)
```

**Menu Service — G-Counter CRDT (AP)**
```
Why: View counts don't need to be exact in real-time. "This dish
     was viewed 1,203 times" vs "1,207 times" doesn't matter.
How: Each datacenter maintains its own counter. Counters merge
     via element-wise max during async gossip replication.
Cost: Temporarily inconsistent counts across DCs. Counters only
     grow (G-Counter limitation). Worth it for zero coordination.
From: Chapter 04 (CRDTs)
```

**Order Service — Quorum Reads/Writes (Tunable)**
```
Why: Customers want to see their order status accurately, but we
     can tune the consistency vs speed tradeoff.
How: N=3, W=2, R=2. Since W+R=4 > N=3, every read is guaranteed
     to hit at least one replica with the latest write.
Cost: Must wait for the slower of the 2 replicas. Can relax to
     R=1 for less-critical reads (estimated delivery time).
From: Chapter 08 (Quorums)
```

**Order Workflow — Saga Pattern**
```
Why: Placing an order spans three services (Order, Payment, Driver).
     We need all-or-nothing semantics without distributed locking.
How: Saga orchestrator executes: place_order -> charge_payment ->
     assign_driver. If any step fails, compensations run in reverse.
Cost: Intermediate states are visible (weak isolation). Compensations
     must be idempotent. More complex failure handling.
From: Chapter 09 (Distributed Transactions)
```

## Key Principles

After eleven chapters, here are the principles that matter most:

### 1. There Is No Silver Bullet
The CAP theorem isn't a limitation to overcome — it's a reality to design around. Every distributed system makes tradeoffs. The art is making them consciously.

### 2. Match the Model to the Data
Not all data in your system has the same consistency requirements. A payment and a view counter live in the same application but need fundamentally different guarantees.

### 3. Understand What You're Giving Up
Every consistency model has a cost:
- **Strong consistency** costs latency and availability
- **Eventual consistency** costs correctness guarantees
- **CRDTs** cost expressiveness (not all data structures are CRDTs)
- **Sagas** cost isolation (intermediate states are visible)

### 4. Start Stronger, Relax Later
It's safer to start with strong consistency and relax it when performance demands it, than to start weak and discover data corruption in production.

### 5. The Network Is Always the Bottleneck
Latency, partitions, and message loss are facts of distributed life. Design for them from day one, not as an afterthought.

### 6. Clocks Are Unreliable
Physical clocks drift. Use logical clocks (Lamport, vector clocks) for ordering events, or accept that some events are genuinely concurrent.

### 7. Test the Failure Modes
The happy path is easy. What happens when the leader crashes mid-election? When a network partition splits your quorum? When a saga step fails after the payment was charged? Test these scenarios explicitly.

## Running the Code

```bash
# Run the decision framework interactively
uv run python -m chapters.ch11_synthesis.decision_tree

# Run the combined FoodDash architecture simulation
uv run python -m chapters.ch11_synthesis.sim_combined

# Run tests
uv run pytest chapters/ch11_synthesis/tests/ -v
```

## Final Reflection

*Priya closes her laptop and looks out the window at the Bangalore skyline. A year of distributed systems — from a single leader to Raft consensus, from eventual consistency to CRDTs, from two-phase commit to sagas.*

*"The most important thing I learned,"* she tells Arjun, *"isn't any single algorithm. It's the ability to look at a problem and ask: what consistency does this actually need? And then pick the right tool."*

*Arjun nods. "And to know what you're giving up when you pick it."*

*Outside, a FoodDash driver picks up an order. The payment was committed via Raft, the order status updated via quorum write, the restaurant's view count incremented via CRDT, and the entire workflow orchestrated by a saga. Each piece using exactly the right consistency model for its job.*

*That's the synthesis.*

---

**Chapter map:**

| Chapter | Topic | Key Concept |
|---------|-------|-------------|
| Ch00 | Foundations | Network model, failure modes |
| Ch01 | Single Leader | Simplest replication, SPOF |
| Ch02 | Eventual Consistency | Async replication, convergence |
| Ch03 | Logical Clocks | Lamport clocks, vector clocks, causality |
| Ch04 | CRDTs | Conflict-free merge, G-Counter, OR-Set |
| Ch05 | Leader Election | Bully algorithm, distributed coordination |
| Ch06 | Paxos | Single-decree consensus |
| Ch07 | Raft | Multi-decree consensus, log replication |
| Ch08 | Quorums | Tunable W+R>N, sloppy quorums |
| Ch09 | Distributed Txn | Two-phase commit, saga pattern |
| Ch10 | CAP/PACELC | Theoretical foundations, impossibility |
| **Ch11** | **Synthesis** | **Decision framework, combined architecture** |
