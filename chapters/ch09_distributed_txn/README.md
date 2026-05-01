# Chapter 09: Distributed Transactions

## The Scene

After Chapter 08 (Quorum reads and writes), Priya's team can replicate data across nodes and read it consistently. But a new problem looms. FoodDash isn't a single database — it's a constellation of microservices: **Order Service**, **Payment Service**, **Driver Service**, each with its own data store.

*"When a customer places an order,"* Arjun explains, *"we need to create the order, charge the payment, AND assign a driver. If charging succeeds but driver assignment fails... we've taken the customer's money for nothing."*

This is the **distributed transaction** problem. A single logical operation spans multiple independent services, and we need all-or-nothing semantics — either every service commits, or none of them do.

Two fundamental approaches have emerged over decades of distributed systems engineering:

1. **Two-Phase Commit (2PC)**: A coordinator asks everyone "can you commit?" then tells everyone the decision. Strong guarantees, but blocking if the coordinator dies.
2. **Saga**: Break the transaction into local steps, each with a compensating action. If step N fails, undo steps N-1, N-2, ..., 1. No global lock, but weaker isolation.

## Two-Phase Commit (2PC)

### The Protocol

2PC uses a **coordinator** that drives the transaction across **participants**:

```
        Coordinator                  Participants
            |                        |     |     |
            |-------- PREPARE ------>|     |     |
            |-------- PREPARE ------------>|     |
            |-------- PREPARE ---------------->  |
            |                        |     |     |
            |<------- VOTE YES ------|     |     |
            |<------- VOTE YES ------------|     |
            |<------- VOTE YES ----------------  |
            |                        |     |     |
            |  (all YES -> COMMIT)   |     |     |
            |                        |     |     |
            |-------- COMMIT ------->|     |     |
            |-------- COMMIT ------------>|      |
            |-------- COMMIT ---------------->   |
```

**Phase 1 — Prepare:**
1. Coordinator sends `PREPARE` to every participant
2. Each participant decides if it *can* commit (acquires locks, validates constraints)
3. Participant responds `YES` (prepared) or `NO` (cannot commit)

**Phase 2 — Decide:**
- If **all** participants voted `YES` -> Coordinator sends `COMMIT`
- If **any** participant voted `NO` -> Coordinator sends `ABORT`

### The Blocking Problem

The critical weakness of 2PC: **if the coordinator crashes after sending PREPARE but before sending COMMIT/ABORT, participants that voted YES are stuck.** They hold locks, cannot commit (no decision received), and cannot abort (they already voted YES — the coordinator might have decided COMMIT).

```
        Coordinator                  Participant
            |                            |
            |-------- PREPARE ---------> |
            |                            |
            |   ** COORDINATOR CRASH **  |
            X                            |
                                         | voted YES...
                                         | waiting for COMMIT or ABORT...
                                         | BLOCKED (holding locks)
                                         | ...indefinitely
```

This is why 2PC is called a **blocking protocol**. Three-Phase Commit (3PC) adds a pre-commit phase to avoid this, but 3PC is rarely used in practice because it's complex and still has edge cases with network partitions.

## Saga Pattern

### The Idea

Instead of a global atomic commit, a Saga breaks the transaction into a sequence of **local transactions**, each with a **compensating action** (semantic undo):

| Step | Forward Action | Compensating Action |
|------|---------------|-------------------|
| 1 | `place_order` | `cancel_order` |
| 2 | `charge_payment` | `refund_payment` |
| 3 | `assign_driver` | `unassign_driver` |

If all steps succeed -> done. If step N fails -> execute compensations for steps N-1, N-2, ..., 1 in reverse order.

```
    Orchestrator     Order Svc     Payment Svc    Driver Svc
        |                |              |              |
        |--place_order-->|              |              |
        |<----  OK  -----|              |              |
        |                |              |              |
        |--------charge_payment-------->|              |
        |<----------  OK  -------------|              |
        |                |              |              |
        |--------------assign_driver----------------->|
        |<--------------FAIL  ----------------------- |
        |                |              |              |
        |  (step 3 failed — compensate steps 2, 1)    |
        |                |              |              |
        |--------refund_payment-------->|              |
        |<----------  OK  -------------|              |
        |                |              |              |
        |--cancel_order->|              |              |
        |<----  OK  -----|              |              |
        |                |              |              |
        |  SAGA COMPENSATED             |              |
```

### Orchestration vs Choreography

Two styles of saga coordination:

- **Orchestrator** (what we implement): A central coordinator drives the saga, sending commands to services and handling responses. Simple to reason about, but the orchestrator is a single point of control.
- **Choreography**: Each service publishes events, and the next service reacts. No central coordinator, but the flow is harder to follow and debug.

## Simulations

### `sim_2pc.py`
Three scenarios demonstrating 2PC:
1. **Happy path**: All participants vote YES, transaction commits
2. **Coordinator crash**: Coordinator dies after PREPARE, participants become BLOCKED
3. **Vote NO**: One participant votes NO, transaction aborts for all

### `sim_saga.py`
Two scenarios demonstrating sagas:
1. **Happy path**: place_order -> charge_payment -> assign_driver all succeed
2. **Partial failure**: assign_driver fails, compensations roll back (refund_payment, cancel_order)

Run them:
```bash
uv run python -m chapters.ch09_distributed_txn.sim_2pc
uv run python -m chapters.ch09_distributed_txn.sim_saga
```

## Production Depth

### Google Spanner
Uses a variant of 2PC for cross-shard transactions, but avoids the blocking problem with **Paxos groups** as participants. Each shard is a Paxos group, so even if one replica dies, the group survives. The coordinator itself is also a Paxos group. TrueTime (synchronized clocks) enables globally consistent reads without 2PC.

### CockroachDB
Implements a parallel commit protocol inspired by Spanner. Transactions across ranges use 2PC, but the coordinator role is distributed — transaction records serve as the durable coordinator state, preventing the blocking problem.

### Microservices Sagas
In practice, most microservice architectures use sagas rather than 2PC:
- **Temporal.io** / **Cadence**: Workflow engines that manage saga orchestration with durable execution. If the orchestrator crashes, the workflow resumes from the last checkpoint.
- **AWS Step Functions**: Serverless saga orchestration with built-in retry and compensation.
- **Eventuate Tram**: Saga framework for Java/Spring microservices using choreography-based sagas with an outbox pattern.
- **MassTransit** (.NET): Provides a state machine-based saga implementation.

### The Outbox Pattern
A common companion to sagas: instead of directly sending messages, a service writes to a local "outbox" table in the same database transaction as its local state change. A separate process polls the outbox and publishes messages. This guarantees at-least-once delivery without distributed transactions.

## Trade-offs

| Aspect | Two-Phase Commit | Saga |
|--------|-----------------|------|
| Atomicity | Full (all-or-nothing) | Semantic (compensating actions) |
| Isolation | Strong (locks held until commit) | Weak (intermediate states visible) |
| Blocking | Yes (coordinator crash) | No (each step commits independently) |
| Latency | High (2 round-trip phases) | Variable (sequential steps) |
| Complexity | Protocol is simple, failure handling is hard | Forward logic is simple, compensation logic is hard |
| Suitable for | Databases, tightly coupled systems | Microservices, long-running workflows |
| Lock duration | Entire transaction | Per-step only |
| Recovery | Need coordinator log replay | Need saga log + idempotent compensations |

## Bridge to Chapter 10

We've now seen two approaches to distributed transactions — one that gives us strong atomicity (2PC) and one that trades isolation for availability (Saga). This trade-off is not an accident. It's a fundamental consequence of a theorem that governs all distributed systems.

In **Chapter 10**, we'll confront the **CAP theorem** and its refinement, **PACELC**. You cannot have Consistency, Availability, and Partition tolerance all at once. Every system we've built — from single-leader replication to Raft to 2PC — has made a choice. Now we'll understand *why* those choices were forced.
