# Chapter 03: Logical Clocks — Causality Without Synchronized Time

## The Scene

After the conflict disaster from Chapter 2, Priya calls an engineering all-hands: *"We had a customer charged for an order they cancelled 30 seconds earlier. LWW threw away the cancellation because Singapore's clock was 8ms ahead of Mumbai's. We need a better way to track what happened when."*

The senior distributed systems engineer, Arjun, stands up: *"Physical clocks will never agree. Even with NTP, we'll always have milliseconds of uncertainty. But we don't need clocks that agree — we need clocks that track CAUSALITY."*

*"Did the cancellation happen before the driver acceptance, or were they truly concurrent? If they're concurrent — flag it as a conflict instead of silently dropping one."*

This is Lamport's fundamental insight: **you don't need to know the actual time — you need to know the order of events.** And you can track that with **logical clocks**.

## Lamport Clocks

Leslie Lamport (1978) defined a simple scalar counter:

**Rules:**
1. Before each local event or send: `clock += 1`
2. On receive: `clock = max(local_clock, remote_clock) + 1`

```
Node A:  [1] ----send(1)---→  
Node B:           [2] ←--------  [max(0,1)+1 = 2]
Node B:  [3] ----send(3)---→
Node A:           [4] ←--------  [max(1,3)+1 = 4]
```

**What Lamport clocks give you:** If event A causally precedes event B, then `LC(A) < LC(B)`.

**What they DON'T give you:** The converse isn't true! `LC(A) < LC(B)` does NOT mean A happened before B. They could be concurrent events that happen to have different counter values.

Lamport clocks give you a **total order** that's consistent with causality, but they can't detect concurrency. That's the gap.

## Vector Clocks

To detect concurrency, we need more information. A **vector clock** maintains one counter per node in the system:

```
Node A's clock: {A: 3, B: 0, C: 1}
Node B's clock: {A: 2, B: 5, C: 1}
```

**Rules:**
1. Before each local event: increment your own counter
2. On send: attach your current vector
3. On receive: merge (element-wise max), then increment your own counter

**Comparison:**
- `VC(A) ≤ VC(B)` if all entries in A are ≤ corresponding entries in B → **A happened-before B**
- `VC(A) > VC(B)` if all entries in A are ≥ and at least one is > → **B happened-before A**
- Otherwise → **A and B are CONCURRENT** (neither causally precedes the other)

```
Mumbai writes "cancelled":   VC = {M:2, S:1, F:1}
Singapore writes "accepted": VC = {M:1, S:3, F:1}

Compare: M:2>1 but S:1<3 → CONCURRENT!
Neither dominates → this is a genuine conflict.
```

Now we can **detect** conflicts instead of silently dropping writes.

## Simulations

### `sim_ordering.py`
Demonstrates Lamport clocks establishing a total order of events, then shows their limitation: two independent events get ordered by the clock even though they're actually concurrent. Then shows how vector clocks correctly identify them as concurrent.

## Production Depth

- **Amazon DynamoDB** (original Dynamo paper): used vector clocks to detect concurrent writes. Returns all conflicting versions to the application as "siblings." The application must resolve the conflict.
- **Riak**: uses dotted version vectors (an optimization of vector clocks that handles node re-joins better). Applications choose a resolution strategy (LWW, custom merge function, or manual).
- **Git**: uses a DAG (Directed Acyclic Graph) of commits — structurally similar to vector clocks. When two branches diverge, Git detects a conflict (concurrent edits) and asks you to merge.
- **CockroachDB**: uses a hybrid logical clock (HLC) — combines physical time with a logical counter. Gets the benefits of logical ordering while staying close to real wall-clock time.

## Systems Constraints

| Clock Type | Space per Event | Can Detect Causality | Can Detect Concurrency | Needs Synchronized Time |
|-----------|----------------|---------------------|----------------------|----------------------|
| Wall clock | O(1) | No | No | Yes (unreliable) |
| Lamport clock | O(1) | Partial (one direction) | No | No |
| Vector clock | O(N) — N = node count | Yes | Yes | No |
| Hybrid logical clock | O(1) | Yes (within bound) | Yes (within bound) | Partial (bounded skew) |

## Trade-offs

| Approach | Benefit | Cost |
|----------|---------|------|
| Lamport clocks | Simple, O(1) space, total order | Can't detect concurrency |
| Vector clocks | Detect causal order AND concurrency | O(N) space per event, grows with nodes |
| Hybrid logical clocks | Best of both — real time + causality | More complex, needs bounded clock skew |
| Version vectors | Compact for key-value stores | Still O(N) for N replicas |

## Bridge to Chapter 4

Vector clocks tell us WHEN writes conflict — they detect concurrent modifications. But they don't tell us HOW to resolve those conflicts. The application still has to decide: keep both? merge somehow? ask the user?

What if the data structures themselves could resolve conflicts automatically? What if, by mathematical construction, concurrent modifications always converge to the same result regardless of merge order?

That's exactly what **CRDTs** (Conflict-free Replicated Data Types) provide.

→ [Chapter 04: CRDTs](../ch04_crdts/)
