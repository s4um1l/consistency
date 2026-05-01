# Consistency & Consensus in Distributed Systems

An educational project that builds from basics to deep mastery. Learn what happens when you have more than one copy of the truth.

## Start Here

**[The FoodDash Story](docs/fooddash_scenario.md)** — Read this first. It's the continuous narrative that ties every chapter together: why each solution was chosen, what tradeoff it made, and what failure forced the next evolution. Each chapter teaches a concept; the story teaches the *thinking*.

## The Approach

A single evolving case study — **FoodDash Orders Across Data Centers** — where each chapter introduces a new consistency model or consensus protocol *because* the previous approach breaks under a new failure scenario. Feel the pain before learning the cure.

## Chapters

| # | Topic | Key Idea |
|---|-------|----------|
| 00 | [Foundations](chapters/ch00_foundations/) | Networks lie, clocks drift, processes die |
| 01 | [Single Leader Replication](chapters/ch01_single_leader/) | One writer, many readers — simple but fragile |
| 02 | [Eventual Consistency](chapters/ch02_eventual_consistency/) | Any replica can write — available but conflicted |
| 03 | [Logical Clocks](chapters/ch03_logical_clocks/) | Lamport & vector clocks — causality without synchronized time |
| 04 | [CRDTs](chapters/ch04_crdts/) | Data structures that merge themselves |
| 05 | [Leader Election](chapters/ch05_leader_election/) | Picking a leader, avoiding split-brain |
| 06 | [Paxos](chapters/ch06_paxos/) | Lamport's consensus protocol — correct but gnarly |
| 07 | [Raft](chapters/ch07_raft/) | Understandable consensus |
| 08 | [Quorum Reads & Writes](chapters/ch08_quorums/) | Tunable consistency with W + R > N |
| 09 | [Distributed Transactions](chapters/ch09_distributed_txn/) | 2PC, 3PC, and Sagas |
| 10 | [CAP & PACELC](chapters/ch10_cap_pacelc/) | The real trade-offs, not the bumper sticker |
| 11 | [Synthesis](chapters/ch11_synthesis/) | Decision framework — when to use what |

## Each Chapter Includes

- **"The Scene"** — narrative that makes you feel the problem
- **Systems constraints analysis** — latency, availability, storage trade-offs
- **Working Python simulations** — asyncio-based distributed nodes with simulated network failures
- **Interactive visualization** — open `visual.html` in a browser to see algorithms animate
- **Production depth** — how Cassandra, Spanner, etcd, ZooKeeper implement these concepts
- **Trade-offs table** and bridge to the next chapter

## Running Simulations

```bash
# Install (one time)
uv sync

# Run a chapter simulation
uv run python -m chapters.ch00_foundations.sim_unreliable_network

# Run tests
uv run pytest chapters/ch00_foundations/tests/
uv run pytest  # all tests
```

## Tech

- Python 3.12+, managed with [uv](https://docs.astral.sh/uv/)
- **Zero runtime dependencies** — everything is simulated with asyncio
- Each "node" is a coroutine, the "network" is a message queue with configurable delay/loss/partitions
- Simulations emit `trace.json` files that the HTML visuals replay
