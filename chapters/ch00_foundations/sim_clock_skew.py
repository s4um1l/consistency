"""Simulation: Clock skew between FoodDash data centers.

Each DC has a slightly different clock. When they record the same event,
their timestamps disagree — making "last write wins" dangerous.

Run:
    uv run python -m chapters.ch00_foundations.sim_clock_skew
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary


class SkewedClock:
    """A wall clock with configurable drift from the 'true' time."""

    def __init__(self, offset_ms: float, drift_rate: float = 0.0) -> None:
        self.offset_ms = offset_ms  # initial offset in ms
        self.drift_rate = drift_rate  # ms drift per second

    def now(self, true_time: float) -> float:
        """Return this clock's view of the current time (in ms)."""
        drift = self.drift_rate * true_time
        return (true_time * 1000) + self.offset_ms + drift


class TimestampedNode(Node):
    """A node that uses its skewed local clock to timestamp writes."""

    def __init__(
        self, node_id: str, network: Network, peers: list[str],
        event_log: EventLog, clock: SkewedClock,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.clock = clock
        self.writes: list[dict] = []

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "write":
            # record with our LOCAL timestamp
            local_ts = self.clock.now(self.network.time)
            record = {
                "key": msg.payload["key"],
                "value": msg.payload["value"],
                "timestamp": local_ts,
                "source_dc": msg.src,
                "recorded_by": self.node_id,
            }
            self.writes.append(record)
            self.set_state(msg.payload["key"], {
                "value": msg.payload["value"],
                "timestamp": local_ts,
            })
            print(
                f"  [{self.node_id}] Recorded write: "
                f"{msg.payload['key']}={msg.payload['value']} "
                f"at local_time={local_ts:.1f}ms"
            )


async def scenario(nodes: dict[str, Node], network: Network, event_log: EventLog) -> None:
    """Two DCs write the same key 'simultaneously' — their timestamps disagree."""
    mumbai = nodes["mumbai"]
    singapore = nodes["singapore"]
    frankfurt = nodes["frankfurt"]

    await asyncio.sleep(0.2)

    # Scenario: customer updates their address from two devices,
    # hitting different data centers at nearly the same time
    print("\n--- Concurrent writes to 'customer_address' ---")
    print("    (Each DC timestamps with its own skewed clock)\n")

    true_time = network.time
    for node in [mumbai, singapore, frankfurt]:
        ts = node.clock.now(true_time)
        print(f"  [{node.node_id}] Local clock reads: {ts:.1f}ms (true time: {true_time*1000:.1f}ms)")

    await asyncio.sleep(0.1)

    # Mumbai gets a write
    print("\n  Mumbai receives: address = '123 Marine Drive'")
    await mumbai.send(
        mumbai.node_id, "write",
        key="customer_address", value="123 Marine Drive",
    )

    # Singapore gets a conflicting write ~same time
    await asyncio.sleep(0.01)  # tiny gap — effectively simultaneous
    print("  Singapore receives: address = '456 Orchard Road'")
    await singapore.send(
        singapore.node_id, "write",
        key="customer_address", value="456 Orchard Road",
    )

    await asyncio.sleep(0.3)

    # Compare timestamps
    print("\n--- Comparing timestamps across DCs ---")
    for node in [mumbai, singapore]:
        for w in node.writes:
            if w["key"] == "customer_address":
                print(f"  [{node.node_id}] timestamp={w['timestamp']:.1f}ms value='{w['value']}'")

    print("\n  If we use Last-Writer-Wins based on timestamps,")
    print("  the 'winner' depends on clock skew — NOT on true causal order!")

    # Show the danger
    mumbai_ts = next(
        (w["timestamp"] for w in mumbai.writes if w["key"] == "customer_address"), 0,
    )
    singapore_ts = next(
        (w["timestamp"] for w in singapore.writes if w["key"] == "customer_address"), 0,
    )
    winner = "mumbai" if mumbai_ts > singapore_ts else "singapore"
    loser = "singapore" if winner == "mumbai" else "mumbai"
    print(f"\n  LWW winner: {winner} (timestamp was higher due to clock offset)")
    print(f"  LWW loser:  {loser} (its write is silently dropped!)")


def node_factory(node_id: str, network: Network, peers: list[str], event_log: EventLog) -> Node:
    # each DC has a different clock offset — this is realistic
    clocks = {
        "mumbai": SkewedClock(offset_ms=12.0, drift_rate=0.5),     # 12ms ahead, drifting
        "singapore": SkewedClock(offset_ms=-8.0, drift_rate=-0.2),  # 8ms behind
        "frankfurt": SkewedClock(offset_ms=3.0, drift_rate=0.1),    # 3ms ahead
    }
    return TimestampedNode(node_id, network, peers, event_log, clocks[node_id])


async def main() -> None:
    print("=" * 60)
    print("Ch00: Clock Skew Simulation")
    print("=" * 60)
    print("\nEach DC has a different clock offset and drift rate.")
    print("Watch how 'Last Writer Wins' breaks with skewed clocks.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["mumbai", "singapore", "frankfurt"],
        scenario=scenario,
        network_config=config,
        duration=1.5,
    )

    print_trace_summary(events)
    export_trace(
        events, ["mumbai", "singapore", "frankfurt"],
        "chapters/ch00_foundations/trace_clock_skew.json",
        chapter="ch00", title="Clock Skew",
    )
    print("Trace written to chapters/ch00_foundations/trace_clock_skew.json")


if __name__ == "__main__":
    asyncio.run(main())
