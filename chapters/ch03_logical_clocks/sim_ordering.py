"""Simulation: Lamport clocks vs vector clocks for causal ordering.

Shows how Lamport clocks establish total order but can't detect concurrency,
while vector clocks correctly identify concurrent events.

Run:
    uv run python -m chapters.ch03_logical_clocks.sim_ordering
"""

from __future__ import annotations

import asyncio
from typing import Any

from consistency.clock import LamportClock, Ordering, VectorClock
from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary


class ClockNode(Node):
    """A node that tracks events with both Lamport and vector clocks."""

    def __init__(
        self, node_id: str, network: Network, peers: list[str],
        event_log: EventLog, all_node_ids: list[str],
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.lamport = LamportClock()
        self.vector = VectorClock(node_id, all_node_ids)
        self.event_history: list[dict] = []

    def record_event(self, name: str, lc: int, vc: dict) -> None:
        entry = {
            "name": name,
            "node": self.node_id,
            "lamport": lc,
            "vector": dict(vc),
        }
        self.event_history.append(entry)
        self.set_state("lamport", lc)
        self.set_state("vector", vc)

    async def local_event(self, name: str) -> None:
        """Record a local event with both clocks."""
        lc = self.lamport.tick()
        vc = self.vector.tick()
        self.record_event(name, lc, vc)
        print(f"  [{self.node_id}] {name}: LC={lc}, VC={vc}")

    async def send_event(self, dst: str, event_name: str) -> None:
        """Send a message with clock info."""
        lc = self.lamport.tick()
        vc = self.vector.send()
        self.record_event(f"send:{event_name}", lc, vc)
        await self.send(
            dst, "clock_msg",
            event_name=event_name,
            lamport_ts=lc,
            vector_ts=vc,
        )
        print(f"  [{self.node_id}] send({event_name}→{dst}): LC={lc}, VC={vc}")

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "clock_msg":
            remote_lc = msg.payload["lamport_ts"]
            remote_vc = msg.payload["vector_ts"]
            event_name = msg.payload["event_name"]

            lc = self.lamport.receive(remote_lc)
            vc = self.vector.receive(remote_vc)
            self.record_event(f"recv:{event_name}", lc, vc)
            print(f"  [{self.node_id}] recv({event_name}←{msg.src}): LC={lc}, VC={vc}")


async def scenario(nodes: dict[str, Node], network: Network, event_log: EventLog) -> None:
    mumbai: ClockNode = nodes["mumbai"]  # type: ignore
    singapore: ClockNode = nodes["singapore"]  # type: ignore
    frankfurt: ClockNode = nodes["frankfurt"]  # type: ignore

    await asyncio.sleep(0.05)

    # Part 1: Causally related events
    print("\n" + "=" * 60)
    print("  Part 1: Causally Related Events")
    print("=" * 60)
    print("  Mumbai places order → sends to Singapore → Singapore confirms\n")

    await mumbai.local_event("place_order")
    await asyncio.sleep(0.05)
    await mumbai.send_event("singapore", "replicate_order")
    await asyncio.sleep(0.15)
    await singapore.local_event("confirm_order")

    await asyncio.sleep(0.1)

    # Part 2: Concurrent events
    print("\n" + "=" * 60)
    print("  Part 2: Concurrent Events")
    print("=" * 60)
    print("  Mumbai cancels, Singapore accepts — independently!\n")

    await mumbai.local_event("cancel_order")
    await singapore.local_event("accept_order")

    await asyncio.sleep(0.1)

    # Part 3: Compare with both clocks
    print("\n" + "=" * 60)
    print("  Part 3: Analysis")
    print("=" * 60)

    # find the cancel and accept events
    cancel = next(e for e in mumbai.event_history if e["name"] == "cancel_order")
    accept = next(e for e in singapore.event_history if e["name"] == "accept_order")

    print(f"\n  cancel_order:  LC={cancel['lamport']}, VC={cancel['vector']}")
    print(f"  accept_order:  LC={accept['lamport']}, VC={accept['vector']}")

    # Lamport comparison
    if cancel["lamport"] < accept["lamport"]:
        lc_verdict = "cancel < accept (but this is MISLEADING)"
    elif cancel["lamport"] > accept["lamport"]:
        lc_verdict = "cancel > accept (but this is MISLEADING)"
    else:
        lc_verdict = "cancel == accept"
    print(f"\n  Lamport clock says: {lc_verdict}")
    print("  Lamport gives a total order, but can't tell us these are CONCURRENT.")

    # Vector clock comparison
    vc_order = VectorClock.compare(cancel["vector"], accept["vector"])
    print(f"\n  Vector clock says: {vc_order.name}")
    if vc_order == Ordering.CONCURRENT:
        print("  Correct! These events are genuinely concurrent.")
        print("  Neither causally precedes the other.")
        print("  This IS a real conflict that needs resolution.")
    elif vc_order == Ordering.BEFORE:
        print("  cancel happened-before accept (causal relationship)")
    elif vc_order == Ordering.AFTER:
        print("  accept happened-before cancel (causal relationship)")

    # Part 4: Causal chain verification
    print("\n" + "=" * 60)
    print("  Part 4: Verifying Causal Chains")
    print("=" * 60)

    place = next(e for e in mumbai.event_history if e["name"] == "place_order")
    confirm = next(e for e in singapore.event_history if e["name"] == "confirm_order")

    order_vc = VectorClock.compare(place["vector"], confirm["vector"])
    print(f"\n  place_order  VC={place['vector']}")
    print(f"  confirm_order VC={confirm['vector']}")
    print(f"  Relationship: {order_vc.name}")
    if order_vc == Ordering.BEFORE:
        print("  Correct! place_order causally precedes confirm_order.")
        print("  (The confirmation only happened because Singapore received the order.)")


def node_factory(node_id, network, peers, event_log):
    all_ids = ["mumbai", "singapore", "frankfurt"]
    return ClockNode(node_id, network, peers, event_log, all_ids)


async def main():
    print("=" * 60)
    print("Ch03: Logical Clocks — Lamport vs Vector Clocks")
    print("=" * 60)
    print("\nCompare how Lamport clocks and vector clocks handle")
    print("causal ordering and concurrency detection.\n")

    config = NetworkConfig(delay_min=0.01, delay_max=0.03, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["mumbai", "singapore", "frankfurt"],
        scenario=scenario,
        network_config=config,
        duration=2.0,
    )

    print_trace_summary(events)
    export_trace(
        events, ["mumbai", "singapore", "frankfurt"],
        "chapters/ch03_logical_clocks/trace_ordering.json",
        chapter="ch03", title="Logical Clocks — Causality Detection",
    )
    print("Trace written to chapters/ch03_logical_clocks/trace_ordering.json")


if __name__ == "__main__":
    asyncio.run(main())
