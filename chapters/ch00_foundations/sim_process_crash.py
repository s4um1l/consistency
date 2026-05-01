"""Simulation: Process crash during replication.

Mumbai accepts an order and starts replicating. Mid-replication, Mumbai
crashes. Some replicas have the data, others don't. Now what?

Run:
    uv run python -m chapters.ch00_foundations.sim_process_crash
"""

from __future__ import annotations

import asyncio

from consistency.failures import FailureInjector
from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary


class OrderNode(Node):
    """A node that stores orders and replicates writes."""

    def __init__(
        self, node_id: str, network: Network, peers: list[str],
        event_log: EventLog,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.orders: dict[int, dict] = {}
        self.acks_received: dict[int, set[str]] = {}

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "replicate_order":
            order_id = msg.payload["order_id"]
            self.orders[order_id] = msg.payload
            self.set_state(f"order_{order_id}", "received")
            print(f"  [{self.node_id}] Replicated order #{order_id} from {msg.src}")
            await self.reply(msg, "ack_order", order_id=order_id)

        elif msg.msg_type == "ack_order":
            order_id = msg.payload["order_id"]
            if order_id not in self.acks_received:
                self.acks_received[order_id] = set()
            self.acks_received[order_id].add(msg.src)
            print(
                f"  [{self.node_id}] Got ack for order #{order_id} from {msg.src} "
                f"({len(self.acks_received[order_id])}/{len(self.peers)} acks)"
            )

    async def accept_order(self, order_id: int, customer: str, item: str) -> None:
        """Accept and start replicating an order."""
        self.orders[order_id] = {
            "order_id": order_id,
            "customer": customer,
            "item": item,
        }
        self.set_state(f"order_{order_id}", "accepted")
        print(f"  [{self.node_id}] Accepted order #{order_id}: {item} for {customer}")

        # replicate to each peer one at a time (to show partial replication)
        for peer in self.peers:
            if not self.running:
                print(f"  [{self.node_id}] CRASHED mid-replication! "
                      f"Haven't sent to remaining peers.")
                return
            await self.send(
                peer, "replicate_order",
                order_id=order_id, customer=customer, item=item,
            )
            # small delay between replications to make crash timing visible
            await asyncio.sleep(0.05)


async def scenario(nodes: dict[str, Node], network: Network, event_log: EventLog) -> None:
    """Mumbai accepts two orders, crashes mid-replication of the second."""
    mumbai: OrderNode = nodes["mumbai"]  # type: ignore
    singapore: OrderNode = nodes["singapore"]  # type: ignore
    frankfurt: OrderNode = nodes["frankfurt"]  # type: ignore

    await asyncio.sleep(0.1)

    # Order #1 replicates successfully
    print("\n--- Order #100: Normal replication ---")
    await mumbai.accept_order(100, "Raj", "Butter Chicken")
    await asyncio.sleep(0.3)

    print("\n  Status after order #100:")
    for node in [mumbai, singapore, frankfurt]:
        has_it = 100 in node.orders
        print(f"    [{node.node_id}] order #100: {'YES' if has_it else 'NO'}")

    await asyncio.sleep(0.2)

    # Order #2 — Mumbai will crash mid-replication
    # (The FailureInjector crashes mumbai at t=0.9, which is during replication)
    print("\n--- Order #101: Mumbai crashes mid-replication! ---")
    await mumbai.accept_order(101, "Mei", "Laksa")

    await asyncio.sleep(0.5)

    # Check state after crash
    print("\n  Status after Mumbai crash:")
    for node in [mumbai, singapore, frankfurt]:
        has_100 = 100 in node.orders
        has_101 = 101 in node.orders
        running = node.running
        print(
            f"    [{node.node_id}] running={running} "
            f"order #100: {'YES' if has_100 else 'NO'} "
            f"order #101: {'YES' if has_101 else 'NO'}"
        )

    print("\n  The problem:")
    print("    - Mumbai has order #101 but is crashed")
    print("    - Some replicas may have it, others don't")
    print("    - No one knows the 'true' state of the system")
    print("    - Is the order confirmed? Should the customer be charged?")


def node_factory(node_id: str, network: Network, peers: list[str], event_log: EventLog) -> Node:
    return OrderNode(node_id, network, peers, event_log)


def setup_failures(injector: FailureInjector) -> None:
    """Crash Mumbai at t=0.9 — mid-replication of the second order."""
    injector.schedule_crash("mumbai", at_time=0.9)


async def main() -> None:
    print("=" * 60)
    print("Ch00: Process Crash Simulation")
    print("=" * 60)
    print("\nMumbai accepts orders and replicates to peers.")
    print("It crashes mid-replication of the second order.\n")

    config = NetworkConfig(delay_min=0.02, delay_max=0.05, seed=42)

    events, nodes = await run_simulation(
        node_factory=node_factory,
        node_ids=["mumbai", "singapore", "frankfurt"],
        scenario=scenario,
        network_config=config,
        failure_injector_setup=setup_failures,
        duration=2.5,
    )

    print_trace_summary(events)
    export_trace(
        events, ["mumbai", "singapore", "frankfurt"],
        "chapters/ch00_foundations/trace_process_crash.json",
        chapter="ch00", title="Process Crash During Replication",
    )
    print("Trace written to chapters/ch00_foundations/trace_process_crash.json")


if __name__ == "__main__":
    asyncio.run(main())
