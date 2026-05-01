"""Simulation: Unreliable network between three FoodDash data centers.

Messages get delayed, lost, and reordered. Watch what happens when
Mumbai tries to replicate an order to Singapore and Frankfurt.

Run:
    uv run python -m chapters.ch00_foundations.sim_unreliable_network
"""

from __future__ import annotations

import asyncio

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network, NetworkConfig
from consistency.node import Node
from consistency.runner import run_simulation
from consistency.viz import export_trace, print_trace_summary


class SimpleReplicaNode(Node):
    """A node that stores orders and forwards writes to peers."""

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "write_order":
            order_id = msg.payload["order_id"]
            self.set_state(f"order_{order_id}", msg.payload)
            print(f"  [{self.node_id}] Received order #{order_id} from {msg.src}")

            # forward to peers (if this is the origin)
            if msg.payload.get("origin") == msg.src:
                for peer in self.peers:
                    await self.send(
                        peer, "write_order",
                        order_id=order_id,
                        customer=msg.payload["customer"],
                        item=msg.payload["item"],
                        origin=msg.src,
                    )

        elif msg.msg_type == "read_order":
            order_id = msg.payload["order_id"]
            order = self.state.get(f"order_{order_id}")
            await self.reply(msg, "read_response", order_id=order_id, found=order is not None, data=order)

        elif msg.msg_type == "read_response":
            found = msg.payload["found"]
            order_id = msg.payload["order_id"]
            status = "FOUND" if found else "NOT FOUND"
            print(f"  [{self.node_id}] Read order #{order_id} from {msg.src}: {status}")


async def scenario(nodes: dict[str, Node], network: Network, event_log: EventLog) -> None:
    """Mumbai accepts an order; we observe replication behavior."""
    mumbai = nodes["mumbai"]
    singapore = nodes["singapore"]
    frankfurt = nodes["frankfurt"]

    await asyncio.sleep(0.1)

    # Mumbai accepts order #42
    print("\n--- Mumbai accepts order #42 ---")
    mumbai.set_state("order_42", {
        "order_id": 42,
        "customer": "Raj",
        "item": "Butter Chicken",
        "origin": "mumbai",
    })

    # Mumbai replicates to peers
    for peer in mumbai.peers:
        await mumbai.send(
            peer, "write_order",
            order_id=42,
            customer="Raj",
            item="Butter Chicken",
            origin="mumbai",
        )

    await asyncio.sleep(0.2)

    # Immediately try to read from all nodes
    print("\n--- Reading order #42 from all nodes ---")
    for node in [mumbai, singapore, frankfurt]:
        order = node.state.get("order_42")
        status = "FOUND" if order else "NOT FOUND"
        print(f"  [{node.node_id}] order #42: {status}")

    await asyncio.sleep(0.3)

    # Second order — will some messages get lost?
    print("\n--- Mumbai accepts order #43 ---")
    mumbai.set_state("order_43", {
        "order_id": 43,
        "customer": "Mei",
        "item": "Laksa",
        "origin": "mumbai",
    })

    for peer in mumbai.peers:
        await mumbai.send(
            peer, "write_order",
            order_id=43,
            customer="Mei",
            item="Laksa",
            origin="mumbai",
        )

    await asyncio.sleep(0.5)

    # Final state check
    print("\n--- Final state of all nodes ---")
    for node in [mumbai, singapore, frankfurt]:
        orders = [k for k in node.state if k.startswith("order_")]
        print(f"  [{node.node_id}] has {len(orders)} orders: {orders}")


def node_factory(node_id: str, network: Network, peers: list[str], event_log: EventLog) -> Node:
    return SimpleReplicaNode(node_id, network, peers, event_log)


async def main() -> None:
    print("=" * 60)
    print("Ch00: Unreliable Network Simulation")
    print("=" * 60)
    print("\nThree FoodDash data centers with a lossy, laggy network.")
    print("Watch messages get delayed and dropped.\n")

    # 20% drop rate, high delay variance to make the problem visible
    config = NetworkConfig(
        delay_min=0.02,
        delay_max=0.15,
        drop_rate=0.2,
        seed=42,
    )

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
        "chapters/ch00_foundations/trace_unreliable_network.json",
        chapter="ch00", title="Unreliable Network",
    )
    print("Trace written to chapters/ch00_foundations/trace_unreliable_network.json")


if __name__ == "__main__":
    asyncio.run(main())
