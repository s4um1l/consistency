"""Declarative failure injection for simulations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from consistency.network import Network
    from consistency.node import Node


@dataclass
class ScheduledEvent:
    at_time: float
    action: str  # crash, recover, partition, heal, isolate, reconnect, slow_link
    params: dict


class FailureInjector:
    """Schedule crashes, partitions, and recoveries against a simulation.

    Usage:
        injector = FailureInjector(network, nodes)
        injector.schedule_crash("dc-west", at_time=2.0)
        injector.schedule_partition("dc-east", "dc-eu", at_time=3.0, duration=2.0)
        await injector.run()  # call concurrently with the simulation
    """

    def __init__(
        self,
        network: Network,
        nodes: dict[str, Node],
    ) -> None:
        self.network = network
        self.nodes = nodes
        self._schedule: list[ScheduledEvent] = []

    def schedule_crash(self, node_id: str, at_time: float) -> None:
        self._schedule.append(ScheduledEvent(
            at_time=at_time, action="crash", params={"node_id": node_id},
        ))

    def schedule_recover(
        self, node_id: str, at_time: float,
        durable_state: dict | None = None,
    ) -> None:
        self._schedule.append(ScheduledEvent(
            at_time=at_time, action="recover",
            params={"node_id": node_id, "durable_state": durable_state},
        ))

    def schedule_partition(
        self, a: str, b: str, at_time: float, duration: float | None = None,
    ) -> None:
        self._schedule.append(ScheduledEvent(
            at_time=at_time, action="partition", params={"a": a, "b": b},
        ))
        if duration is not None:
            self._schedule.append(ScheduledEvent(
                at_time=at_time + duration, action="heal",
                params={"a": a, "b": b},
            ))

    def schedule_isolate(
        self, node_id: str, at_time: float, duration: float | None = None,
    ) -> None:
        self._schedule.append(ScheduledEvent(
            at_time=at_time, action="isolate", params={"node_id": node_id},
        ))
        if duration is not None:
            self._schedule.append(ScheduledEvent(
                at_time=at_time + duration, action="reconnect",
                params={"node_id": node_id},
            ))

    async def run(self, start_time: float = 0.0) -> None:
        """Execute all scheduled events in time order.

        Should be run concurrently with the simulation via asyncio.gather.
        """
        schedule = sorted(self._schedule, key=lambda e: e.at_time)
        current = start_time

        for event in schedule:
            wait = event.at_time - current
            if wait > 0:
                await asyncio.sleep(wait)
            current = event.at_time
            self.network.set_time(current)

            self._execute(event)

    def _execute(self, event: ScheduledEvent) -> None:
        action = event.action
        p = event.params

        if action == "crash":
            node = self.nodes.get(p["node_id"])
            if node:
                node.crash()

        elif action == "recover":
            node = self.nodes.get(p["node_id"])
            if node:
                node.recover(p.get("durable_state"))
                asyncio.ensure_future(node.start())

        elif action == "partition":
            self.network.partition(p["a"], p["b"])
            self.network.event_log.record(
                event.at_time, "partition", p["a"], peer=p["b"],
            )

        elif action == "heal":
            self.network.heal(p["a"], p["b"])
            self.network.event_log.record(
                event.at_time, "heal", p["a"], peer=p["b"],
            )

        elif action == "isolate":
            self.network.isolate(p["node_id"])
            self.network.event_log.record(
                event.at_time, "isolate", p["node_id"],
            )

        elif action == "reconnect":
            self.network.reconnect(p["node_id"])
            self.network.event_log.record(
                event.at_time, "reconnect", p["node_id"],
            )
