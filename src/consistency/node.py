"""Base Node class — each distributed node is an async coroutine."""

from __future__ import annotations

import asyncio
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network


class Node:
    """Base class for a distributed node.

    Subclasses override ``on_message`` and optionally ``on_tick``.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str] | None = None,
        event_log: EventLog | None = None,
    ) -> None:
        self.node_id = node_id
        self.network = network
        self.peers = peers or []
        self.event_log = event_log or network.event_log
        self.state: dict[str, Any] = {}
        self.running = False
        self._tick_interval = 0.05  # seconds between on_tick calls

        network.register(node_id)

    # -- lifecycle --

    async def start(self) -> None:
        """Run the node's message loop until stopped."""
        self.running = True
        self.event_log.record(self.network.time, "start", self.node_id)
        while self.running:
            msg = await self.network.receive_timeout(self.node_id, self._tick_interval)
            if msg is not None:
                await self.on_message(msg)
            await self.on_tick()

    def crash(self) -> None:
        """Simulate an abrupt crash — stop processing."""
        self.running = False
        self.event_log.record(self.network.time, "crash", self.node_id)

    def recover(self, durable_state: dict[str, Any] | None = None) -> None:
        """Simulate recovery from durable storage."""
        if durable_state:
            self.state = dict(durable_state)
        self.event_log.record(
            self.network.time, "recover", self.node_id, state=self.state,
        )

    # -- messaging helpers --

    async def send(self, dst: str, msg_type: str, **payload: Any) -> None:
        msg = Message(src=self.node_id, dst=dst, msg_type=msg_type, payload=payload)
        await self.network.send(msg)

    async def broadcast(self, msg_type: str, **payload: Any) -> None:
        for peer in self.peers:
            await self.send(peer, msg_type, **payload)

    async def reply(self, original: Message, msg_type: str, **payload: Any) -> None:
        await self.send(original.src, msg_type, **payload)

    # -- state change logging --

    def set_state(self, key: str, value: Any) -> None:
        self.state[key] = value
        self.event_log.record(
            self.network.time, "state_change", self.node_id,
            key=key, value=value,
        )

    # -- override these --

    async def on_message(self, msg: Message) -> None:
        """Handle an incoming message. Override in subclasses."""
        raise NotImplementedError

    async def on_tick(self) -> None:
        """Periodic work (heartbeats, gossip). Override as needed."""
        pass
