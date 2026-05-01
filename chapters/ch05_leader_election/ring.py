"""Ring Election Algorithm.

Nodes are arranged in a logical ring. When a node detects the leader
is dead, it sends an ELECTION message around the ring, collecting
candidate IDs. When the message returns to the initiator, the highest
ID in the list becomes the leader.

FoodDash use case: an alternative to bully election with more
structured message passing.
"""

from __future__ import annotations

import asyncio
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class RingNode(Node):
    """A node in a ring-based leader election."""

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        ring_order: list[str] | None = None,
        heartbeat_interval: float = 0.2,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.ring = ring_order or sorted(peers + [node_id])
        self.heartbeat_interval = heartbeat_interval
        self._tick_interval = heartbeat_interval

        self.leader: str | None = None
        self.participating = False
        self._last_heartbeat: float = 0.0

    def _next_in_ring(self) -> str:
        """Get the next alive node in the ring."""
        idx = self.ring.index(self.node_id)
        for i in range(1, len(self.ring)):
            candidate = self.ring[(idx + i) % len(self.ring)]
            if candidate in self.peers or candidate == self.node_id:
                return candidate
        return self.node_id

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "ring_election":
            candidates = msg.payload.get("candidates", [])
            initiator = msg.payload.get("initiator")

            if self.node_id in candidates:
                # message went around the ring — pick the winner
                winner = max(candidates)
                self.leader = winner
                self.participating = False
                self.set_state("leader", winner)
                self.event_log.record(
                    self.network.time, "role_change", self.node_id,
                    role="leader" if winner == self.node_id else "follower",
                )
                # announce winner to the ring
                await self.send(
                    self._next_in_ring(), "ring_elected",
                    leader=winner, initiator=self.node_id,
                )
            else:
                # add ourselves and forward
                candidates.append(self.node_id)
                self.participating = True
                await self.send(
                    self._next_in_ring(), "ring_election",
                    candidates=candidates, initiator=initiator,
                )

        elif msg.msg_type == "ring_elected":
            leader = msg.payload["leader"]
            if self.leader != leader:
                self.leader = leader
                self.participating = False
                self.set_state("leader", leader)
                self.event_log.record(
                    self.network.time, "role_change", self.node_id,
                    role="leader" if leader == self.node_id else "follower",
                )
                # forward announcement
                if msg.payload.get("initiator") != self.node_id:
                    await self.send(
                        self._next_in_ring(), "ring_elected",
                        leader=leader, initiator=msg.payload["initiator"],
                    )

        elif msg.msg_type == "heartbeat":
            self._last_heartbeat = self.network.time

    async def start_election(self) -> None:
        """Initiate a ring election."""
        self.participating = True
        self.event_log.record(
            self.network.time, "election_start", self.node_id,
        )
        await self.send(
            self._next_in_ring(), "ring_election",
            candidates=[self.node_id], initiator=self.node_id,
        )

    async def on_tick(self) -> None:
        if self.leader and self.leader != self.node_id:
            if self.network.time - self._last_heartbeat > self.heartbeat_interval * 3:
                if not self.participating:
                    self.event_log.record(
                        self.network.time, "leader_timeout", self.node_id,
                    )
                    await self.start_election()

        if self.leader == self.node_id:
            for peer in self.peers:
                await self.send(peer, "heartbeat")
