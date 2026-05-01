"""Bully Algorithm for leader election.

The node with the highest ID always wins. When a node detects the leader
is down, it sends ELECTION messages to all higher-ID nodes. If none
respond, it declares itself leader. If a higher node responds, it backs off.

FoodDash use case: after the leader DC crashes, remaining DCs elect
a new leader to accept writes.
"""

from __future__ import annotations

import asyncio
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class BullyNode(Node):
    """A node participating in the Bully leader election algorithm."""

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        priority: int = 0,
        heartbeat_interval: float = 0.2,
        election_timeout: float = 0.3,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.priority = priority
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout = election_timeout
        self._tick_interval = heartbeat_interval

        self.leader: str | None = None
        self.election_in_progress = False
        self._last_heartbeat: float | None = None  # None = never received
        self._ok_received = False
        self._election_task: asyncio.Task | None = None

    def _higher_peers(self) -> list[str]:
        """Peers with higher priority (higher ID in simple case)."""
        return [p for p in self.peers if p > self.node_id]

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "election":
            # a lower node is calling an election — respond with OK
            # and start our own election (non-blocking)
            await self.reply(msg, "election_ok")
            if not self.election_in_progress:
                self._start_election_background()

        elif msg.msg_type == "election_ok":
            # a higher node responded — back off
            self._ok_received = True

        elif msg.msg_type == "coordinator":
            # a node is declaring itself leader
            new_leader = msg.payload.get("leader_id", msg.src)
            self.leader = new_leader
            self.election_in_progress = False
            self.set_state("leader", new_leader)
            self.event_log.record(
                self.network.time, "role_change", self.node_id,
                role="follower" if new_leader != self.node_id else "leader",
            )

        elif msg.msg_type == "heartbeat":
            self._last_heartbeat = asyncio.get_event_loop().time()

    def _start_election_background(self) -> None:
        """Start an election as a background task (non-blocking)."""
        if self._election_task and not self._election_task.done():
            return
        self._election_task = asyncio.ensure_future(self.start_election())

    async def start_election(self) -> None:
        """Initiate a bully election."""
        self.election_in_progress = True
        self._ok_received = False
        self.event_log.record(
            self.network.time, "election_start", self.node_id,
        )

        higher = self._higher_peers()
        if not higher:
            # we are the highest — declare ourselves leader
            await self._declare_victory()
            return

        # send ELECTION to all higher nodes
        for peer in higher:
            await self.send(peer, "election")

        # wait for OK responses (non-blocking to main loop since
        # this runs as a background task)
        await asyncio.sleep(self.election_timeout)

        if not self._ok_received:
            # no higher node responded — we win
            await self._declare_victory()
        else:
            # a higher node will take over — just wait for coordinator msg
            self.election_in_progress = False

    async def _declare_victory(self) -> None:
        """Declare this node as the new leader."""
        self.leader = self.node_id
        self.election_in_progress = False
        self.set_state("leader", self.node_id)
        self.event_log.record(
            self.network.time, "role_change", self.node_id, role="leader",
        )

        # announce to all peers
        for peer in self.peers:
            await self.send(peer, "coordinator", leader_id=self.node_id)

    async def on_tick(self) -> None:
        """Detect leader failure and start election."""
        now = asyncio.get_event_loop().time()
        if self.leader and self.leader != self.node_id:
            # check if leader has been quiet too long
            if self._last_heartbeat is None:
                # never got a heartbeat — set initial time
                self._last_heartbeat = now
            if now - self._last_heartbeat > self.heartbeat_interval * 3:
                if not self.election_in_progress:
                    self.event_log.record(
                        self.network.time, "leader_timeout", self.node_id,
                        suspected_leader=self.leader,
                    )
                    self._start_election_background()

        if self.leader == self.node_id:
            # send heartbeats
            for peer in self.peers:
                await self.send(peer, "heartbeat")
