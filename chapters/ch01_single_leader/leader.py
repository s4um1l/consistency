"""Single-leader replication node.

One node is the designated leader — all writes go through it.
Followers replicate from the leader. Reads can go to any replica.
"""

from __future__ import annotations

from enum import Enum, auto
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class ReplicationMode(Enum):
    SYNC = auto()   # leader waits for all followers to ack before confirming
    ASYNC = auto()  # leader confirms immediately, replicates in background


class SingleLeaderNode(Node):
    """A node in a single-leader replication setup."""

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        is_leader: bool = False,
        replication_mode: ReplicationMode = ReplicationMode.ASYNC,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.is_leader = is_leader
        self.replication_mode = replication_mode
        self.data: dict[str, Any] = {}  # key-value store
        self.write_log: list[dict] = []  # ordered write log
        self.pending_acks: dict[int, set[str]] = {}  # write_seq -> set of peers who acked
        self.pending_callbacks: dict[int, str] = {}  # write_seq -> client node to notify
        self.write_seq = 0

        if is_leader:
            self.set_state("role", "leader")
        else:
            self.set_state("role", "follower")

    async def on_message(self, msg: Message) -> None:
        handler = {
            "client_write": self._handle_client_write,
            "replicate": self._handle_replicate,
            "replicate_ack": self._handle_replicate_ack,
            "client_read": self._handle_client_read,
            "write_confirmed": self._handle_write_confirmed,
            "write_rejected": self._handle_write_rejected,
            "read_response": self._handle_read_response,
        }.get(msg.msg_type)

        if handler:
            await handler(msg)

    async def _handle_client_write(self, msg: Message) -> None:
        """Handle a write request. Only the leader can accept writes."""
        if not self.is_leader:
            # forward to leader (we don't know who the leader is in this
            # simple model, so reject)
            await self.reply(
                msg, "write_rejected",
                reason="not_leader", key=msg.payload["key"],
            )
            return

        key = msg.payload["key"]
        value = msg.payload["value"]
        self.write_seq += 1
        seq = self.write_seq

        # apply locally
        self.data[key] = value
        entry = {"seq": seq, "key": key, "value": value}
        self.write_log.append(entry)
        self.set_state(key, value)

        if self.replication_mode == ReplicationMode.ASYNC:
            # confirm immediately, replicate in background
            await self.reply(msg, "write_confirmed", key=key, value=value, seq=seq)

            for peer in self.peers:
                await self.send(peer, "replicate", seq=seq, key=key, value=value)

        elif self.replication_mode == ReplicationMode.SYNC:
            # wait for all followers to ack before confirming
            self.pending_acks[seq] = set()
            self.pending_callbacks[seq] = msg.src

            for peer in self.peers:
                await self.send(peer, "replicate", seq=seq, key=key, value=value)

    async def _handle_replicate(self, msg: Message) -> None:
        """Follower: apply a replicated write from the leader."""
        key = msg.payload["key"]
        value = msg.payload["value"]
        seq = msg.payload["seq"]

        self.data[key] = value
        self.write_log.append({"seq": seq, "key": key, "value": value})
        self.set_state(key, value)

        await self.reply(msg, "replicate_ack", seq=seq)

    async def _handle_replicate_ack(self, msg: Message) -> None:
        """Leader: a follower has acked a replicated write."""
        seq = msg.payload["seq"]

        if seq in self.pending_acks:
            self.pending_acks[seq].add(msg.src)

            # check if all followers have acked
            if len(self.pending_acks[seq]) >= len(self.peers):
                # all acked — confirm to client
                client = self.pending_callbacks.pop(seq, None)
                del self.pending_acks[seq]

                if client:
                    entry = next(
                        (e for e in self.write_log if e["seq"] == seq), None,
                    )
                    if entry:
                        await self.send(
                            client, "write_confirmed",
                            key=entry["key"], value=entry["value"], seq=seq,
                        )

    async def _handle_client_read(self, msg: Message) -> None:
        """Handle a read request — any node can serve reads."""
        key = msg.payload["key"]
        value = self.data.get(key)
        await self.reply(
            msg, "read_response",
            key=key, value=value, found=value is not None,
        )

    async def _handle_write_confirmed(self, msg: Message) -> None:
        """Client notification that write was confirmed."""
        pass  # simulations can override or track this

    async def _handle_write_rejected(self, msg: Message) -> None:
        """Client notification that write was rejected."""
        pass

    async def _handle_read_response(self, msg: Message) -> None:
        """Client received a read response."""
        pass
