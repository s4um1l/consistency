"""Eventual consistency with gossip-based anti-entropy.

Every node accepts writes locally and periodically gossips its state
to peers. Convergence is guaranteed eventually — but conflicts happen.
"""

from __future__ import annotations

import random
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class EventualNode(Node):
    """A multi-master node using last-writer-wins with wall-clock timestamps.

    Each node accepts writes locally and gossips state to peers.
    Conflicts are resolved by LWW (highest timestamp wins) — which is
    lossy and dangerous, but simple. This chapter exists to show why.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        clock_offset: float = 0.0,
        gossip_interval: float = 0.2,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.data: dict[str, dict[str, Any]] = {}  # key -> {value, timestamp, origin}
        self.clock_offset = clock_offset
        self.gossip_interval = gossip_interval
        self._tick_interval = gossip_interval
        self.conflict_log: list[dict] = []
        self._rng = random.Random(hash(node_id))

    def local_time(self) -> float:
        """Wall clock with offset — simulates clock skew."""
        return self.network.time + self.clock_offset

    def write(self, key: str, value: Any) -> dict:
        """Accept a local write with a LWW timestamp."""
        ts = self.local_time()
        existing = self.data.get(key)

        if existing and existing["timestamp"] > ts:
            # existing write has a higher timestamp — discard this one
            self.conflict_log.append({
                "key": key,
                "rejected_value": value,
                "rejected_ts": ts,
                "kept_value": existing["value"],
                "kept_ts": existing["timestamp"],
            })
            return existing

        record = {"value": value, "timestamp": ts, "origin": self.node_id}
        self.data[key] = record
        self.set_state(key, f"{value} (ts={ts:.3f})")
        return record

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "gossip":
            await self._handle_gossip(msg)
        elif msg.msg_type == "client_write":
            self.write(msg.payload["key"], msg.payload["value"])
        elif msg.msg_type == "client_read":
            record = self.data.get(msg.payload["key"])
            await self.reply(
                msg, "read_response",
                key=msg.payload["key"],
                value=record["value"] if record else None,
                found=record is not None,
            )

    async def _handle_gossip(self, msg: Message) -> None:
        """Merge incoming gossip state using LWW."""
        remote_data = msg.payload.get("data", {})

        for key, remote_record in remote_data.items():
            local_record = self.data.get(key)

            if local_record is None:
                # we don't have this key — accept it
                self.data[key] = remote_record
                self.set_state(key, f"{remote_record['value']} (ts={remote_record['timestamp']:.3f})")
            elif remote_record["timestamp"] > local_record["timestamp"]:
                # remote wins (LWW)
                self.conflict_log.append({
                    "key": key,
                    "rejected_value": local_record["value"],
                    "rejected_ts": local_record["timestamp"],
                    "kept_value": remote_record["value"],
                    "kept_ts": remote_record["timestamp"],
                    "source": msg.src,
                })
                self.data[key] = remote_record
                self.set_state(key, f"{remote_record['value']} (ts={remote_record['timestamp']:.3f})")
            # else: local wins, keep it

    async def on_tick(self) -> None:
        """Periodically gossip our state to a random peer."""
        if not self.peers:
            return

        peer = self._rng.choice(self.peers)
        if self.data:
            await self.send(peer, "gossip", data=self.data)
