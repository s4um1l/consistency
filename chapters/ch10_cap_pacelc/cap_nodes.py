"""CAP theorem node implementations: CP and AP behaviors under partition.

CPNode: During a network partition, rejects writes to maintain consistency.
        Reads may also be rejected if the node cannot confirm it has the latest data.

APNode: During a network partition, accepts writes locally to maintain availability.
        May serve stale reads during partition; reconciles after healing.
"""

from __future__ import annotations

import asyncio
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class CPNode(Node):
    """Consistency-Partition (CP) node.

    Waits for majority acknowledgment before confirming writes.
    During a partition, if a quorum is unreachable, writes are REJECTED.
    After partition heals, all nodes converge to the same consistent state.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str] | None = None,
        event_log: EventLog | None = None,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.data: dict[str, str] = {}
        self.version: int = 0
        self.write_log: list[dict[str, Any]] = []
        self.rejected_writes: list[dict[str, Any]] = []
        self.pending_writes: dict[int, dict[str, Any]] = {}
        self._ack_counts: dict[int, int] = {}
        self._write_id_counter = 0
        self.quorum_size = 1  # will be set based on cluster size

    def configure_quorum(self, total_nodes: int) -> None:
        """Set quorum to majority of the cluster."""
        self.quorum_size = (total_nodes // 2) + 1

    async def handle_write(self, key: str, value: str) -> bool:
        """Attempt a quorum write. Returns True if accepted, False if rejected."""
        self._write_id_counter += 1
        write_id = self._write_id_counter
        new_version = self.version + 1

        write_info = {
            "write_id": write_id,
            "key": key,
            "value": value,
            "version": new_version,
        }

        # We count ourselves as one acknowledgment
        self._ack_counts[write_id] = 1
        self.pending_writes[write_id] = write_info

        # Send replicate request to all peers
        for peer in self.peers:
            await self.send(
                peer, "replicate",
                write_id=write_id, key=key, value=value, version=new_version,
            )

        # Wait for quorum (with timeout)
        deadline = asyncio.get_event_loop().time() + 0.5
        while asyncio.get_event_loop().time() < deadline:
            if self._ack_counts.get(write_id, 0) >= self.quorum_size:
                # Quorum achieved — commit locally
                self.data[key] = value
                self.version = new_version
                self.set_state("data", dict(self.data))
                self.set_state("version", self.version)
                self.write_log.append(write_info)
                self.event_log.record(
                    self.network.time, "write_accepted", self.node_id,
                    key=key, value=value, version=new_version,
                )
                self.pending_writes.pop(write_id, None)
                return True
            await asyncio.sleep(0.02)

        # Quorum not achieved — reject write
        self.rejected_writes.append(write_info)
        self.event_log.record(
            self.network.time, "write_rejected", self.node_id,
            key=key, value=value, reason="quorum_unreachable",
        )
        self.pending_writes.pop(write_id, None)
        return False

    def read(self, key: str) -> str | None:
        """Read from local state (consistent because writes require quorum)."""
        return self.data.get(key)

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "replicate":
            # Apply the write locally and acknowledge
            key = msg.payload["key"]
            value = msg.payload["value"]
            version = msg.payload["version"]

            if version > self.version:
                self.data[key] = value
                self.version = version
                self.set_state("data", dict(self.data))
                self.set_state("version", self.version)

            await self.reply(
                msg, "replicate_ack",
                write_id=msg.payload["write_id"],
            )

        elif msg.msg_type == "replicate_ack":
            write_id = msg.payload["write_id"]
            self._ack_counts[write_id] = self._ack_counts.get(write_id, 0) + 1

        elif msg.msg_type == "sync_request":
            # After partition heals, share our data
            await self.reply(
                msg, "sync_response",
                data=dict(self.data), version=self.version,
            )

        elif msg.msg_type == "sync_response":
            # Accept data from peer if they have a newer version
            peer_version = msg.payload["version"]
            if peer_version > self.version:
                self.data = dict(msg.payload["data"])
                self.version = peer_version
                self.set_state("data", dict(self.data))
                self.set_state("version", self.version)

    async def request_sync(self) -> None:
        """Request state sync from peers (called after partition heals)."""
        for peer in self.peers:
            await self.send(peer, "sync_request")


class APNode(Node):
    """Availability-Partition (AP) node.

    Always accepts writes locally, even during a partition.
    Uses last-writer-wins (LWW) with timestamps for conflict resolution.
    May serve stale/divergent reads during partition.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str] | None = None,
        event_log: EventLog | None = None,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.data: dict[str, str] = {}
        self.timestamps: dict[str, float] = {}
        self.write_log: list[dict[str, Any]] = []
        self.rejected_writes: list[dict[str, Any]] = []  # always empty for AP
        self._gossip_interval = 0.2
        self._last_gossip = 0.0

    async def handle_write(self, key: str, value: str) -> bool:
        """Always accept the write locally. Returns True always."""
        ts = asyncio.get_event_loop().time()
        self.data[key] = value
        self.timestamps[key] = ts
        self.set_state("data", dict(self.data))

        write_info = {"key": key, "value": value, "timestamp": ts}
        self.write_log.append(write_info)

        self.event_log.record(
            self.network.time, "write_accepted", self.node_id,
            key=key, value=value,
        )

        # Try to replicate (best-effort; messages may be lost due to partition)
        for peer in self.peers:
            await self.send(
                peer, "replicate",
                key=key, value=value, timestamp=ts,
            )

        return True

    def read(self, key: str) -> str | None:
        """Read from local state (may be stale during partition)."""
        return self.data.get(key)

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "replicate":
            key = msg.payload["key"]
            value = msg.payload["value"]
            ts = msg.payload["timestamp"]

            # Last-writer-wins conflict resolution
            if ts > self.timestamps.get(key, 0.0):
                self.data[key] = value
                self.timestamps[key] = ts
                self.set_state("data", dict(self.data))

        elif msg.msg_type == "gossip_state":
            # Merge incoming gossip using LWW
            peer_data = msg.payload.get("data", {})
            peer_ts = msg.payload.get("timestamps", {})
            for key, value in peer_data.items():
                remote_ts = peer_ts.get(key, 0.0)
                if remote_ts > self.timestamps.get(key, 0.0):
                    self.data[key] = value
                    self.timestamps[key] = remote_ts

            if peer_data:
                self.set_state("data", dict(self.data))

    async def on_tick(self) -> None:
        """Periodically gossip state to peers for convergence."""
        now = asyncio.get_event_loop().time()
        if now - self._last_gossip >= self._gossip_interval and self.data:
            self._last_gossip = now
            for peer in self.peers:
                await self.send(
                    peer, "gossip_state",
                    data=dict(self.data),
                    timestamps=dict(self.timestamps),
                )
