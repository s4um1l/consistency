"""PACELC node implementations: latency vs consistency when there is NO partition.

PC/EC system: Always waits for quorum — consistent but higher latency.
PA/EL system: Reads locally — fast but eventually consistent.
"""

from __future__ import annotations

import asyncio
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class PCECNode(Node):
    """PC/EC node: Consistent in both partition and normal operation.

    - Writes require quorum acknowledgment (consistent, higher latency).
    - Reads require quorum read (consistent, higher latency).
    - Like Spanner or CockroachDB.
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
        self.quorum_size = 1
        self._ack_counts: dict[int, int] = {}
        self._write_id_counter = 0
        self.write_latencies: list[float] = []
        self.read_latencies: list[float] = []
        self._read_responses: dict[int, list[dict]] = {}
        self._read_id_counter = 0

    def configure_quorum(self, total_nodes: int) -> None:
        self.quorum_size = (total_nodes // 2) + 1

    async def handle_write(self, key: str, value: str) -> bool:
        """Quorum write — waits for majority ack."""
        start = asyncio.get_event_loop().time()
        self._write_id_counter += 1
        write_id = self._write_id_counter
        new_version = self.version + 1

        self._ack_counts[write_id] = 1  # count self

        # Apply locally
        self.data[key] = value
        self.version = new_version

        # Send to peers
        for peer in self.peers:
            await self.send(
                peer, "replicate",
                write_id=write_id, key=key, value=value, version=new_version,
            )

        # Wait for quorum
        deadline = asyncio.get_event_loop().time() + 1.0
        while asyncio.get_event_loop().time() < deadline:
            if self._ack_counts.get(write_id, 0) >= self.quorum_size:
                elapsed = asyncio.get_event_loop().time() - start
                self.write_latencies.append(elapsed)
                self.set_state("data", dict(self.data))
                self.set_state("version", self.version)
                self.event_log.record(
                    self.network.time, "write_accepted", self.node_id,
                    key=key, value=value, latency_ms=round(elapsed * 1000, 1),
                )
                return True
            await asyncio.sleep(0.005)

        elapsed = asyncio.get_event_loop().time() - start
        self.write_latencies.append(elapsed)
        return False

    async def handle_read(self, key: str) -> tuple[str | None, float]:
        """Quorum read — contacts peers and takes the latest version."""
        start = asyncio.get_event_loop().time()
        self._read_id_counter += 1
        read_id = self._read_id_counter

        # Include our own response
        self._read_responses[read_id] = [
            {"value": self.data.get(key), "version": self.version}
        ]

        for peer in self.peers:
            await self.send(
                peer, "read_request",
                read_id=read_id, key=key,
            )

        # Wait for quorum
        deadline = asyncio.get_event_loop().time() + 1.0
        while asyncio.get_event_loop().time() < deadline:
            responses = self._read_responses.get(read_id, [])
            if len(responses) >= self.quorum_size:
                # Return value with highest version
                best = max(responses, key=lambda r: r["version"])
                elapsed = asyncio.get_event_loop().time() - start
                self.read_latencies.append(elapsed)
                self.event_log.record(
                    self.network.time, "read_complete", self.node_id,
                    key=key, value=best["value"],
                    latency_ms=round(elapsed * 1000, 1),
                )
                self._read_responses.pop(read_id, None)
                return best["value"], elapsed
            await asyncio.sleep(0.005)

        elapsed = asyncio.get_event_loop().time() - start
        self.read_latencies.append(elapsed)
        self._read_responses.pop(read_id, None)
        return self.data.get(key), elapsed

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "replicate":
            key = msg.payload["key"]
            value = msg.payload["value"]
            version = msg.payload["version"]
            if version > self.version:
                self.data[key] = value
                self.version = version
                self.set_state("data", dict(self.data))
                self.set_state("version", self.version)
            await self.reply(msg, "replicate_ack", write_id=msg.payload["write_id"])

        elif msg.msg_type == "replicate_ack":
            write_id = msg.payload["write_id"]
            self._ack_counts[write_id] = self._ack_counts.get(write_id, 0) + 1

        elif msg.msg_type == "read_request":
            key = msg.payload["key"]
            await self.reply(
                msg, "read_response",
                read_id=msg.payload["read_id"],
                value=self.data.get(key),
                version=self.version,
            )

        elif msg.msg_type == "read_response":
            read_id = msg.payload["read_id"]
            if read_id in self._read_responses:
                self._read_responses[read_id].append({
                    "value": msg.payload.get("value"),
                    "version": msg.payload.get("version", 0),
                })


class PAELNode(Node):
    """PA/EL node: Available and low-latency in all conditions.

    - Writes are accepted locally and replicated asynchronously.
    - Reads are served from local state (fast, but may be stale).
    - Like Cassandra or DynamoDB (default mode).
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
        self.write_latencies: list[float] = []
        self.read_latencies: list[float] = []

    async def handle_write(self, key: str, value: str) -> bool:
        """Local write — instant, replicated asynchronously."""
        start = asyncio.get_event_loop().time()
        ts = start

        self.data[key] = value
        self.timestamps[key] = ts
        self.set_state("data", dict(self.data))

        elapsed = asyncio.get_event_loop().time() - start
        self.write_latencies.append(elapsed)

        self.event_log.record(
            self.network.time, "write_accepted", self.node_id,
            key=key, value=value, latency_ms=round(elapsed * 1000, 1),
        )

        # Async replication (fire and forget)
        for peer in self.peers:
            await self.send(
                peer, "replicate",
                key=key, value=value, timestamp=ts,
            )

        return True

    async def handle_read(self, key: str) -> tuple[str | None, float]:
        """Local read — instant, may be stale."""
        start = asyncio.get_event_loop().time()
        value = self.data.get(key)
        elapsed = asyncio.get_event_loop().time() - start
        self.read_latencies.append(elapsed)

        self.event_log.record(
            self.network.time, "read_complete", self.node_id,
            key=key, value=value, latency_ms=round(elapsed * 1000, 1),
        )
        return value, elapsed

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "replicate":
            key = msg.payload["key"]
            value = msg.payload["value"]
            ts = msg.payload["timestamp"]

            # LWW merge
            if ts > self.timestamps.get(key, 0.0):
                self.data[key] = value
                self.timestamps[key] = ts
                self.set_state("data", dict(self.data))
