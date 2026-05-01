"""Quorum Reads and Writes — configurable consistency via overlap guarantees.

Key concepts:
- N replicas, W write-quorum, R read-quorum
- W + R > N guarantees every read sees the latest write (strict quorum)
- W + R <= N allows stale reads (weak quorum)
- Sloppy quorums: use temporary stand-in nodes when preferred nodes are down
- Hinted handoff: stand-in forwards data once the original node recovers

Message types:
  Client → Coordinator:
    write_request(key, value)
    read_request(key)

  Coordinator → Replica:
    replicate(key, value, timestamp, request_id)
    fetch(key, request_id)

  Replica → Coordinator:
    replicate_ack(key, request_id, success)
    fetch_response(key, value, timestamp, request_id)

  Coordinator → Client:
    write_response(key, success, acks)
    read_response(key, value, timestamp)
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class QuorumNode(Node):
    """A node participating in quorum-based reads and writes.

    Each QuorumNode can act as both a storage replica and a coordinator.
    When acting as coordinator, it sends requests to replicas and waits
    for W (write) or R (read) acknowledgments before responding to the client.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        n_replicas: int = 3,
        write_quorum: int = 2,
        read_quorum: int = 2,
        sloppy: bool = False,
        hint_nodes: list[str] | None = None,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self._tick_interval = 0.02

        # quorum parameters
        self.n_replicas = n_replicas
        self.write_quorum = write_quorum
        self.read_quorum = read_quorum
        self.sloppy = sloppy

        # hint_nodes: extra nodes that can take writes when preferred replicas
        # are unreachable (sloppy quorum)
        self.hint_nodes = hint_nodes or []

        # local key-value store: key -> (value, timestamp)
        self.store: dict[str, tuple[Any, float]] = {}

        # hinted handoff queue: list of (target_node, key, value, timestamp)
        self.hints: list[tuple[str, str, Any, float]] = []

        # coordinator state for pending operations
        self._pending_writes: dict[str, _PendingWrite] = {}
        self._pending_reads: dict[str, _PendingRead] = {}

        # monotonic timestamp counter for writes
        self._ts_counter: float = 0.0

    def _next_timestamp(self) -> float:
        """Generate a monotonically increasing timestamp."""
        self._ts_counter = max(self._ts_counter + 0.001, time.monotonic())
        return self._ts_counter

    def _preferred_replicas(self) -> list[str]:
        """Return the list of preferred replica nodes in a stable order.

        Uses a sorted list of all non-hint nodes so every node agrees on
        which replicas are "preferred" regardless of who is computing it.
        """
        all_nodes = sorted(set([self.node_id] + self.peers) - set(self.hint_nodes))
        return all_nodes[: self.n_replicas]

    def _available_replicas(self) -> list[str]:
        """Return preferred replicas, plus hint nodes if sloppy quorum."""
        preferred = self._preferred_replicas()
        if not self.sloppy:
            return preferred
        # for sloppy quorum, include hint nodes as fallback
        return preferred + [h for h in self.hint_nodes if h not in preferred]

    # ---- message dispatch ----

    async def on_message(self, msg: Message) -> None:
        handlers = {
            "write_request": self._handle_write_request,
            "read_request": self._handle_read_request,
            "replicate": self._handle_replicate,
            "fetch": self._handle_fetch,
            "replicate_ack": self._handle_replicate_ack,
            "fetch_response": self._handle_fetch_response,
            "hint_transfer": self._handle_hint_transfer,
        }
        handler = handlers.get(msg.msg_type)
        if handler:
            await handler(msg)

    # ---- coordinator: write path ----

    async def _handle_write_request(self, msg: Message) -> None:
        """Coordinator receives a write from a client."""
        key = msg.payload["key"]
        value = msg.payload["value"]
        ts = self._next_timestamp()
        request_id = f"{self.node_id}-w-{key}-{ts}"

        replicas = self._available_replicas()
        # For sloppy quorum, send to all available nodes (preferred + hints)
        # so that hint nodes can pick up the write when preferred ones are
        # partitioned.  For strict quorum, send only to preferred replicas.
        target_count = len(replicas) if self.sloppy else self.n_replicas
        self._pending_writes[request_id] = _PendingWrite(
            client=msg.src,
            key=key,
            value=value,
            timestamp=ts,
            required=self.write_quorum,
            targets=replicas[:target_count],
        )

        self.event_log.record(
            self.network.time,
            "quorum_write_start",
            self.node_id,
            key=key,
            value=value,
            timestamp=ts,
            w=self.write_quorum,
            request_id=request_id,
        )

        for replica in self._pending_writes[request_id].targets:
            if replica == self.node_id:
                # write locally
                self._local_write(key, value, ts)
                self._pending_writes[request_id].acks += 1
            else:
                await self.send(
                    replica,
                    "replicate",
                    key=key,
                    value=value,
                    timestamp=ts,
                    request_id=request_id,
                )

        # check if already met quorum (e.g. W=1 and self is a replica)
        await self._check_write_quorum(request_id)

    async def _handle_replicate_ack(self, msg: Message) -> None:
        """Coordinator receives an ack from a replica for a write."""
        request_id = msg.payload["request_id"]
        pw = self._pending_writes.get(request_id)
        if not pw:
            return
        if msg.payload.get("success", False):
            pw.acks += 1
            # track if this was a hint node (sloppy quorum)
            if msg.src not in self._preferred_replicas():
                pw.hint_acks.append(msg.src)
        await self._check_write_quorum(request_id)

    async def _check_write_quorum(self, request_id: str) -> None:
        pw = self._pending_writes.get(request_id)
        if not pw or pw.done:
            return
        if pw.acks >= pw.required:
            pw.done = True
            self.event_log.record(
                self.network.time,
                "quorum_write_done",
                self.node_id,
                key=pw.key,
                value=pw.value,
                acks=pw.acks,
                w=pw.required,
                request_id=request_id,
            )
            await self.send(
                pw.client,
                "write_response",
                key=pw.key,
                success=True,
                acks=pw.acks,
            )

    # ---- coordinator: read path ----

    async def _handle_read_request(self, msg: Message) -> None:
        """Coordinator receives a read from a client."""
        key = msg.payload["key"]
        request_id = f"{self.node_id}-r-{key}-{self._next_timestamp()}"

        replicas = self._preferred_replicas()
        self._pending_reads[request_id] = _PendingRead(
            client=msg.src,
            key=key,
            required=self.read_quorum,
            targets=replicas,
        )

        self.event_log.record(
            self.network.time,
            "quorum_read_start",
            self.node_id,
            key=key,
            r=self.read_quorum,
            request_id=request_id,
        )

        for replica in replicas:
            if replica == self.node_id:
                # read locally
                val, ts = self.store.get(key, (None, 0.0))
                self._pending_reads[request_id].responses.append((val, ts))
            else:
                await self.send(
                    replica,
                    "fetch",
                    key=key,
                    request_id=request_id,
                )

        await self._check_read_quorum(request_id)

    async def _handle_fetch_response(self, msg: Message) -> None:
        """Coordinator receives a fetch response from a replica."""
        request_id = msg.payload["request_id"]
        pr = self._pending_reads.get(request_id)
        if not pr:
            return
        pr.responses.append(
            (msg.payload.get("value"), msg.payload.get("timestamp", 0.0))
        )
        await self._check_read_quorum(request_id)

    async def _check_read_quorum(self, request_id: str) -> None:
        pr = self._pending_reads.get(request_id)
        if not pr or pr.done:
            return
        if len(pr.responses) >= pr.required:
            pr.done = True
            # pick the value with the highest timestamp
            best_value, best_ts = max(pr.responses, key=lambda r: r[1])
            self.event_log.record(
                self.network.time,
                "quorum_read_done",
                self.node_id,
                key=pr.key,
                value=best_value,
                timestamp=best_ts,
                responses=len(pr.responses),
                r=pr.required,
                request_id=request_id,
            )
            await self.send(
                pr.client,
                "read_response",
                key=pr.key,
                value=best_value,
                timestamp=best_ts,
            )

    # ---- replica handlers ----

    async def _handle_replicate(self, msg: Message) -> None:
        """Replica receives a write to store."""
        key = msg.payload["key"]
        value = msg.payload["value"]
        ts = msg.payload["timestamp"]
        request_id = msg.payload["request_id"]

        # check if this node is a hint node (sloppy quorum stand-in)
        preferred = self._preferred_replicas()
        is_hint = self.node_id not in preferred

        self._local_write(key, value, ts, is_hint=is_hint)

        if is_hint:
            # record hints for every preferred replica that the coordinator
            # can't reach, so we hand off the data once they recover
            for target in preferred:
                if self.network.is_partitioned(msg.src, target):
                    self.hints.append((target, key, value, ts))
                    self.event_log.record(
                        self.network.time,
                        "hint_stored",
                        self.node_id,
                        target=target,
                        key=key,
                        value=value,
                    )

        await self.reply(
            msg,
            "replicate_ack",
            request_id=request_id,
            success=True,
        )

    async def _handle_fetch(self, msg: Message) -> None:
        """Replica receives a read request."""
        key = msg.payload["key"]
        request_id = msg.payload["request_id"]
        value, ts = self.store.get(key, (None, 0.0))
        await self.reply(
            msg,
            "fetch_response",
            key=key,
            value=value,
            timestamp=ts,
            request_id=request_id,
        )

    async def _handle_hint_transfer(self, msg: Message) -> None:
        """Receive a hinted handoff — store the value if it's newer."""
        key = msg.payload["key"]
        value = msg.payload["value"]
        ts = msg.payload["timestamp"]
        self._local_write(key, value, ts)
        self.event_log.record(
            self.network.time,
            "hint_received",
            self.node_id,
            key=key,
            value=value,
            timestamp=ts,
            from_node=msg.src,
        )

    # ---- local storage ----

    def _local_write(
        self, key: str, value: Any, ts: float, is_hint: bool = False
    ) -> None:
        """Write to local store if timestamp is newer."""
        existing_ts = self.store.get(key, (None, 0.0))[1]
        if ts > existing_ts:
            self.store[key] = (value, ts)
            self.set_state(f"store:{key}", value)
            self.event_log.record(
                self.network.time,
                "local_write",
                self.node_id,
                key=key,
                value=value,
                timestamp=ts,
                is_hint=is_hint,
            )

    # ---- periodic: hinted handoff ----

    async def on_tick(self) -> None:
        """Attempt to deliver any pending hints."""
        if not self.hints:
            return
        remaining: list[tuple[str, str, Any, float]] = []
        for target, key, value, ts in self.hints:
            if not self.network.is_partitioned(self.node_id, target):
                await self.send(
                    target,
                    "hint_transfer",
                    key=key,
                    value=value,
                    timestamp=ts,
                )
                self.event_log.record(
                    self.network.time,
                    "hint_delivered",
                    self.node_id,
                    target=target,
                    key=key,
                    value=value,
                    timestamp=ts,
                )
            else:
                remaining.append((target, key, value, ts))
        self.hints = remaining


class _PendingWrite:
    """Tracks an in-progress quorum write at the coordinator."""

    __slots__ = (
        "client",
        "key",
        "value",
        "timestamp",
        "required",
        "targets",
        "acks",
        "done",
        "hint_acks",
    )

    def __init__(
        self,
        client: str,
        key: str,
        value: Any,
        timestamp: float,
        required: int,
        targets: list[str],
    ) -> None:
        self.client = client
        self.key = key
        self.value = value
        self.timestamp = timestamp
        self.required = required
        self.targets = targets
        self.acks = 0
        self.done = False
        self.hint_acks: list[str] = []


class _PendingRead:
    """Tracks an in-progress quorum read at the coordinator."""

    __slots__ = ("client", "key", "required", "targets", "responses", "done")

    def __init__(
        self,
        client: str,
        key: str,
        required: int,
        targets: list[str],
    ) -> None:
        self.client = client
        self.key = key
        self.required = required
        self.targets = targets
        self.responses: list[tuple[Any, float]] = []
        self.done = False
