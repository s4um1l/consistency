"""Simulated network with configurable delay, loss, partitions, and duplication."""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message


@dataclass
class NetworkConfig:
    """Tunable network behaviour."""

    delay_min: float = 0.01  # seconds
    delay_max: float = 0.05
    drop_rate: float = 0.0  # 0.0 – 1.0
    duplicate_rate: float = 0.0
    reorder: bool = False
    seed: int = 42


class Network:
    """Message-passing network connecting simulated nodes.

    Each node gets a mailbox (asyncio.Queue). Messages transit through a
    central delivery pipeline that applies delay, loss, duplication, and
    partition rules before depositing into the destination mailbox.
    """

    def __init__(
        self,
        config: NetworkConfig | None = None,
        event_log: EventLog | None = None,
    ) -> None:
        self.config = config or NetworkConfig()
        self.rng = random.Random(self.config.seed)
        self.event_log = event_log or EventLog()

        self._mailboxes: dict[str, asyncio.Queue[Message]] = {}
        self._partitions: set[frozenset[str]] = set()
        self._isolated: set[str] = set()
        self._send_queue: asyncio.Queue[Message] = asyncio.Queue()
        self._delivery_task: asyncio.Task[None] | None = None
        self._sim_time: float = 0.0
        self._running = False

    # -- lifecycle --

    def register(self, node_id: str) -> None:
        """Register a node, creating its mailbox."""
        if node_id not in self._mailboxes:
            self._mailboxes[node_id] = asyncio.Queue()

    def start(self) -> None:
        """Start the background delivery loop."""
        self._running = True
        self._delivery_task = asyncio.ensure_future(self._delivery_loop())

    async def stop(self) -> None:
        self._running = False
        if self._delivery_task:
            self._delivery_task.cancel()
            try:
                await self._delivery_task
            except asyncio.CancelledError:
                pass

    # -- partition control --

    def partition(self, a: str, b: str) -> None:
        """Prevent messages between *a* and *b* (bidirectional)."""
        self._partitions.add(frozenset((a, b)))

    def heal(self, a: str, b: str) -> None:
        self._partitions.discard(frozenset((a, b)))

    def isolate(self, node_id: str) -> None:
        """Fully isolate a node — no messages in or out."""
        self._isolated.add(node_id)

    def reconnect(self, node_id: str) -> None:
        self._isolated.discard(node_id)

    def heal_all(self) -> None:
        self._partitions.clear()
        self._isolated.clear()

    def is_partitioned(self, a: str, b: str) -> bool:
        if a in self._isolated or b in self._isolated:
            return True
        return frozenset((a, b)) in self._partitions

    # -- send / receive --

    async def send(self, msg: Message) -> None:
        """Enqueue a message for delivery."""
        self.event_log.record(
            self._sim_time, "send", msg.src, dst=msg.dst,
            msg_type=msg.msg_type, msg_id=msg.msg_id,
            payload=msg.payload,
        )
        await self._send_queue.put(msg)

    async def receive(self, node_id: str) -> Message:
        """Blocking receive from a node's mailbox."""
        return await self._mailboxes[node_id].get()

    async def receive_timeout(
        self, node_id: str, timeout: float,
    ) -> Message | None:
        try:
            return await asyncio.wait_for(
                self._mailboxes[node_id].get(), timeout=timeout,
            )
        except asyncio.TimeoutError:
            return None

    # -- time --

    def set_time(self, t: float) -> None:
        self._sim_time = t

    @property
    def time(self) -> float:
        return self._sim_time

    # -- internals --

    async def _delivery_loop(self) -> None:
        """Background coroutine that delivers messages with configured faults."""
        while self._running:
            try:
                msg = await asyncio.wait_for(self._send_queue.get(), timeout=0.01)
            except asyncio.TimeoutError:
                continue

            # spawn delivery as a separate task so we don't block the pipeline
            asyncio.ensure_future(self._deliver(msg))

    async def _deliver(self, msg: Message) -> None:
        cfg = self.config

        # partition check
        if self.is_partitioned(msg.src, msg.dst):
            self.event_log.record(
                self._sim_time, "drop_partition", msg.src,
                dst=msg.dst, msg_type=msg.msg_type, msg_id=msg.msg_id,
            )
            return

        # random drop
        if cfg.drop_rate > 0 and self.rng.random() < cfg.drop_rate:
            self.event_log.record(
                self._sim_time, "drop_random", msg.src,
                dst=msg.dst, msg_type=msg.msg_type, msg_id=msg.msg_id,
            )
            return

        # delay
        delay = self.rng.uniform(cfg.delay_min, cfg.delay_max)
        await asyncio.sleep(delay)

        # deliver
        if msg.dst in self._mailboxes:
            await self._mailboxes[msg.dst].put(msg)
            self.event_log.record(
                self._sim_time, "receive", msg.dst,
                src=msg.src, msg_type=msg.msg_type, msg_id=msg.msg_id,
                payload=msg.payload,
            )

        # duplicate
        if cfg.duplicate_rate > 0 and self.rng.random() < cfg.duplicate_rate:
            dup_delay = self.rng.uniform(cfg.delay_min, cfg.delay_max)
            await asyncio.sleep(dup_delay)
            if msg.dst in self._mailboxes:
                await self._mailboxes[msg.dst].put(msg)
                self.event_log.record(
                    self._sim_time, "duplicate", msg.dst,
                    src=msg.src, msg_type=msg.msg_type, msg_id=msg.msg_id,
                )
