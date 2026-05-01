"""Clock abstractions — Lamport clocks, vector clocks."""

from __future__ import annotations

from enum import Enum, auto
from typing import Any


class LamportClock:
    """Scalar logical clock following Lamport's rules.

    - Increment before each local event or send.
    - On receive: local = max(local, remote) + 1.
    """

    def __init__(self, initial: int = 0) -> None:
        self.time = initial

    def tick(self) -> int:
        """Local event or send — increment and return."""
        self.time += 1
        return self.time

    def receive(self, remote_time: int) -> int:
        """Update on receiving a message with a remote timestamp."""
        self.time = max(self.time, remote_time) + 1
        return self.time

    def __repr__(self) -> str:
        return f"LamportClock({self.time})"


class Ordering(Enum):
    BEFORE = auto()
    AFTER = auto()
    CONCURRENT = auto()
    EQUAL = auto()


class VectorClock:
    """Dict-based vector clock for detecting causal relationships.

    Each node maintains a counter per node in the system.
    """

    def __init__(self, node_id: str, node_ids: list[str] | None = None) -> None:
        self.node_id = node_id
        self.clock: dict[str, int] = {}
        if node_ids:
            for nid in node_ids:
                self.clock[nid] = 0

    def tick(self) -> dict[str, int]:
        """Local event — increment own counter."""
        self.clock[self.node_id] = self.clock.get(self.node_id, 0) + 1
        return dict(self.clock)

    def send(self) -> dict[str, int]:
        """Prepare clock snapshot to attach to an outgoing message."""
        return self.tick()

    def receive(self, remote_clock: dict[str, int]) -> dict[str, int]:
        """Merge with remote clock and increment own counter."""
        for nid, ts in remote_clock.items():
            self.clock[nid] = max(self.clock.get(nid, 0), ts)
        self.clock[self.node_id] = self.clock.get(self.node_id, 0) + 1
        return dict(self.clock)

    def snapshot(self) -> dict[str, int]:
        return dict(self.clock)

    @staticmethod
    def compare(a: dict[str, int], b: dict[str, int]) -> Ordering:
        """Compare two vector clock snapshots.

        Returns:
            BEFORE  if a happened-before b
            AFTER   if b happened-before a
            CONCURRENT if neither dominates
            EQUAL   if identical
        """
        all_keys = set(a) | set(b)
        a_leq_b = True  # all a[k] <= b[k]
        b_leq_a = True  # all b[k] <= a[k]

        for k in all_keys:
            av = a.get(k, 0)
            bv = b.get(k, 0)
            if av > bv:
                a_leq_b = False
            if bv > av:
                b_leq_a = False

        if a_leq_b and b_leq_a:
            return Ordering.EQUAL
        if a_leq_b:
            return Ordering.BEFORE
        if b_leq_a:
            return Ordering.AFTER
        return Ordering.CONCURRENT

    def __repr__(self) -> str:
        return f"VectorClock({self.clock})"
