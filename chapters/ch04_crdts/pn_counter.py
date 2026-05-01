"""PN-Counter: Positive-Negative counter CRDT.

Two G-Counters: one for increments, one for decrements.
Value = P.value() - N.value().

FoodDash use case: inventory count (items added and consumed).
"""

from __future__ import annotations

from chapters.ch04_crdts.g_counter import GCounter


class PNCounter:
    """Counter that supports both increment and decrement."""

    def __init__(self, node_id: str, node_ids: list[str] | None = None) -> None:
        self.node_id = node_id
        self.p = GCounter(node_id, node_ids)  # positive (increments)
        self.n = GCounter(node_id, node_ids)  # negative (decrements)

    def increment(self, amount: int = 1) -> None:
        self.p.increment(amount)

    def decrement(self, amount: int = 1) -> None:
        self.n.increment(amount)

    def value(self) -> int:
        return self.p.value() - self.n.value()

    def merge(self, other: PNCounter) -> None:
        self.p.merge(other.p)
        self.n.merge(other.n)

    def state(self) -> dict:
        return {"p": self.p.state(), "n": self.n.state(), "value": self.value()}

    def __repr__(self) -> str:
        return f"PNCounter({self.value()}, p={self.p.counts}, n={self.n.counts})"
