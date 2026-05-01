"""G-Counter: Grow-only counter CRDT.

Each node maintains its own counter. The global count is the sum of all
node counters. Merge is element-wise max — commutative, associative,
and idempotent.

FoodDash use case: counting total orders per restaurant across DCs.
"""

from __future__ import annotations

from typing import Any


class GCounter:
    """Grow-only counter — can only increment, never decrement."""

    def __init__(self, node_id: str, node_ids: list[str] | None = None) -> None:
        self.node_id = node_id
        self.counts: dict[str, int] = {}
        if node_ids:
            for nid in node_ids:
                self.counts[nid] = 0

    def increment(self, amount: int = 1) -> None:
        """Increment this node's counter."""
        self.counts[self.node_id] = self.counts.get(self.node_id, 0) + amount

    def value(self) -> int:
        """Global count = sum of all node counters."""
        return sum(self.counts.values())

    def merge(self, other: GCounter) -> None:
        """Merge another counter — element-wise max."""
        all_keys = set(self.counts) | set(other.counts)
        for k in all_keys:
            self.counts[k] = max(
                self.counts.get(k, 0),
                other.counts.get(k, 0),
            )

    def state(self) -> dict[str, int]:
        return dict(self.counts)

    def __repr__(self) -> str:
        return f"GCounter({self.value()}, {self.counts})"
