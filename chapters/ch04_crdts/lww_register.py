"""LWW-Register: Last-Writer-Wins Register CRDT.

A register that holds a single value. Concurrent writes are resolved
by timestamp — highest timestamp wins. Unlike the ad-hoc LWW in Ch02,
this is a mathematically defined CRDT with proper merge semantics.

FoodDash use case: order status (latest status wins).
"""

from __future__ import annotations

from typing import Any


class LWWRegister:
    """Last-Writer-Wins register — stores a single value with a timestamp."""

    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self._value: Any = None
        self._timestamp: float = 0.0

    def set(self, value: Any, timestamp: float) -> None:
        """Set the register value if the timestamp is higher."""
        if timestamp > self._timestamp:
            self._value = value
            self._timestamp = timestamp

    def get(self) -> Any:
        return self._value

    @property
    def timestamp(self) -> float:
        return self._timestamp

    def merge(self, other: LWWRegister) -> None:
        """Merge — higher timestamp wins."""
        if other._timestamp > self._timestamp:
            self._value = other._value
            self._timestamp = other._timestamp

    def state(self) -> dict:
        return {"value": self._value, "timestamp": self._timestamp}

    def __repr__(self) -> str:
        return f"LWWRegister({self._value!r}, ts={self._timestamp})"
