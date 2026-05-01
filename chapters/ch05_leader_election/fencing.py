"""Fencing tokens to prevent stale leaders from causing damage.

When a new leader is elected, it gets a fencing token (monotonically
increasing number). Any write to shared resources must include the
token. Resources reject writes with tokens lower than the last seen.

This prevents the "zombie leader" problem: old leader wakes up from
a network partition, thinks it's still leader, and issues stale writes.
"""

from __future__ import annotations

from typing import Any


class FencingTokenGenerator:
    """Issues monotonically increasing fencing tokens."""

    def __init__(self) -> None:
        self._current = 0

    def issue(self) -> int:
        self._current += 1
        return self._current

    @property
    def current(self) -> int:
        return self._current


class FencedResource:
    """A shared resource that validates fencing tokens.

    Rejects operations from stale leaders (lower fencing token).
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self._highest_token: int = 0
        self._data: dict[str, Any] = {}
        self.rejected_ops: list[dict] = []

    def write(self, key: str, value: Any, fencing_token: int) -> bool:
        """Write only if the fencing token is >= the highest seen."""
        if fencing_token < self._highest_token:
            self.rejected_ops.append({
                "key": key,
                "value": value,
                "token": fencing_token,
                "required": self._highest_token,
                "reason": "stale_token",
            })
            return False

        self._highest_token = fencing_token
        self._data[key] = value
        return True

    def read(self, key: str) -> Any:
        return self._data.get(key)

    @property
    def highest_token(self) -> int:
        return self._highest_token
