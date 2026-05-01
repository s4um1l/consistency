"""OR-Set: Observed-Remove Set CRDT.

Supports add and remove. Each add is tagged with a unique ID.
Remove only removes the tags that were seen (observed). Concurrent
add + remove: add wins (because the remove can only remove tags
it observed, not the new one).

FoodDash use case: set of active menu items across DCs.
"""

from __future__ import annotations

import uuid
from typing import Any


class ORSet:
    """Observed-Remove Set — add/remove with add-wins semantics."""

    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        # element -> set of unique tags
        self._elements: dict[Any, set[str]] = {}
        # tombstone: set of tags that have been removed
        self._tombstones: set[str] = set()

    def add(self, element: Any) -> str:
        """Add an element with a unique tag. Returns the tag."""
        tag = f"{self.node_id}:{uuid.uuid4().hex[:8]}"
        if element not in self._elements:
            self._elements[element] = set()
        self._elements[element].add(tag)
        return tag

    def remove(self, element: Any) -> set[str]:
        """Remove an element by tombstoning all its observed tags."""
        tags = self._elements.get(element, set()).copy()
        self._tombstones |= tags
        if element in self._elements:
            self._elements[element] -= tags
            if not self._elements[element]:
                del self._elements[element]
        return tags

    def contains(self, element: Any) -> bool:
        """Check if element is in the set (has live tags)."""
        tags = self._elements.get(element, set())
        live = tags - self._tombstones
        return len(live) > 0

    def elements(self) -> set[Any]:
        """Return all elements with at least one live tag."""
        result = set()
        for elem, tags in self._elements.items():
            if tags - self._tombstones:
                result.add(elem)
        return result

    def merge(self, other: ORSet) -> None:
        """Merge another OR-Set into this one.

        - Union all tags for each element
        - Union all tombstones
        - An element is present if it has tags not in tombstones
        """
        # merge elements
        for elem, tags in other._elements.items():
            if elem not in self._elements:
                self._elements[elem] = set()
            self._elements[elem] |= tags

        # merge tombstones
        self._tombstones |= other._tombstones

        # clean up: remove elements with no live tags
        dead = []
        for elem, tags in self._elements.items():
            live = tags - self._tombstones
            if not live:
                dead.append(elem)
            else:
                self._elements[elem] = live
        for elem in dead:
            del self._elements[elem]

    def state(self) -> dict:
        return {
            "elements": {str(k): list(v) for k, v in self._elements.items()},
            "tombstones": list(self._tombstones)[:10],  # truncate for display
            "value": sorted(str(e) for e in self.elements()),
        }

    def __repr__(self) -> str:
        return f"ORSet({self.elements()})"
