"""Structured event logging for simulation replay and visualization."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class Event:
    """A single simulation event."""

    time: float
    event_type: str  # send, receive, drop, delay, crash, recover, state_change, ...
    node_id: str
    details: dict[str, Any] = field(default_factory=dict)


class EventLog:
    """Collects events in chronological order and exports them."""

    def __init__(self) -> None:
        self.events: list[Event] = []

    def record(
        self,
        time: float,
        event_type: str,
        node_id: str,
        **details: Any,
    ) -> Event:
        event = Event(time=time, event_type=event_type, node_id=node_id, details=details)
        self.events.append(event)
        return event

    def to_dicts(self) -> list[dict[str, Any]]:
        return [asdict(e) for e in sorted(self.events, key=lambda e: e.time)]

    def to_json(self, path: str) -> None:
        with open(path, "w") as f:
            json.dump(self.to_dicts(), f, indent=2)

    def clear(self) -> None:
        self.events.clear()
