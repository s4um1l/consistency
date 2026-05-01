"""Export simulation traces to JSON for HTML visualization."""

from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any

from consistency.logger import Event


def export_trace(
    events: list[Event],
    node_ids: list[str],
    output_path: str,
    chapter: str = "",
    title: str = "",
) -> None:
    """Write a JSON trace file that visual.html can load.

    The format:
    {
        "nodes": ["dc-east", "dc-west", ...],
        "chapter": "ch01",
        "title": "Single Leader Replication",
        "timeline": [
            {"time": 0.1, "event_type": "send", "node_id": "dc-east", "details": {...}},
            ...
        ]
    }
    """
    timeline = [asdict(e) for e in sorted(events, key=lambda e: e.time)]

    trace = {
        "nodes": node_ids,
        "chapter": chapter,
        "title": title,
        "timeline": timeline,
    }

    with open(output_path, "w") as f:
        json.dump(trace, f, indent=2, default=str)


def print_trace_summary(events: list[Event]) -> None:
    """Print a human-readable summary of the simulation."""
    counts: dict[str, int] = {}
    for e in events:
        counts[e.event_type] = counts.get(e.event_type, 0) + 1

    print("\n=== Simulation Summary ===")
    for event_type, count in sorted(counts.items()):
        print(f"  {event_type}: {count}")
    print(f"  total events: {len(events)}")
    print()
