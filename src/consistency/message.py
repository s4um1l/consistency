"""Wire format for all inter-node communication."""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from typing import Any

_msg_counter = itertools.count()


@dataclass(frozen=True)
class Message:
    """A single message sent between nodes through the network."""

    src: str
    dst: str
    msg_type: str
    payload: dict[str, Any] = field(default_factory=dict)
    msg_id: int = field(default_factory=lambda: next(_msg_counter))

    def reply(self, msg_type: str, payload: dict[str, Any] | None = None) -> Message:
        """Create a reply message back to the sender."""
        return Message(
            src=self.dst,
            dst=self.src,
            msg_type=msg_type,
            payload=payload or {},
        )
