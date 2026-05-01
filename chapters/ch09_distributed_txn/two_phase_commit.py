"""Two-Phase Commit (2PC) protocol.

Key concepts:
- Coordinator drives the transaction across participants
- Phase 1 (Prepare): Coordinator asks "can you commit?" — participants vote YES/NO
- Phase 2 (Commit/Abort): Coordinator decides based on unanimous YES → COMMIT, else ABORT
- Blocking problem: if coordinator crashes after PREPARE, participants are stuck

States:
  Coordinator: INIT → WAITING → COMMITTED / ABORTED
  Participant: INIT → PREPARED → COMMITTED / ABORTED
"""

from __future__ import annotations

import asyncio
from enum import Enum, auto
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class TxnState(Enum):
    INIT = auto()
    PREPARING = auto()
    PREPARED = auto()        # participant voted YES
    COMMITTED = auto()
    ABORTED = auto()
    BLOCKED = auto()         # participant stuck waiting for coordinator


class CoordinatorNode(Node):
    """2PC Coordinator — drives the prepare/commit protocol."""

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        decide_timeout: float = 1.0,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self._tick_interval = 0.05

        # transaction state
        self.txn_state = TxnState.INIT
        self.participants = list(peers)
        self.votes: dict[str, bool] = {}
        self.decide_timeout = decide_timeout
        self._prepare_sent_at: float | None = None
        self.transactions_completed: list[dict[str, Any]] = []

    async def begin_transaction(self, txn_id: str, operation: str) -> None:
        """Start a new 2PC transaction."""
        self.txn_state = TxnState.PREPARING
        self.votes.clear()
        self.set_state("txn_state", "PREPARING")
        self.set_state("txn_id", txn_id)

        self.event_log.record(
            self.network.time, "2pc_prepare_start", self.node_id,
            txn_id=txn_id, operation=operation,
        )

        # Phase 1: send PREPARE to all participants
        self._prepare_sent_at = asyncio.get_event_loop().time()
        for p in self.participants:
            await self.send(
                p, "prepare",
                txn_id=txn_id, operation=operation,
            )

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "vote":
            await self._handle_vote(msg)
        elif msg.msg_type == "begin_txn":
            await self.begin_transaction(
                msg.payload["txn_id"], msg.payload["operation"],
            )

    async def _handle_vote(self, msg: Message) -> None:
        if self.txn_state != TxnState.PREPARING:
            return

        txn_id = msg.payload["txn_id"]
        vote = msg.payload["vote"]  # "YES" or "NO"
        self.votes[msg.src] = (vote == "YES")

        self.event_log.record(
            self.network.time, "2pc_vote_received", self.node_id,
            from_node=msg.src, vote=vote, txn_id=txn_id,
        )

        # Check if we have all votes
        if len(self.votes) == len(self.participants):
            await self._decide(txn_id)

    async def _decide(self, txn_id: str) -> None:
        """Phase 2: decide COMMIT or ABORT based on votes."""
        if all(self.votes.values()):
            # unanimous YES — commit
            self.txn_state = TxnState.COMMITTED
            self.set_state("txn_state", "COMMITTED")
            decision = "commit"
        else:
            # at least one NO — abort
            self.txn_state = TxnState.ABORTED
            self.set_state("txn_state", "ABORTED")
            decision = "abort"

        self.event_log.record(
            self.network.time, f"2pc_{decision}", self.node_id,
            txn_id=txn_id, votes={k: v for k, v in self.votes.items()},
        )

        self.transactions_completed.append({
            "txn_id": txn_id,
            "decision": decision,
            "votes": dict(self.votes),
        })

        # Send decision to all participants
        for p in self.participants:
            await self.send(p, decision, txn_id=txn_id)

    async def on_tick(self) -> None:
        """Detect timeout waiting for votes."""
        if self.txn_state != TxnState.PREPARING:
            return
        if self._prepare_sent_at is None:
            return

        now = asyncio.get_event_loop().time()
        if now - self._prepare_sent_at > self.decide_timeout:
            # timed out — abort (some participant is unreachable)
            txn_id = self.state.get("txn_id", "unknown")
            self.event_log.record(
                self.network.time, "2pc_timeout", self.node_id,
                txn_id=txn_id,
            )
            await self._decide(txn_id)


class ParticipantNode(Node):
    """2PC Participant — votes on prepare and executes commit/abort."""

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        should_vote_no: bool = False,
        block_timeout: float = 2.0,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self._tick_interval = 0.05

        self.txn_state = TxnState.INIT
        self.should_vote_no = should_vote_no
        self.block_timeout = block_timeout
        self._prepared_at: float | None = None
        self.committed_txns: list[str] = []
        self.aborted_txns: list[str] = []
        self.operations_applied: list[str] = []

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "prepare":
            await self._handle_prepare(msg)
        elif msg.msg_type == "commit":
            await self._handle_commit(msg)
        elif msg.msg_type == "abort":
            await self._handle_abort(msg)

    async def _handle_prepare(self, msg: Message) -> None:
        txn_id = msg.payload["txn_id"]
        operation = msg.payload["operation"]

        if self.should_vote_no:
            # simulate a participant that cannot commit
            vote = "NO"
            self.txn_state = TxnState.ABORTED
            self.set_state("txn_state", "ABORTED")
        else:
            # vote YES — we are prepared to commit
            vote = "YES"
            self.txn_state = TxnState.PREPARED
            self._prepared_at = asyncio.get_event_loop().time()
            self.set_state("txn_state", "PREPARED")

        self.set_state("txn_id", txn_id)
        self.set_state("operation", operation)

        self.event_log.record(
            self.network.time, "2pc_vote_sent", self.node_id,
            vote=vote, txn_id=txn_id,
        )

        # Send vote back to coordinator
        await self.reply(msg, "vote", txn_id=txn_id, vote=vote)

    async def _handle_commit(self, msg: Message) -> None:
        txn_id = msg.payload["txn_id"]
        self.txn_state = TxnState.COMMITTED
        self.set_state("txn_state", "COMMITTED")
        self.committed_txns.append(txn_id)

        operation = self.state.get("operation", "")
        self.operations_applied.append(operation)

        self.event_log.record(
            self.network.time, "2pc_participant_commit", self.node_id,
            txn_id=txn_id, operation=operation,
        )

    async def _handle_abort(self, msg: Message) -> None:
        txn_id = msg.payload["txn_id"]
        self.txn_state = TxnState.ABORTED
        self.set_state("txn_state", "ABORTED")
        self.aborted_txns.append(txn_id)

        self.event_log.record(
            self.network.time, "2pc_participant_abort", self.node_id,
            txn_id=txn_id,
        )

    async def on_tick(self) -> None:
        """Detect blocking: prepared but no decision from coordinator."""
        if self.txn_state != TxnState.PREPARED:
            return
        if self._prepared_at is None:
            return

        now = asyncio.get_event_loop().time()
        if now - self._prepared_at > self.block_timeout:
            self.txn_state = TxnState.BLOCKED
            self.set_state("txn_state", "BLOCKED")
            self.event_log.record(
                self.network.time, "2pc_blocked", self.node_id,
                txn_id=self.state.get("txn_id", "unknown"),
                reason="coordinator_unreachable",
            )
