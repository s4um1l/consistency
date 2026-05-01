"""Single-decree Paxos consensus protocol.

Three roles:
- Proposer: proposes values
- Acceptor: votes on proposals
- Learner: learns the decided value

Two phases:
- Phase 1 (Prepare/Promise): proposer asks acceptors if they'll listen
- Phase 2 (Accept/Accepted): proposer sends a value, acceptors accept it

A value is decided when a majority of acceptors accept it.
"""

from __future__ import annotations

import asyncio
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class PaxosNode(Node):
    """A node that can act as both proposer and acceptor.

    In single-decree Paxos, the goal is for all nodes to agree on
    a single value.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self.majority = (len(peers) + 1) // 2 + 1

        # -- Proposer state --
        self.proposal_number = 0  # monotonically increasing
        self.proposed_value: Any = None
        self.promises_received: dict[int, list[dict]] = {}  # prop_num -> [promise payloads]
        self.accepts_received: dict[int, int] = {}  # prop_num -> count

        # -- Acceptor state --
        self.highest_promised: int = 0  # highest proposal number promised
        self.accepted_proposal: int = 0  # highest accepted proposal number
        self.accepted_value: Any = None  # value of highest accepted proposal

        # -- Learner state --
        self.decided: bool = False
        self.decided_value: Any = None

    async def propose(self, value: Any) -> None:
        """Start a Paxos proposal for the given value.

        Phase 1: send PREPARE(n) to all acceptors.
        """
        self.proposal_number += 1
        n = self.proposal_number
        self.proposed_value = value
        self.promises_received[n] = []
        self.accepts_received[n] = 0

        self.event_log.record(
            self.network.time, "paxos_prepare", self.node_id,
            proposal=n, value=value,
        )

        # send prepare to all (including self)
        for peer in self.peers:
            await self.send(peer, "prepare", proposal=n)

        # also handle locally (self as acceptor)
        await self._handle_prepare_local(n)

    async def on_message(self, msg: Message) -> None:
        handlers = {
            "prepare": self._handle_prepare,
            "promise": self._handle_promise,
            "accept_request": self._handle_accept_request,
            "accepted": self._handle_accepted,
        }
        handler = handlers.get(msg.msg_type)
        if handler:
            await handler(msg)

    # -- Acceptor handlers --

    async def _handle_prepare_local(self, proposal: int) -> None:
        """Handle a prepare request as if from ourselves."""
        if proposal > self.highest_promised:
            self.highest_promised = proposal
            # promise to self
            promise = {
                "from": self.node_id,
                "accepted_proposal": self.accepted_proposal,
                "accepted_value": self.accepted_value,
            }
            if proposal not in self.promises_received:
                self.promises_received[proposal] = []
            self.promises_received[proposal].append(promise)
            await self._check_promises(proposal)

    async def _handle_prepare(self, msg: Message) -> None:
        """Acceptor: respond to PREPARE(n).

        If n > highest_promised:
            Promise not to accept anything < n
            Reply with any previously accepted value
        Else:
            Reject (nack)
        """
        n = msg.payload["proposal"]

        if n > self.highest_promised:
            self.highest_promised = n
            await self.reply(
                msg, "promise",
                proposal=n,
                accepted_proposal=self.accepted_proposal,
                accepted_value=self.accepted_value,
            )
            self.event_log.record(
                self.network.time, "paxos_promise", self.node_id,
                proposal=n,
            )
        else:
            # reject — we already promised a higher proposal
            self.event_log.record(
                self.network.time, "paxos_reject", self.node_id,
                proposal=n, highest_promised=self.highest_promised,
            )

    # -- Proposer handlers --

    async def _handle_promise(self, msg: Message) -> None:
        """Proposer: received a PROMISE from an acceptor.

        Collect promises. Once we have a majority, move to Phase 2.
        """
        n = msg.payload["proposal"]
        if n not in self.promises_received:
            return

        self.promises_received[n].append({
            "from": msg.src,
            "accepted_proposal": msg.payload.get("accepted_proposal", 0),
            "accepted_value": msg.payload.get("accepted_value"),
        })

        await self._check_promises(n)

    async def _check_promises(self, n: int) -> None:
        """Check if we have enough promises to proceed to Phase 2."""
        promises = self.promises_received.get(n, [])
        if len(promises) < self.majority:
            return

        # we have a majority — Phase 2!
        # if any acceptor already accepted a value, we must use the one
        # with the highest accepted_proposal number
        highest_accepted = 0
        value_to_propose = self.proposed_value

        for p in promises:
            ap = p.get("accepted_proposal", 0)
            if ap and ap > highest_accepted:
                highest_accepted = ap
                value_to_propose = p.get("accepted_value")

        self.event_log.record(
            self.network.time, "paxos_accept_phase", self.node_id,
            proposal=n, value=value_to_propose,
        )

        # send ACCEPT_REQUEST to all
        for peer in self.peers:
            await self.send(
                peer, "accept_request",
                proposal=n, value=value_to_propose,
            )

        # also handle locally
        await self._handle_accept_local(n, value_to_propose)

        # prevent re-entering phase 2
        del self.promises_received[n]

    async def _handle_accept_local(self, proposal: int, value: Any) -> None:
        """Accept locally (self as acceptor)."""
        if proposal >= self.highest_promised:
            self.accepted_proposal = proposal
            self.accepted_value = value
            if proposal not in self.accepts_received:
                self.accepts_received[proposal] = 0
            self.accepts_received[proposal] += 1
            await self._check_decided(proposal, value)

    async def _handle_accept_request(self, msg: Message) -> None:
        """Acceptor: respond to ACCEPT_REQUEST(n, v).

        Accept if n >= highest_promised.
        """
        n = msg.payload["proposal"]
        v = msg.payload["value"]

        if n >= self.highest_promised:
            self.highest_promised = n
            self.accepted_proposal = n
            self.accepted_value = v

            await self.reply(msg, "accepted", proposal=n, value=v)
            self.event_log.record(
                self.network.time, "paxos_accepted", self.node_id,
                proposal=n, value=v,
            )
        else:
            self.event_log.record(
                self.network.time, "paxos_reject_accept", self.node_id,
                proposal=n, highest_promised=self.highest_promised,
            )

    async def _handle_accepted(self, msg: Message) -> None:
        """Proposer/Learner: an acceptor has accepted our proposal."""
        n = msg.payload["proposal"]
        v = msg.payload["value"]

        if n not in self.accepts_received:
            self.accepts_received[n] = 0
        self.accepts_received[n] += 1

        await self._check_decided(n, v)

    async def _check_decided(self, proposal: int, value: Any) -> None:
        """Check if a majority has accepted — value is decided."""
        count = self.accepts_received.get(proposal, 0)
        if count >= self.majority and not self.decided:
            self.decided = True
            self.decided_value = value
            self.set_state("decided", True)
            self.set_state("decided_value", value)
            self.event_log.record(
                self.network.time, "paxos_decided", self.node_id,
                proposal=proposal, value=value,
            )
