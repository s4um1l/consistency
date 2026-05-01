"""Simplified Raft consensus protocol.

Key concepts:
- Leader election with randomized timeouts
- Log replication via AppendEntries RPCs
- Term numbers to detect stale leaders
- Safety: at most one leader per term

States: FOLLOWER → CANDIDATE → LEADER (or back to FOLLOWER)
"""

from __future__ import annotations

import asyncio
import random
from enum import Enum, auto
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class Role(Enum):
    FOLLOWER = auto()
    CANDIDATE = auto()
    LEADER = auto()


class LogEntry:
    __slots__ = ("term", "command")

    def __init__(self, term: int, command: Any) -> None:
        self.term = term
        self.command = command

    def __repr__(self) -> str:
        return f"LogEntry(term={self.term}, cmd={self.command!r})"


class RaftNode(Node):
    """A node implementing the Raft consensus protocol."""

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        election_timeout_range: tuple[float, float] = (0.3, 0.6),
        heartbeat_interval: float = 0.1,
        seed: int | None = None,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self._tick_interval = 0.05

        # persistent state
        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []

        # volatile state
        self.role = Role.FOLLOWER
        self.leader_id: str | None = None
        self.commit_index = -1
        self.last_applied = -1

        # leader state
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        # election
        self.election_timeout_range = election_timeout_range
        self.heartbeat_interval = heartbeat_interval
        self._rng = random.Random(seed or hash(node_id))
        self._election_deadline: float = 0.0
        self._votes_received: set[str] = set()
        self._last_heartbeat_sent: float = 0.0

        # application state (state machine)
        self.applied_commands: list[Any] = []

        self._reset_election_timer()

    def _reset_election_timer(self) -> None:
        lo, hi = self.election_timeout_range
        timeout = self._rng.uniform(lo, hi)
        self._election_deadline = asyncio.get_event_loop().time() + timeout

    def _become_follower(self, term: int) -> None:
        self.current_term = term
        self.role = Role.FOLLOWER
        self.voted_for = None
        self.leader_id = None
        self._reset_election_timer()
        self.set_state("role", "follower")
        self.set_state("term", term)
        self.event_log.record(
            self.network.time, "role_change", self.node_id,
            role="follower", term=term,
        )

    def _become_candidate(self) -> None:
        self.current_term += 1
        self.role = Role.CANDIDATE
        self.voted_for = self.node_id
        self._votes_received = {self.node_id}
        self._reset_election_timer()
        self.set_state("role", "candidate")
        self.set_state("term", self.current_term)
        self.event_log.record(
            self.network.time, "role_change", self.node_id,
            role="candidate", term=self.current_term,
        )

    def _become_leader(self) -> None:
        self.role = Role.LEADER
        self.leader_id = self.node_id
        # initialize leader state
        for peer in self.peers:
            self.next_index[peer] = len(self.log)
            self.match_index[peer] = -1
        self.set_state("role", "leader")
        self.event_log.record(
            self.network.time, "role_change", self.node_id,
            role="leader", term=self.current_term,
        )

    # -- Message handling --

    async def on_message(self, msg: Message) -> None:
        # any message with a higher term → become follower
        msg_term = msg.payload.get("term", 0)
        if msg_term > self.current_term:
            self._become_follower(msg_term)

        handlers = {
            "request_vote": self._handle_request_vote,
            "vote_response": self._handle_vote_response,
            "append_entries": self._handle_append_entries,
            "append_response": self._handle_append_response,
            "client_command": self._handle_client_command,
        }
        handler = handlers.get(msg.msg_type)
        if handler:
            await handler(msg)

    async def _handle_request_vote(self, msg: Message) -> None:
        term = msg.payload["term"]
        candidate_id = msg.payload["candidate_id"]
        last_log_index = msg.payload.get("last_log_index", -1)
        last_log_term = msg.payload.get("last_log_term", 0)

        vote_granted = False

        if term >= self.current_term:
            if term > self.current_term:
                self._become_follower(term)

            if self.voted_for is None or self.voted_for == candidate_id:
                # check log is at least as up-to-date
                my_last_term = self.log[-1].term if self.log else 0
                my_last_index = len(self.log) - 1

                if (last_log_term > my_last_term or
                    (last_log_term == my_last_term and last_log_index >= my_last_index)):
                    vote_granted = True
                    self.voted_for = candidate_id
                    self._reset_election_timer()

        await self.reply(
            msg, "vote_response",
            term=self.current_term, vote_granted=vote_granted,
        )

    async def _handle_vote_response(self, msg: Message) -> None:
        if self.role != Role.CANDIDATE:
            return
        if msg.payload.get("term") != self.current_term:
            return

        if msg.payload.get("vote_granted"):
            self._votes_received.add(msg.src)
            majority = (len(self.peers) + 1) // 2 + 1
            if len(self._votes_received) >= majority:
                self._become_leader()
                await self._send_heartbeats()

    async def _handle_append_entries(self, msg: Message) -> None:
        term = msg.payload["term"]
        if term < self.current_term:
            await self.reply(
                msg, "append_response",
                term=self.current_term, success=False,
            )
            return

        self._reset_election_timer()
        self.leader_id = msg.src

        if self.role == Role.CANDIDATE:
            self._become_follower(term)

        prev_log_index = msg.payload.get("prev_log_index", -1)
        prev_log_term = msg.payload.get("prev_log_term", 0)
        entries = msg.payload.get("entries", [])
        leader_commit = msg.payload.get("leader_commit", -1)

        # consistency check
        if prev_log_index >= 0:
            if prev_log_index >= len(self.log):
                await self.reply(
                    msg, "append_response",
                    term=self.current_term, success=False,
                )
                return
            if self.log[prev_log_index].term != prev_log_term:
                # delete conflicting entries
                self.log = self.log[:prev_log_index]
                await self.reply(
                    msg, "append_response",
                    term=self.current_term, success=False,
                )
                return

        # append new entries
        for i, entry_data in enumerate(entries):
            idx = prev_log_index + 1 + i
            entry = LogEntry(term=entry_data["term"], command=entry_data["command"])
            if idx < len(self.log):
                if self.log[idx].term != entry.term:
                    self.log = self.log[:idx]
                    self.log.append(entry)
            else:
                self.log.append(entry)

        # update commit index
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log) - 1)
            self._apply_committed()

        await self.reply(
            msg, "append_response",
            term=self.current_term, success=True,
            match_index=len(self.log) - 1,
        )

    async def _handle_append_response(self, msg: Message) -> None:
        if self.role != Role.LEADER:
            return

        if msg.payload.get("success"):
            match_idx = msg.payload.get("match_index", -1)
            self.next_index[msg.src] = match_idx + 1
            self.match_index[msg.src] = match_idx
            self._advance_commit_index()
        else:
            # decrement next_index and retry
            if msg.src in self.next_index:
                self.next_index[msg.src] = max(0, self.next_index[msg.src] - 1)

    async def _handle_client_command(self, msg: Message) -> None:
        if self.role != Role.LEADER:
            return  # only leader handles commands

        command = msg.payload.get("command")
        entry = LogEntry(term=self.current_term, command=command)
        self.log.append(entry)
        self.set_state("log_length", len(self.log))

    # -- Periodic work --

    async def on_tick(self) -> None:
        now = asyncio.get_event_loop().time()

        if self.role == Role.LEADER:
            if now - self._last_heartbeat_sent >= self.heartbeat_interval:
                await self._send_heartbeats()
                self._last_heartbeat_sent = now
        elif now >= self._election_deadline:
            # election timeout — start election
            await self._start_election()

    async def _start_election(self) -> None:
        self._become_candidate()

        last_log_index = len(self.log) - 1
        last_log_term = self.log[-1].term if self.log else 0

        for peer in self.peers:
            await self.send(
                peer, "request_vote",
                term=self.current_term,
                candidate_id=self.node_id,
                last_log_index=last_log_index,
                last_log_term=last_log_term,
            )

    async def _send_heartbeats(self) -> None:
        """Send AppendEntries (heartbeats or with log entries) to all peers."""
        for peer in self.peers:
            next_idx = self.next_index.get(peer, len(self.log))
            prev_log_index = next_idx - 1
            prev_log_term = self.log[prev_log_index].term if prev_log_index >= 0 and prev_log_index < len(self.log) else 0

            entries = [
                {"term": e.term, "command": e.command}
                for e in self.log[next_idx:]
            ]

            await self.send(
                peer, "append_entries",
                term=self.current_term,
                prev_log_index=prev_log_index,
                prev_log_term=prev_log_term,
                entries=entries,
                leader_commit=self.commit_index,
            )

    def _advance_commit_index(self) -> None:
        """Leader: advance commit_index if a majority has replicated."""
        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n].term != self.current_term:
                continue
            # count replications (including self)
            count = 1  # self
            for peer in self.peers:
                if self.match_index.get(peer, -1) >= n:
                    count += 1
            majority = (len(self.peers) + 1) // 2 + 1
            if count >= majority:
                self.commit_index = n
                self._apply_committed()
                break

    def _apply_committed(self) -> None:
        """Apply committed but unapplied log entries to the state machine."""
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            if self.last_applied < len(self.log):
                cmd = self.log[self.last_applied].command
                self.applied_commands.append(cmd)
                self.set_state("applied", len(self.applied_commands))
                self.event_log.record(
                    self.network.time, "raft_apply", self.node_id,
                    command=cmd, index=self.last_applied,
                )
