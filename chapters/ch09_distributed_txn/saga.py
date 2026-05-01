"""Saga pattern — long-running transactions with compensating actions.

Key concepts:
- A saga is a sequence of local transactions (steps)
- Each step has a compensating action (undo)
- If any step fails, execute compensations in reverse order
- No global lock — each service commits independently

FoodDash example:
  Step 1: place_order    → compensate: cancel_order
  Step 2: charge_payment → compensate: refund_payment
  Step 3: assign_driver  → compensate: unassign_driver
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any

from consistency.logger import EventLog
from consistency.message import Message
from consistency.network import Network
from consistency.node import Node


class SagaState(Enum):
    RUNNING = auto()
    COMPLETED = auto()
    COMPENSATING = auto()
    COMPENSATED = auto()
    FAILED = auto()


@dataclass
class SagaStep:
    """One step in a saga with its compensating action."""
    service: str         # node_id of the service
    action: str          # forward action name
    compensate: str      # compensating action name
    payload: dict[str, Any] = field(default_factory=dict)


class SagaOrchestratorNode(Node):
    """Orchestrator-based saga execution.

    Drives a sequence of steps across services. On failure, triggers
    compensating transactions in reverse order.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        step_timeout: float = 1.0,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self._tick_interval = 0.05

        self.saga_state = SagaState.RUNNING
        self.steps: list[SagaStep] = []
        self.current_step = 0
        self.completed_steps: list[int] = []
        self.compensated_steps: list[int] = []
        self.saga_id: str = ""
        self.step_timeout = step_timeout
        self._step_sent_at: float | None = None
        self._compensate_index: int = -1
        self.sagas_completed: list[dict[str, Any]] = []

    async def start_saga(self, saga_id: str, steps: list[SagaStep]) -> None:
        """Begin executing a saga."""
        self.saga_id = saga_id
        self.steps = steps
        self.current_step = 0
        self.completed_steps.clear()
        self.compensated_steps.clear()
        self.saga_state = SagaState.RUNNING
        self.set_state("saga_state", "RUNNING")
        self.set_state("saga_id", saga_id)

        self.event_log.record(
            self.network.time, "saga_start", self.node_id,
            saga_id=saga_id, num_steps=len(steps),
        )

        await self._execute_step(0)

    async def _execute_step(self, index: int) -> None:
        """Send the forward action for a saga step."""
        if index >= len(self.steps):
            # all steps completed successfully
            self.saga_state = SagaState.COMPLETED
            self.set_state("saga_state", "COMPLETED")
            self.event_log.record(
                self.network.time, "saga_completed", self.node_id,
                saga_id=self.saga_id,
            )
            self.sagas_completed.append({
                "saga_id": self.saga_id,
                "outcome": "completed",
            })
            return

        step = self.steps[index]
        self.current_step = index
        self._step_sent_at = asyncio.get_event_loop().time()

        self.event_log.record(
            self.network.time, "saga_step_start", self.node_id,
            saga_id=self.saga_id, step=index,
            service=step.service, action=step.action,
        )

        await self.send(
            step.service, "saga_action",
            saga_id=self.saga_id,
            step_index=index,
            action=step.action,
            **step.payload,
        )

    async def _start_compensation(self) -> None:
        """Begin compensating completed steps in reverse order."""
        self.saga_state = SagaState.COMPENSATING
        self.set_state("saga_state", "COMPENSATING")

        self.event_log.record(
            self.network.time, "saga_compensating", self.node_id,
            saga_id=self.saga_id,
            steps_to_compensate=list(reversed(self.completed_steps)),
        )

        if not self.completed_steps:
            self._finish_compensation()
            return

        # compensate from the last completed step backwards
        self._compensate_index = len(self.completed_steps) - 1
        await self._compensate_next()

    async def _compensate_next(self) -> None:
        """Send the next compensation action."""
        if self._compensate_index < 0:
            self._finish_compensation()
            return

        step_idx = self.completed_steps[self._compensate_index]
        step = self.steps[step_idx]
        self._step_sent_at = asyncio.get_event_loop().time()

        self.event_log.record(
            self.network.time, "saga_compensate_step", self.node_id,
            saga_id=self.saga_id, step=step_idx,
            service=step.service, compensate=step.compensate,
        )

        await self.send(
            step.service, "saga_compensate",
            saga_id=self.saga_id,
            step_index=step_idx,
            action=step.compensate,
            **step.payload,
        )

    def _finish_compensation(self) -> None:
        self.saga_state = SagaState.COMPENSATED
        self.set_state("saga_state", "COMPENSATED")
        self.event_log.record(
            self.network.time, "saga_compensated", self.node_id,
            saga_id=self.saga_id,
        )
        self.sagas_completed.append({
            "saga_id": self.saga_id,
            "outcome": "compensated",
        })

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "saga_action_result":
            await self._handle_action_result(msg)
        elif msg.msg_type == "saga_compensate_result":
            await self._handle_compensate_result(msg)
        elif msg.msg_type == "start_saga":
            # external trigger
            steps_data = msg.payload.get("steps", [])
            steps = [
                SagaStep(
                    service=s["service"],
                    action=s["action"],
                    compensate=s["compensate"],
                    payload=s.get("payload", {}),
                )
                for s in steps_data
            ]
            await self.start_saga(msg.payload["saga_id"], steps)

    async def _handle_action_result(self, msg: Message) -> None:
        if self.saga_state != SagaState.RUNNING:
            return

        step_index = msg.payload["step_index"]
        success = msg.payload["success"]

        if success:
            self.completed_steps.append(step_index)
            self.set_state("completed_steps", len(self.completed_steps))

            self.event_log.record(
                self.network.time, "saga_step_success", self.node_id,
                saga_id=self.saga_id, step=step_index,
            )

            # proceed to next step
            await self._execute_step(step_index + 1)
        else:
            # step failed — begin compensation
            self.event_log.record(
                self.network.time, "saga_step_failed", self.node_id,
                saga_id=self.saga_id, step=step_index,
                reason=msg.payload.get("reason", "unknown"),
            )
            await self._start_compensation()

    async def _handle_compensate_result(self, msg: Message) -> None:
        if self.saga_state != SagaState.COMPENSATING:
            return

        step_index = msg.payload["step_index"]
        self.compensated_steps.append(step_index)

        self.event_log.record(
            self.network.time, "saga_compensate_done", self.node_id,
            saga_id=self.saga_id, step=step_index,
        )

        self._compensate_index -= 1
        await self._compensate_next()

    async def on_tick(self) -> None:
        """Detect step timeout."""
        if self.saga_state not in (SagaState.RUNNING, SagaState.COMPENSATING):
            return
        if self._step_sent_at is None:
            return

        now = asyncio.get_event_loop().time()
        if now - self._step_sent_at > self.step_timeout:
            self._step_sent_at = None  # prevent repeated triggers
            if self.saga_state == SagaState.RUNNING:
                self.event_log.record(
                    self.network.time, "saga_step_timeout", self.node_id,
                    saga_id=self.saga_id, step=self.current_step,
                )
                await self._start_compensation()


class SagaServiceNode(Node):
    """A service that participates in sagas.

    Handles forward actions and compensating actions.
    Can be configured to fail on specific actions.
    """

    def __init__(
        self,
        node_id: str,
        network: Network,
        peers: list[str],
        event_log: EventLog,
        fail_on_action: str | None = None,
    ) -> None:
        super().__init__(node_id, network, peers, event_log)
        self._tick_interval = 0.05

        self.fail_on_action = fail_on_action
        self.actions_executed: list[str] = []
        self.compensations_executed: list[str] = []

    async def on_message(self, msg: Message) -> None:
        if msg.msg_type == "saga_action":
            await self._handle_action(msg)
        elif msg.msg_type == "saga_compensate":
            await self._handle_compensate(msg)

    async def _handle_action(self, msg: Message) -> None:
        action = msg.payload["action"]
        step_index = msg.payload["step_index"]
        saga_id = msg.payload["saga_id"]

        if self.fail_on_action and action == self.fail_on_action:
            # simulate failure
            self.event_log.record(
                self.network.time, "service_action_failed", self.node_id,
                action=action, saga_id=saga_id,
            )
            await self.reply(
                msg, "saga_action_result",
                saga_id=saga_id,
                step_index=step_index,
                success=False,
                reason=f"{action} failed at {self.node_id}",
            )
            return

        # execute action successfully
        self.actions_executed.append(action)
        self.set_state("last_action", action)

        self.event_log.record(
            self.network.time, "service_action_ok", self.node_id,
            action=action, saga_id=saga_id,
        )

        await self.reply(
            msg, "saga_action_result",
            saga_id=saga_id,
            step_index=step_index,
            success=True,
        )

    async def _handle_compensate(self, msg: Message) -> None:
        action = msg.payload["action"]
        step_index = msg.payload["step_index"]
        saga_id = msg.payload["saga_id"]

        # compensation always succeeds (in this model)
        self.compensations_executed.append(action)
        self.set_state("last_compensation", action)

        self.event_log.record(
            self.network.time, "service_compensate_ok", self.node_id,
            action=action, saga_id=saga_id,
        )

        await self.reply(
            msg, "saga_compensate_result",
            saga_id=saga_id,
            step_index=step_index,
            success=True,
        )
