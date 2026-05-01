"""Tests for Chapter 09: Distributed Transactions (2PC and Saga)."""

from __future__ import annotations

import asyncio
import unittest

from consistency.network import Network, NetworkConfig

from chapters.ch09_distributed_txn.two_phase_commit import (
    CoordinatorNode,
    ParticipantNode,
    TxnState,
)
from chapters.ch09_distributed_txn.saga import (
    SagaOrchestratorNode,
    SagaServiceNode,
    SagaState,
    SagaStep,
)


def make_2pc_cluster(
    num_participants: int = 3,
    vote_no_nodes: list[str] | None = None,
) -> tuple[Network, CoordinatorNode, dict[str, ParticipantNode]]:
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)

    participant_ids = [f"p-{i}" for i in range(num_participants)]
    all_ids = ["coordinator"] + participant_ids
    vote_no = set(vote_no_nodes or [])

    coord = CoordinatorNode(
        "coordinator", net,
        peers=participant_ids,
        event_log=net.event_log,
    )

    participants = {}
    for pid in participant_ids:
        others = [x for x in all_ids if x != pid]
        participants[pid] = ParticipantNode(
            pid, net,
            peers=others,
            event_log=net.event_log,
            should_vote_no=(pid in vote_no),
            block_timeout=1.0,
        )

    return net, coord, participants


def make_saga_cluster(
    fail_service: str | None = None,
    fail_action: str | None = None,
) -> tuple[Network, SagaOrchestratorNode, dict[str, SagaServiceNode]]:
    config = NetworkConfig(delay_min=0.001, delay_max=0.005, seed=42)
    net = Network(config=config)

    service_ids = ["svc-order", "svc-payment", "svc-driver"]
    all_ids = ["orchestrator"] + service_ids

    orch = SagaOrchestratorNode(
        "orchestrator", net,
        peers=service_ids,
        event_log=net.event_log,
    )

    services = {}
    for sid in service_ids:
        others = [x for x in all_ids if x != sid]
        fa = fail_action if sid == fail_service else None
        services[sid] = SagaServiceNode(
            sid, net,
            peers=others,
            event_log=net.event_log,
            fail_on_action=fa,
        )

    return net, orch, services


# ── 2PC Tests ────────────────────────────────────────────────────────

class TestTwoPhaseCommitHappy(unittest.TestCase):
    def test_all_commit(self):
        """All participants vote YES -> transaction commits."""
        async def _test():
            net, coord, participants = make_2pc_cluster()
            net.start()

            all_nodes = [coord] + list(participants.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)
            await coord.begin_transaction("txn-1", "test_operation")
            await asyncio.sleep(1.0)

            self.assertEqual(coord.txn_state, TxnState.COMMITTED)
            for p in participants.values():
                self.assertEqual(p.txn_state, TxnState.COMMITTED)
                self.assertIn("txn-1", p.committed_txns)

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_participant_votes_no(self):
        """One participant votes NO -> transaction aborts for all."""
        async def _test():
            net, coord, participants = make_2pc_cluster(
                vote_no_nodes=["p-2"],
            )
            net.start()

            all_nodes = [coord] + list(participants.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)
            await coord.begin_transaction("txn-2", "test_abort")
            await asyncio.sleep(1.0)

            self.assertEqual(coord.txn_state, TxnState.ABORTED)
            for p in participants.values():
                self.assertEqual(p.txn_state, TxnState.ABORTED)
                self.assertIn("txn-2", p.aborted_txns)

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestTwoPhaseCommitCoordinatorCrash(unittest.TestCase):
    def test_participants_block(self):
        """Coordinator crashes after PREPARE -> participants become BLOCKED."""
        async def _test():
            net, coord, participants = make_2pc_cluster()
            net.start()

            all_nodes = [coord] + list(participants.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)
            await coord.begin_transaction("txn-3", "blocking_test")

            # crash coordinator immediately — before it can process
            # vote replies. PREPAREs are already in the network queue
            # and will still be delivered.
            coord.crash()

            # let PREPAREs be delivered and participants vote
            await asyncio.sleep(0.1)
            net.isolate("coordinator")

            # wait for block timeout (participants have block_timeout=1.0)
            await asyncio.sleep(1.5)

            # participants should be blocked (they voted YES but never
            # got a commit/abort)
            blocked_count = sum(
                1 for p in participants.values()
                if p.txn_state == TxnState.BLOCKED
            )
            self.assertGreater(blocked_count, 0, "No participants became BLOCKED")

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestTwoPhaseCommitDecisionRecorded(unittest.TestCase):
    def test_commit_recorded(self):
        """Coordinator records the transaction decision."""
        async def _test():
            net, coord, participants = make_2pc_cluster()
            net.start()

            all_nodes = [coord] + list(participants.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)
            await coord.begin_transaction("txn-4", "record_test")
            await asyncio.sleep(1.0)

            self.assertEqual(len(coord.transactions_completed), 1)
            self.assertEqual(coord.transactions_completed[0]["decision"], "commit")
            self.assertEqual(coord.transactions_completed[0]["txn_id"], "txn-4")

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())


# ── Saga Tests ───────────────────────────────────────────────────────

class TestSagaHappy(unittest.TestCase):
    def test_all_steps_complete(self):
        """All saga steps succeed -> saga completes."""
        async def _test():
            net, orch, services = make_saga_cluster()
            net.start()

            all_nodes = [orch] + list(services.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)

            steps = [
                SagaStep("svc-order", "place_order", "cancel_order"),
                SagaStep("svc-payment", "charge_payment", "refund_payment"),
                SagaStep("svc-driver", "assign_driver", "unassign_driver"),
            ]
            await orch.start_saga("saga-1", steps)
            await asyncio.sleep(2.0)

            self.assertEqual(orch.saga_state, SagaState.COMPLETED)
            self.assertEqual(len(orch.completed_steps), 3)

            # each service executed its action
            self.assertIn("place_order", services["svc-order"].actions_executed)
            self.assertIn("charge_payment", services["svc-payment"].actions_executed)
            self.assertIn("assign_driver", services["svc-driver"].actions_executed)

            # no compensations
            for svc in services.values():
                self.assertEqual(len(svc.compensations_executed), 0)

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestSagaCompensation(unittest.TestCase):
    def test_failure_triggers_compensation(self):
        """Step 3 fails -> compensations undo steps 2 and 1 in reverse."""
        async def _test():
            net, orch, services = make_saga_cluster(
                fail_service="svc-driver",
                fail_action="assign_driver",
            )
            net.start()

            all_nodes = [orch] + list(services.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)

            steps = [
                SagaStep("svc-order", "place_order", "cancel_order"),
                SagaStep("svc-payment", "charge_payment", "refund_payment"),
                SagaStep("svc-driver", "assign_driver", "unassign_driver"),
            ]
            await orch.start_saga("saga-2", steps)
            await asyncio.sleep(3.0)

            self.assertEqual(orch.saga_state, SagaState.COMPENSATED)

            # steps 0, 1 completed before failure
            self.assertEqual(orch.completed_steps, [0, 1])

            # compensations were executed in reverse: step 1, then step 0
            self.assertEqual(orch.compensated_steps, [1, 0])

            # services received correct compensation actions
            self.assertIn("refund_payment", services["svc-payment"].compensations_executed)
            self.assertIn("cancel_order", services["svc-order"].compensations_executed)

            # driver service did NOT execute assign_driver (it failed)
            self.assertNotIn("assign_driver", services["svc-driver"].actions_executed)

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_first_step_fails_no_compensation(self):
        """Step 1 fails -> no completed steps to compensate."""
        async def _test():
            net, orch, services = make_saga_cluster(
                fail_service="svc-order",
                fail_action="place_order",
            )
            net.start()

            all_nodes = [orch] + list(services.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)

            steps = [
                SagaStep("svc-order", "place_order", "cancel_order"),
                SagaStep("svc-payment", "charge_payment", "refund_payment"),
            ]
            await orch.start_saga("saga-3", steps)
            await asyncio.sleep(2.0)

            self.assertEqual(orch.saga_state, SagaState.COMPENSATED)
            self.assertEqual(orch.completed_steps, [])
            self.assertEqual(orch.compensated_steps, [])

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())


class TestSagaOutcomeRecorded(unittest.TestCase):
    def test_success_recorded(self):
        """Completed saga records outcome."""
        async def _test():
            net, orch, services = make_saga_cluster()
            net.start()

            all_nodes = [orch] + list(services.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)
            steps = [SagaStep("svc-order", "place_order", "cancel_order")]
            await orch.start_saga("saga-4", steps)
            await asyncio.sleep(1.5)

            self.assertEqual(len(orch.sagas_completed), 1)
            self.assertEqual(orch.sagas_completed[0]["outcome"], "completed")

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())

    def test_compensated_recorded(self):
        """Compensated saga records outcome."""
        async def _test():
            net, orch, services = make_saga_cluster(
                fail_service="svc-order",
                fail_action="place_order",
            )
            net.start()

            all_nodes = [orch] + list(services.values())
            tasks = [asyncio.ensure_future(n.start()) for n in all_nodes]

            await asyncio.sleep(0.1)
            steps = [SagaStep("svc-order", "place_order", "cancel_order")]
            await orch.start_saga("saga-5", steps)
            await asyncio.sleep(1.5)

            self.assertEqual(len(orch.sagas_completed), 1)
            self.assertEqual(orch.sagas_completed[0]["outcome"], "compensated")

            for n in all_nodes:
                n.running = False
            await net.stop()

        asyncio.run(_test())


if __name__ == "__main__":
    unittest.main()
