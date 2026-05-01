"""Tests for Chapter 11: Synthesis — Decision Framework."""

from __future__ import annotations

import unittest

from chapters.ch11_synthesis.decision_tree import (
    DATABASE_PROFILES,
    Recommendation,
    recommend,
)
from chapters.ch11_synthesis.sim_combined import (
    GCounterViewTracker,
    PaymentLog,
    QuorumOrderStatus,
    SagaWorkflow,
)


# ── Decision tree tests ─────────────────────────────────────────────

class TestDecisionTreeFinancial(unittest.TestCase):
    """Financial operations should always recommend CP approaches."""

    def test_financial_cp(self):
        """Financial + partition-tolerant -> Raft/Paxos consensus."""
        rec = recommend(
            operation_type="financial",
            strong_consistency_needed=True,
            partition_tolerant=True,
        )
        self.assertEqual(rec.category, "CP")
        self.assertIn("Raft", rec.approach)

    def test_financial_single_dc(self):
        """Financial + single DC (not partition-tolerant) -> 2PC."""
        rec = recommend(
            operation_type="financial",
            strong_consistency_needed=True,
            partition_tolerant=False,
        )
        self.assertEqual(rec.category, "CP")
        self.assertIn("2PC", rec.approach)

    def test_financial_has_examples(self):
        """Financial recommendations include real-world examples."""
        rec = recommend(operation_type="financial", strong_consistency_needed=True)
        self.assertGreater(len(rec.real_world_examples), 0)


class TestDecisionTreeLatencySensitive(unittest.TestCase):
    """Latency-sensitive systems should favour AP or tunable approaches."""

    def test_latency_with_merge(self):
        """Latency-sensitive + merge conflicts -> CRDTs."""
        rec = recommend(
            latency_sensitive=True,
            strong_consistency_needed=False,
            conflict_resolution="merge",
        )
        self.assertEqual(rec.category, "AP")
        self.assertIn("CRDT", rec.approach)

    def test_latency_eventual(self):
        """Latency-sensitive + LWW -> eventual consistency."""
        rec = recommend(
            latency_sensitive=True,
            strong_consistency_needed=False,
            conflict_resolution="lww",
        )
        self.assertEqual(rec.category, "AP")
        self.assertIn("ventual", rec.approach.lower())

    def test_latency_with_strong(self):
        """Latency-sensitive + strong consistency -> quorum."""
        rec = recommend(
            latency_sensitive=True,
            strong_consistency_needed=True,
        )
        self.assertEqual(rec.category, "tunable")
        self.assertIn("Quorum", rec.approach)


class TestDecisionTreeWorkflows(unittest.TestCase):
    """Multi-service workflows should recommend sagas."""

    def test_manual_conflict_resolution(self):
        """Manual conflict resolution -> saga pattern."""
        rec = recommend(
            conflict_resolution="manual",
            strong_consistency_needed=False,
        )
        self.assertIn("Saga", rec.approach)

    def test_saga_has_tradeoffs(self):
        """Saga recommendation documents tradeoffs."""
        rec = recommend(conflict_resolution="manual", strong_consistency_needed=False)
        self.assertIn("compensat", rec.tradeoffs.lower())


class TestDecisionTreeDefaults(unittest.TestCase):
    """Default/general cases should recommend tunable quorum."""

    def test_default_recommendation(self):
        """No strong requirements -> tunable quorum."""
        rec = recommend()
        self.assertEqual(rec.category, "tunable")
        self.assertIn("Quorum", rec.approach)

    def test_recommendation_is_dataclass(self):
        """Recommendation is a proper dataclass."""
        rec = recommend()
        self.assertIsInstance(rec, Recommendation)
        self.assertIsInstance(rec.approach, str)
        self.assertIsInstance(rec.category, str)
        self.assertIsInstance(rec.description, str)
        self.assertIsInstance(rec.rationale, str)
        self.assertIsInstance(rec.real_world_examples, list)
        self.assertIsInstance(rec.tradeoffs, str)


class TestDecisionTreeCRDTs(unittest.TestCase):
    """Write-heavy with merge should recommend CRDTs."""

    def test_write_heavy_merge(self):
        """Write-heavy + merge -> CRDTs."""
        rec = recommend(
            operation_type="write_heavy",
            conflict_resolution="merge",
            strong_consistency_needed=False,
        )
        self.assertEqual(rec.category, "AP")
        self.assertIn("CRDT", rec.approach)


class TestDecisionTreeConsistency(unittest.TestCase):
    """Strong consistency without financial -> consensus."""

    def test_strong_no_latency(self):
        """Strong consistency + no latency pressure -> Raft/Paxos."""
        rec = recommend(
            strong_consistency_needed=True,
            latency_sensitive=False,
            operation_type="mixed",
        )
        self.assertEqual(rec.category, "CP")
        self.assertIn("Raft", rec.approach)


# ── Database profiles tests ─────────────────────────────────────────

class TestDatabaseProfiles(unittest.TestCase):
    def test_all_databases_present(self):
        """All six databases are profiled."""
        expected = {
            "etcd", "Google Spanner", "CockroachDB",
            "Apache Cassandra", "Amazon DynamoDB", "Redis",
        }
        self.assertEqual(set(DATABASE_PROFILES.keys()), expected)

    def test_profiles_have_required_fields(self):
        """Each profile has consistency, protocol, category, use_case."""
        required = {"consistency", "protocol", "category", "use_case", "cap_position"}
        for name, profile in DATABASE_PROFILES.items():
            for field in required:
                self.assertIn(
                    field, profile,
                    f"{name} is missing field '{field}'",
                )


# ── Simulation component tests ──────────────────────────────────────

class TestPaymentLog(unittest.TestCase):
    def test_commit_success(self):
        """Payment commits when majority acks."""
        log = PaymentLog(replicas=3)
        entry = log.propose_payment("order-1", 100.0)
        self.assertTrue(log.commit(entry))
        self.assertEqual(len(log.committed), 1)
        self.assertEqual(log.committed[0]["status"], "committed")

    def test_majority_calculation(self):
        """Majority is floor(n/2) + 1."""
        self.assertEqual(PaymentLog(replicas=3).majority, 2)
        self.assertEqual(PaymentLog(replicas=5).majority, 3)
        self.assertEqual(PaymentLog(replicas=7).majority, 4)


class TestGCounterViewTracker(unittest.TestCase):
    def test_increment_and_query(self):
        """Incrementing at a DC increases the total."""
        tracker = GCounterViewTracker(["dc-a", "dc-b"])
        tracker.increment("dc-a")
        tracker.increment("dc-a")
        tracker.increment("dc-b")
        self.assertEqual(tracker.query(), 3)

    def test_merge_convergence(self):
        """Two replicas converge after merge."""
        dcs = ["dc-a", "dc-b"]
        r1 = GCounterViewTracker(dcs)
        r2 = GCounterViewTracker(dcs)

        r1.increment("dc-a")
        r1.increment("dc-a")
        r2.increment("dc-b")
        r2.increment("dc-b")
        r2.increment("dc-b")

        r1.merge(r2)
        r2.merge(r1)

        self.assertEqual(r1.query(), 5)
        self.assertEqual(r2.query(), 5)
        self.assertEqual(r1.state(), r2.state())

    def test_merge_idempotent(self):
        """Merging the same state twice has no effect."""
        dcs = ["dc-a"]
        r1 = GCounterViewTracker(dcs)
        r2 = GCounterViewTracker(dcs)

        r1.increment("dc-a")
        r2.merge(r1)
        state_after_first = r2.state().copy()
        r2.merge(r1)

        self.assertEqual(r2.state(), state_after_first)


class TestQuorumOrderStatus(unittest.TestCase):
    def test_strong_quorum(self):
        """W+R > N is detected as strong consistency."""
        store = QuorumOrderStatus(n=3, w=2, r=2)
        self.assertTrue(store.strong)

    def test_weak_quorum(self):
        """W+R <= N is detected as weak consistency."""
        store = QuorumOrderStatus(n=3, w=1, r=1)
        self.assertFalse(store.strong)

    def test_write_read_latest(self):
        """Reading after writing returns the latest value."""
        store = QuorumOrderStatus(n=3, w=2, r=2)
        store.write("order-1", "preparing")
        store.write("order-1", "delivered")
        result = store.read("order-1")
        self.assertEqual(result, "delivered")

    def test_read_nonexistent(self):
        """Reading a missing key returns None."""
        store = QuorumOrderStatus(n=3, w=2, r=2)
        self.assertIsNone(store.read("missing"))


class TestSagaWorkflow(unittest.TestCase):
    def test_happy_path(self):
        """All steps succeed -> completed."""
        saga = SagaWorkflow()
        steps = [("a", "undo_a"), ("b", "undo_b")]
        result = saga.execute(steps)
        self.assertEqual(result, "completed")
        self.assertEqual(saga.steps_completed, ["a", "b"])
        self.assertEqual(saga.compensations_run, [])

    def test_failure_triggers_compensation(self):
        """Failure at step N compensates steps N-1..0 in reverse."""
        saga = SagaWorkflow()
        steps = [
            ("place_order", "cancel_order"),
            ("charge_payment", "refund_payment"),
            ("assign_driver", "unassign_driver"),
        ]
        result = saga.execute(steps, fail_at=2)
        self.assertEqual(result, "compensated")
        self.assertEqual(saga.steps_completed, ["place_order", "charge_payment"])
        self.assertEqual(
            saga.compensations_run,
            ["undo_charge_payment", "undo_place_order"],
        )

    def test_failure_at_first_step(self):
        """Failure at step 0 -> no compensations needed."""
        saga = SagaWorkflow()
        result = saga.execute([("a", "undo_a")], fail_at=0)
        self.assertEqual(result, "compensated")
        self.assertEqual(saga.steps_completed, [])
        self.assertEqual(saga.compensations_run, [])


if __name__ == "__main__":
    unittest.main()
