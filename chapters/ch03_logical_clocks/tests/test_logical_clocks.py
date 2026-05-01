"""Tests for Chapter 03: Logical Clocks."""

from __future__ import annotations

import unittest

from consistency.clock import LamportClock, Ordering, VectorClock


class TestLamportClock(unittest.TestCase):
    def test_tick_increments(self):
        lc = LamportClock()
        self.assertEqual(lc.tick(), 1)
        self.assertEqual(lc.tick(), 2)
        self.assertEqual(lc.tick(), 3)

    def test_receive_takes_max_plus_one(self):
        lc = LamportClock()
        lc.tick()  # 1
        lc.tick()  # 2
        result = lc.receive(10)
        self.assertEqual(result, 11)  # max(2, 10) + 1

    def test_receive_with_lower_remote(self):
        lc = LamportClock()
        lc.tick()  # 1
        lc.tick()  # 2
        lc.tick()  # 3
        result = lc.receive(1)
        self.assertEqual(result, 4)  # max(3, 1) + 1

    def test_causal_ordering(self):
        """If A sends to B, B's clock after receive > A's clock at send."""
        a = LamportClock()
        b = LamportClock()

        a_send_ts = a.tick()  # A does local event, then sends
        b_recv_ts = b.receive(a_send_ts)

        self.assertGreater(b_recv_ts, a_send_ts)


class TestVectorClock(unittest.TestCase):
    def test_tick_increments_own(self):
        vc = VectorClock("a", ["a", "b", "c"])
        result = vc.tick()
        self.assertEqual(result, {"a": 1, "b": 0, "c": 0})

    def test_send_returns_snapshot(self):
        vc = VectorClock("a", ["a", "b"])
        snap = vc.send()
        self.assertEqual(snap["a"], 1)

    def test_receive_merges(self):
        vc_a = VectorClock("a", ["a", "b"])
        vc_b = VectorClock("b", ["a", "b"])

        vc_a.tick()  # {a:1, b:0}
        vc_a.tick()  # {a:2, b:0}
        vc_b.tick()  # {a:0, b:1}

        snap_a = vc_a.snapshot()
        vc_b.receive(snap_a)  # merge: max(0,2)=2, max(1,0)=1, then b+1
        expected_b = {"a": 2, "b": 2}
        self.assertEqual(vc_b.snapshot(), expected_b)

    def test_compare_equal(self):
        a = {"x": 1, "y": 2}
        b = {"x": 1, "y": 2}
        self.assertEqual(VectorClock.compare(a, b), Ordering.EQUAL)

    def test_compare_before(self):
        a = {"x": 1, "y": 1}
        b = {"x": 2, "y": 2}
        self.assertEqual(VectorClock.compare(a, b), Ordering.BEFORE)

    def test_compare_after(self):
        a = {"x": 3, "y": 3}
        b = {"x": 1, "y": 2}
        self.assertEqual(VectorClock.compare(a, b), Ordering.AFTER)

    def test_compare_concurrent(self):
        a = {"x": 2, "y": 1}
        b = {"x": 1, "y": 2}
        self.assertEqual(VectorClock.compare(a, b), Ordering.CONCURRENT)

    def test_concurrent_writes_detected(self):
        """The FoodDash scenario: cancel vs accept are concurrent."""
        vc_mumbai = VectorClock("mumbai", ["mumbai", "singapore"])
        vc_singapore = VectorClock("singapore", ["mumbai", "singapore"])

        # Mumbai: place order
        vc_mumbai.tick()
        snap_m = vc_mumbai.send()

        # Singapore: receive order
        vc_singapore.receive(snap_m)

        # Now concurrent: Mumbai cancels, Singapore accepts
        cancel_vc = vc_mumbai.tick()
        accept_vc = vc_singapore.tick()

        result = VectorClock.compare(cancel_vc, accept_vc)
        self.assertEqual(result, Ordering.CONCURRENT)

    def test_causal_chain_detected(self):
        """A → B → C: A is before C."""
        vc_a = VectorClock("a", ["a", "b", "c"])
        vc_b = VectorClock("b", ["a", "b", "c"])
        vc_c = VectorClock("c", ["a", "b", "c"])

        snap_a = vc_a.send()
        vc_b.receive(snap_a)
        snap_b = vc_b.send()
        vc_c.receive(snap_b)

        result = VectorClock.compare(vc_a.snapshot(), vc_c.snapshot())
        self.assertEqual(result, Ordering.BEFORE)


if __name__ == "__main__":
    unittest.main()
