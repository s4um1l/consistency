"""Tests for Chapter 04: CRDTs."""

from __future__ import annotations

import random
import unittest

from chapters.ch04_crdts.g_counter import GCounter
from chapters.ch04_crdts.pn_counter import PNCounter
from chapters.ch04_crdts.or_set import ORSet
from chapters.ch04_crdts.lww_register import LWWRegister


class TestGCounter(unittest.TestCase):
    def test_increment(self):
        gc = GCounter("a", ["a", "b"])
        gc.increment(3)
        self.assertEqual(gc.value(), 3)

    def test_merge_commutativity(self):
        a = GCounter("a", ["a", "b"])
        b = GCounter("b", ["a", "b"])
        a.increment(5)
        b.increment(3)

        ab = GCounter("a", ["a", "b"])
        ab.counts = dict(a.counts)
        ab.merge(b)

        ba = GCounter("b", ["a", "b"])
        ba.counts = dict(b.counts)
        ba.merge(a)

        self.assertEqual(ab.value(), ba.value())

    def test_merge_idempotency(self):
        a = GCounter("a", ["a", "b"])
        a.increment(5)
        b = GCounter("b", ["a", "b"])
        b.increment(3)

        a.merge(b)
        val_after_first = a.value()
        a.merge(b)
        self.assertEqual(a.value(), val_after_first)

    def test_merge_convergence(self):
        """All nodes converge to the same value after full merge."""
        nodes = ["a", "b", "c"]
        counters = {nid: GCounter(nid, nodes) for nid in nodes}
        counters["a"].increment(10)
        counters["b"].increment(20)
        counters["c"].increment(30)

        for nid in nodes:
            for other in nodes:
                if nid != other:
                    counters[nid].merge(counters[other])

        values = [c.value() for c in counters.values()]
        self.assertTrue(all(v == 60 for v in values))


class TestPNCounter(unittest.TestCase):
    def test_increment_and_decrement(self):
        pn = PNCounter("a", ["a"])
        pn.increment(10)
        pn.decrement(3)
        self.assertEqual(pn.value(), 7)

    def test_merge_convergence(self):
        nodes = ["a", "b"]
        counters = {nid: PNCounter(nid, nodes) for nid in nodes}
        counters["a"].increment(20)
        counters["b"].decrement(5)

        counters["a"].merge(counters["b"])
        counters["b"].merge(counters["a"])

        self.assertEqual(counters["a"].value(), 15)
        self.assertEqual(counters["b"].value(), 15)


class TestORSet(unittest.TestCase):
    def test_add_and_contains(self):
        s = ORSet("a")
        s.add("x")
        self.assertTrue(s.contains("x"))
        self.assertFalse(s.contains("y"))

    def test_remove(self):
        s = ORSet("a")
        s.add("x")
        s.remove("x")
        self.assertFalse(s.contains("x"))

    def test_add_wins_over_concurrent_remove(self):
        """If one node adds and another removes concurrently, add wins."""
        s1 = ORSet("node1")
        s2 = ORSet("node2")

        # both add "x"
        s1.add("x")
        s2.add("x")

        # s1 removes "x", s2 keeps it
        s1.remove("x")

        # merge
        s1.merge(s2)
        s2.merge(s1)

        # "x" should still exist (s2's add tag survived s1's remove)
        self.assertTrue(s1.contains("x"))
        self.assertTrue(s2.contains("x"))

    def test_elements(self):
        s = ORSet("a")
        s.add("x")
        s.add("y")
        s.add("z")
        s.remove("y")
        self.assertEqual(s.elements(), {"x", "z"})

    def test_merge_commutativity(self):
        s1 = ORSet("a")
        s2 = ORSet("b")
        s1.add("x")
        s1.add("y")
        s2.add("y")
        s2.add("z")

        # merge in both orders
        a = ORSet("copy_a")
        a._elements = {k: set(v) for k, v in s1._elements.items()}
        a._tombstones = set(s1._tombstones)
        a.merge(s2)

        b = ORSet("copy_b")
        b._elements = {k: set(v) for k, v in s2._elements.items()}
        b._tombstones = set(s2._tombstones)
        b.merge(s1)

        self.assertEqual(a.elements(), b.elements())


class TestLWWRegister(unittest.TestCase):
    def test_set_and_get(self):
        r = LWWRegister("a")
        r.set("hello", 1.0)
        self.assertEqual(r.get(), "hello")

    def test_higher_timestamp_wins(self):
        r = LWWRegister("a")
        r.set("old", 1.0)
        r.set("new", 2.0)
        self.assertEqual(r.get(), "new")

    def test_lower_timestamp_ignored(self):
        r = LWWRegister("a")
        r.set("new", 2.0)
        r.set("old", 1.0)
        self.assertEqual(r.get(), "new")

    def test_merge(self):
        a = LWWRegister("a")
        b = LWWRegister("b")
        a.set("from_a", 1.0)
        b.set("from_b", 2.0)

        a.merge(b)
        self.assertEqual(a.get(), "from_b")

    def test_merge_commutativity(self):
        a = LWWRegister("a")
        b = LWWRegister("b")
        a.set("A", 1.5)
        b.set("B", 2.5)

        a_copy = LWWRegister("a_copy")
        a_copy.set("A", 1.5)

        a.merge(b)
        b.merge(a_copy)

        self.assertEqual(a.get(), b.get())


class TestCRDTProperties(unittest.TestCase):
    """Randomized property tests for CRDT mathematical guarantees."""

    def test_g_counter_random_merge_order(self):
        """G-Counter converges regardless of merge order."""
        rng = random.Random(42)
        nodes = ["a", "b", "c", "d"]

        for _ in range(20):
            counters = {nid: GCounter(nid, nodes) for nid in nodes}
            for nid in nodes:
                counters[nid].increment(rng.randint(1, 100))

            # merge in random order
            order = list(nodes)
            rng.shuffle(order)
            for nid in order:
                for other in order:
                    if nid != other:
                        counters[nid].merge(counters[other])

            values = [c.value() for c in counters.values()]
            self.assertTrue(all(v == values[0] for v in values))


if __name__ == "__main__":
    unittest.main()
