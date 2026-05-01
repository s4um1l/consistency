"""Simulation: CRDTs auto-resolve conflicts across FoodDash DCs.

Concurrent edits to inventory, menu items, and counters. All CRDTs
converge to the same state regardless of merge order.

Run:
    uv run python -m chapters.ch04_crdts.sim_crdt_merge
"""

from __future__ import annotations

import asyncio

from chapters.ch04_crdts.g_counter import GCounter
from chapters.ch04_crdts.pn_counter import PNCounter
from chapters.ch04_crdts.or_set import ORSet
from chapters.ch04_crdts.lww_register import LWWRegister


def demo_g_counter():
    print("\n" + "=" * 60)
    print("  G-Counter: Total Orders Per Restaurant")
    print("=" * 60)

    nodes = ["mumbai", "singapore", "frankfurt"]
    counters = {nid: GCounter(nid, nodes) for nid in nodes}

    # each DC processes orders independently
    counters["mumbai"].increment(5)
    counters["singapore"].increment(3)
    counters["frankfurt"].increment(2)

    print(f"\n  Before merge:")
    for nid, c in counters.items():
        print(f"    [{nid}] local view = {c.value()}, state = {c.counts}")

    # merge all pairs
    for nid in nodes:
        for other in nodes:
            if nid != other:
                counters[nid].merge(counters[other])

    print(f"\n  After merge:")
    for nid, c in counters.items():
        print(f"    [{nid}] total = {c.value()}, state = {c.counts}")

    assert all(c.value() == 10 for c in counters.values())
    print("\n  All nodes agree: 10 total orders!")


def demo_pn_counter():
    print("\n" + "=" * 60)
    print("  PN-Counter: Inventory (Add & Consume)")
    print("=" * 60)

    nodes = ["mumbai", "singapore", "frankfurt"]
    counters = {nid: PNCounter(nid, nodes) for nid in nodes}

    # mumbai adds 20 items
    counters["mumbai"].increment(20)
    # singapore sells 5
    counters["singapore"].decrement(5)
    # frankfurt sells 3
    counters["frankfurt"].decrement(3)

    print(f"\n  Before merge:")
    for nid, c in counters.items():
        print(f"    [{nid}] local view = {c.value()}")

    for nid in nodes:
        for other in nodes:
            if nid != other:
                counters[nid].merge(counters[other])

    print(f"\n  After merge:")
    for nid, c in counters.items():
        print(f"    [{nid}] inventory = {c.value()}")

    assert all(c.value() == 12 for c in counters.values())
    print("\n  All nodes agree: 12 items in stock!")


def demo_or_set():
    print("\n" + "=" * 60)
    print("  OR-Set: Active Menu Items")
    print("=" * 60)

    sets = {
        "mumbai": ORSet("mumbai"),
        "singapore": ORSet("singapore"),
    }

    # both add items
    sets["mumbai"].add("Butter Chicken")
    sets["mumbai"].add("Biryani")
    sets["singapore"].add("Laksa")
    sets["singapore"].add("Biryani")  # same item added on both

    print(f"\n  Before any merge:")
    for nid, s in sets.items():
        print(f"    [{nid}] menu = {s.elements()}")

    # concurrent: mumbai removes Biryani, singapore adds it
    sets["mumbai"].remove("Biryani")
    # singapore already has Biryani with a different tag

    print(f"\n  Mumbai removes Biryani, Singapore still has it:")
    for nid, s in sets.items():
        print(f"    [{nid}] menu = {s.elements()}")

    # merge
    m_copy = ORSet("mumbai_copy")
    m_copy._elements = {k: set(v) for k, v in sets["mumbai"]._elements.items()}
    m_copy._tombstones = set(sets["mumbai"]._tombstones)

    sets["mumbai"].merge(sets["singapore"])
    sets["singapore"].merge(m_copy)

    print(f"\n  After merge:")
    for nid, s in sets.items():
        print(f"    [{nid}] menu = {s.elements()}")

    # Biryani should still be present (Singapore's add wins over Mumbai's remove)
    assert sets["mumbai"].contains("Biryani"), "Biryani should survive (add wins)"
    print("\n  Biryani survives! Add-wins semantics: Singapore's add tag")
    print("  wasn't observed by Mumbai's remove, so it persists.")


def demo_lww_register():
    print("\n" + "=" * 60)
    print("  LWW-Register: Order Status")
    print("=" * 60)

    regs = {
        "mumbai": LWWRegister("mumbai"),
        "singapore": LWWRegister("singapore"),
    }

    # concurrent updates
    regs["mumbai"].set("cancelled", timestamp=100.5)
    regs["singapore"].set("dispatched", timestamp=100.8)

    print(f"\n  Before merge:")
    for nid, r in regs.items():
        print(f"    [{nid}] status = {r.get()!r} (ts={r.timestamp})")

    regs["mumbai"].merge(regs["singapore"])
    regs["singapore"].merge(regs["mumbai"])

    print(f"\n  After merge:")
    for nid, r in regs.items():
        print(f"    [{nid}] status = {r.get()!r} (ts={r.timestamp})")

    assert all(r.get() == "dispatched" for r in regs.values())
    print("\n  Both agree: 'dispatched' (higher timestamp wins)")
    print("  Note: LWW is still lossy — 'cancelled' is gone.")
    print("  Use LWW only when last-touch-wins is the right semantic.")


async def main():
    print("=" * 60)
    print("Ch04: CRDTs — Conflict-Free Replicated Data Types")
    print("=" * 60)
    print("\nData structures that mathematically guarantee convergence.")
    print("No coordination, no conflicts, no data loss* (*for most CRDTs).")

    demo_g_counter()
    demo_pn_counter()
    demo_or_set()
    demo_lww_register()

    print("\n" + "=" * 60)
    print("  Summary")
    print("=" * 60)
    print("  CRDTs guarantee convergence by construction:")
    print("  - merge is commutative: merge(A,B) = merge(B,A)")
    print("  - merge is associative: merge(A,merge(B,C)) = merge(merge(A,B),C)")
    print("  - merge is idempotent: merge(A,A) = A")
    print("\n  But not everything fits CRDT semantics.")
    print("  When you need exactly-once operations (payment processing,")
    print("  leader designation), you need CONSENSUS → Chapters 05-07")


if __name__ == "__main__":
    asyncio.run(main())
