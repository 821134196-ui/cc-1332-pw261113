"""Cancellation, late receipts, out-of-order logs, and handoff safety."""
import unittest

from ops_handoff import state

from ._base import LedgerCase


class TestCancelAndHandoff(LedgerCase):
    def _ready(self, name="b"):
        self.hosts("h1", "h2")
        L = self.make("A")
        L.create_batch(name, [{"command": "echo hi", "host": "h1"}], mode="batch")
        L.claim(name)
        return L

    def test_cancel_before_start_is_settled(self):
        L = self._ready()
        self.executor.plan_attempt("b#000", start_delay_ms=500, latency_ms=100)
        L.execute("b#000")
        res = L.cancel("b#000")
        self.assertTrue(res["aborted"])
        self.tick(L, 800)
        self.assertEqual(self.status(L, "b#000"), state.CANCELLED_SETTLED)
        self.assertEqual(self.executor.key_effects("h1", "echo hi"), 0)

    def test_cancel_after_start_is_not_settled(self):
        """A cancel that loses the race must never be reported as clean."""
        L = self._ready()
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=500,
                                   lose_effective=True)
        L.execute("b#000")
        self.tick(L, 100)  # it has started
        res = L.cancel("b#000")
        self.assertFalse(res["aborted"])
        self.tick(L, 600)
        self.assertEqual(self.status(L, "b#000"), state.CANCELLED_UNSETTLED)
        v = L.verify("b#000")
        self.assertEqual(v["status"], state.EFFECTIVE,
                         "a late effect must beat the cancellation")
        self.assertEqual(self.executor.key_effects("h1", "echo hi"), 1)

    def test_requested_cancel_is_local_and_never_dispatched(self):
        L = self._ready()
        L.cancel("b#000")
        self.assertEqual(self.status(L, "b#000"), state.CANCELLED_SETTLED)
        runs = L._conn().execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        self.assertEqual(runs, 0)

    def test_out_of_order_receipts_cannot_regress_state(self):
        L = self._ready()
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=20,
                                   reorder=1000, partial=True)
        L.execute("b#000")
        self.tick(L, 120)  # seq 3 EFFECTIVE lands first; STARTED/PARTIAL delayed
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)
        self.tick(L, 1200)  # delayed seq 1 and 2 must be ignored
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)
        applied = L._conn().execute(
            "SELECT SUM(applied) FROM receipts").fetchone()[0]
        self.assertLessEqual(applied, 3)
        evs = L.events("b#000")
        self.assertTrue(any(e["kind"] == "stale_receipt" for e in evs))

    def test_handoff_verifies_before_executing(self):
        A = self._ready()
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=400,
                                   lose_effective=True)
        A.execute("b#000")
        self.clock.advance(11_000)  # past the lease; A "crashes" without syncing
        B = self.make("B")  # same simulated clock as A
        claim = B.claim("b")
        self.assertEqual(claim["claimed"][0]["from"], "A")
        plan = B.resume_plan("b")
        self.assertEqual([x["id"] for x in plan["verify"]], ["b#000"])
        self.assertEqual(plan["executable"], [])
        v = B.verify("b#000")
        self.assertEqual(v["status"], state.EFFECTIVE)
        with self.assertRaises(state.StateError):
            B.execute("b#000")
        self.assertEqual(self.executor.key_effects("h1", "echo hi"), 1)

    def test_handoff_of_never_sent_commands_is_runnable(self):
        A = self._ready()
        self.clock.advance(20_000)  # A crashed while idling
        B = self.make("B")
        B.claim("b")
        plan = B.resume_plan("b")
        self.assertEqual(plan["verify"], [])
        self.assertEqual([x["id"] for x in plan["executable"]], ["b#000"])
        B.execute("b#000")
        self.tick(B, 400)
        self.assertEqual(self.status(B, "b#000"), state.EFFECTIVE)

    def test_force_steal_freezes_the_old_owners_unconfirmed_commands(self):
        A = self._ready()
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=500,
                                   lose_effective=True)
        A.execute("b#000")
        B = self.make("B", clock=A.clock)
        B.claim("b", force=True)
        self.tick(B, 600)
        self.assertEqual(self.status(B, "b#000"), state.UNKNOWN)
        with self.assertRaises(state.NeedsVerification):
            B.execute("b#000")
        self.assertEqual(B.verify("b#000")["status"], state.EFFECTIVE)

    def test_non_owner_may_not_verify_or_execute(self):
        A = self._ready()
        B = self.make("B")
        with self.assertRaises(state.OwnershipError):
            B.execute("b#000")
        with self.assertRaises(state.OwnershipError):
            B.verify("b#000")
        with self.assertRaises(state.OwnershipError):
            B.cancel("b#000")

    def test_late_cancel_receipt_after_effect_stays_effective(self):
        L = self._ready()
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=500,
                                   lose_effective=True)
        L.execute("b#000")
        self.tick(L, 700)  # ran and committed; its receipt was lost
        L.cancel("b#000")
        L.sync()
        self.assertEqual(self.status(L, "b#000"), state.CANCELLED_UNSETTLED)
        self.assertEqual(L.verify("b#000")["status"], state.EFFECTIVE)


if __name__ == "__main__":
    unittest.main()
