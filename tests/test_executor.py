"""Fault-injection tests for the executor itself and the probe logic it feeds.

The executor is the thing that decides which scenarios are even possible, so it
gets its own tests: effects must commit independently of receipts, reordered
delivery must not reorder *application*, and a cancel must only win before the
run starts.
"""
import unittest

from ops_handoff import state
from ops_handoff.executor import FakeExecutor

from ._base import LedgerCase


class TestExecutor(LedgerCase):
    def test_effect_commits_when_receipt_is_lost(self):
        self.executor.plan_attempt("a1", lose_effective=True)
        self.executor.dispatch("x1", "a1", "1", "h1", "cmd", at=self.clock.t)
        self.clock.advance(400)
        self.executor.tick()
        self.assertEqual(self.executor.key_effects("h1", "cmd"), 1)
        # Only STARTED survives; the EFFECTIVE receipt was dropped but the
        # effect still landed.
        delivered = [d["status"] for d in self.executor.deliveries()]
        self.assertEqual(delivered, ["STARTED"],
                         "lose_effective: the effect must exist without a receipt")
        probe = self.executor.probe_attempt("a1", ["x1"])
        self.assertEqual(probe["effect_count"], 1)

    def test_duplicate_execution_id_is_deduplicated(self):
        self.executor.dispatch("x1", "a1", "1", "h1", "cmd", at=self.clock.t)
        res = self.executor.dispatch("x1", "a1", "1", "h1", "cmd", at=self.clock.t)
        self.assertTrue(res["duplicate"])
        self.clock.advance(400)
        self.executor.tick()
        self.assertEqual(self.executor.key_effects("h1", "cmd"), 1)

    def test_two_ids_apply_twice(self):
        """The hazard the ledger exists to prevent — the executor really does it."""
        self.executor.dispatch("x1", "a1", "1", "h1", "cmd", at=self.clock.t)
        self.executor.dispatch("x2", "a1", "2", "h1", "cmd", at=self.clock.t)
        self.clock.advance(400)
        self.executor.tick()
        self.assertEqual(self.executor.key_effects("h1", "cmd"), 2)

    def test_cancel_before_start_aborts_and_emits_nothing(self):
        ex = self.executor
        ex.plan_attempt("a1", start_delay_ms=500, latency_ms=100)
        r = ex.dispatch("x1", "a1", "1", "h1", "cmd", at=self.clock.t)
        res = ex.cancel("x1", at=self.clock.t)
        self.assertTrue(res["aborted"])
        self.clock.advance(2000)
        ex.tick()
        self.assertEqual(ex.key_effects("h1", "cmd"), 0)
        statuses = [d["status"] for d in ex.deliveries()]
        self.assertEqual(statuses, ["CANCEL_ACK"])

    def test_cancel_after_start_lets_effect_land(self):
        ex = self.executor
        ex.plan_attempt("a1", start_delay_ms=100, latency_ms=300, lose_effective=True)
        ex.dispatch("x1", "a1", "1", "h1", "cmd", at=self.clock.t)
        self.clock.advance(150)  # started
        res = ex.cancel("x1", at=self.clock.t)
        self.assertFalse(res["aborted"])
        self.clock.advance(500)
        ex.tick()
        self.assertEqual(ex.key_effects("h1", "cmd"), 1,
                         "a running command's effect is not cancelled by an ack")

    def test_reorder_delays_low_sequences_but_keeps_log_times(self):
        ex = self.executor
        ex.plan_attempt("a1", start_delay_ms=10, latency_ms=20, reorder=500)
        ex.dispatch("x1", "a1", "1", "h1", "cmd", at=self.clock.t)
        self.clock.advance(100)
        ex.tick()
        first = ex.deliveries()
        self.assertEqual([d["status"] for d in first], ["EFFECTIVE"])
        self.clock.advance(600)
        ex.tick()
        rest = ex.deliveries(after_delivery=first[-1]["delivery"])
        self.assertEqual([d["status"] for d in rest], ["STARTED"])
        # logged_at is intrinsic (start_at + reorder), not the delivery time.
        self.assertAlmostEqual(rest[0]["logged_at"], 1_800_000_000.51, places=6)
        self.assertAlmostEqual(rest[0]["delivered_at"], self.clock.t, places=6)

    def test_probe_unknown_id_is_reported_not_guessed(self):
        self.executor.set_host("h1")
        probe = self.executor.probe_attempt("a1", ["never-sent"])
        self.assertFalse(probe["known_ids"])
        self.assertEqual(probe["effect_count"], 0)
        self.assertEqual(probe["executions"], [])


if __name__ == "__main__":
    unittest.main()
