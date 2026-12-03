"""Lifecycle correctness: the invariants that stop a deploy being applied twice."""
import unittest

from ops_handoff import state

from ._base import LedgerCase


class TestLifecycle(LedgerCase):
    def _batch(self, L, name="b", rows=None, mode="batch"):
        self.hosts("h1")
        rows = rows or [{"command": "echo hi", "host": "h1"}]
        L.create_batch(name, rows, mode=mode)
        L.claim(name)
        return name

    def test_requested_is_not_a_send(self):
        L = self.make("A")
        self._batch(L)
        self.assertEqual(self.status(L, "b#000"), state.REQUESTED)

    def test_effective_is_terminal_and_blocks_resend(self):
        L = self.make("A")
        self._batch(L)
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=20)
        L.execute("b#000")
        self.tick(L, 100)
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)
        with self.assertRaises(state.StateError):
            L.execute("b#000")
        with self.assertRaises(state.StateError):
            L.cancel("b#000")

    def test_partial_then_effective_keeps_one_effect(self):
        L = self.make("A")
        self._batch(L)
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=100,
                                   partial=True)
        L.execute("b#000")
        self.tick(L, 60)
        self.assertEqual(self.status(L, "b#000"), state.PARTIAL)
        with self.assertRaises(state.NeedsVerification):
            L.execute("b#000")
        self.tick(L, 100)
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)
        self.assertEqual(self.executor.key_effects("h1", "echo hi"), 1)

    def test_lost_effective_receipt_requires_probe(self):
        L = self.make("A")
        self._batch(L)
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=20,
                                   lose_effective=True)
        L.execute("b#000")
        self.tick(L, 200)
        self.assertEqual(self.status(L, "b#000"), state.INFLIGHT)
        with self.assertRaises(state.NeedsVerification) as ctx:
            L.execute("b#000")
        self.assertEqual(ctx.exception.context["execution_ids"],
                         L._execution_ids(L._conn(), "b#000"))
        res = L.verify("b#000")
        self.assertEqual(res["status"], state.EFFECTIVE)
        self.assertEqual(res["effect_count"], 1)
        self.assertEqual(self.executor.key_effects("h1", "echo hi"), 1)

    def test_crash_between_writeahead_and_dispatch_is_safe_to_resend(self):
        """The only case where a probe may return NOT_EXECUTED."""
        L = self.make("A")
        self._batch(L)
        conn = L._conn()
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO runs(attempt_id, attempt_no, execution_id, sent_at, sent_by, acked)"
            " VALUES('b#000', 1, 'phantom', 't', 'A', 0)")
        conn.execute("UPDATE attempts SET status=? WHERE id=?",
                     (state.INFLIGHT, "b#000"))
        conn.execute("COMMIT")
        res = L.verify("b#000")
        self.assertEqual(res["status"], state.NOT_EXECUTED)
        self.assertEqual(self.executor.key_effects("h1", "echo hi"), 0)
        L.execute("b#000")
        self.tick(L, 400)  # default start 10ms + latency 250ms
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)

    def test_acknowledged_id_missing_from_executor_is_not_safe(self):
        L = self.make("A")
        self._batch(L)
        conn = L._conn()
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO runs(attempt_id, attempt_no, execution_id, sent_at, sent_by, acked)"
            " VALUES('b#000', 1, 'lost', 't', 'A', 1)")
        conn.execute("UPDATE attempts SET status=? WHERE id=?",
                     (state.INFLIGHT, "b#000"))
        conn.execute("COMMIT")
        self.assertEqual(L.verify("b#000")["status"], state.UNKNOWN)
        with self.assertRaises(state.NeedsVerification):
            L.execute("b#000")

    def test_failed_is_not_retried_implicitly(self):
        L = self.make("A")
        self._batch(L)
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=20, fail=True)
        L.execute("b#000")
        self.tick(L, 100)
        self.assertEqual(self.status(L, "b#000"), state.FAILED)
        with self.assertRaises(state.StateError):
            L.execute("b#000")

    def test_preconditions_refuse_before_any_run_row(self):
        L = self.make("A")
        L.create_batch("b", [{"command": "echo hi", "host": "h1"}])  # h1 never registered
        L.claim("b")
        with self.assertRaises(state.PreconditionsFailed):
            L.execute("b#000")
        self.assertEqual(self.status(L, "b#000"), state.REQUESTED)
        runs = L._conn().execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        self.assertEqual(runs, 0, "no dispatch evidence may exist after a refusal")

    def test_double_effect_is_an_anomaly(self):
        L = self.make("A")
        self._batch(L)
        self.executor.plan_attempt("b#000", start_delay_ms=5, latency_ms=10)
        conn = L._conn()
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO runs(attempt_id, attempt_no, execution_id, sent_at, sent_by, acked)"
            " VALUES('b#000', 0, 'b#000/r0/pre', 't', 'A', 1)")
        conn.execute("COMMIT")
        self.executor.dispatch("b#000/r0/pre", "b#000", "0", "h1", "echo hi",
                               at=self.clock.t)
        L.execute("b#000")
        self.tick(L, 100)
        # Simulate a concurrent terminal having sent the same intent under a
        # different id before the ledger knew about it.
        self.executor.set_host("h1")
        probe = self.executor.probe_attempt(
            "b#000", ["b#000/r0/pre", *L._execution_ids(L._conn(), "b#000")])
        self.assertEqual(probe["effect_count"], 2)
        res = L.verify("b#000")
        self.assertEqual(res["status"], state.EFFECTIVE)
        anoms = L.anomalies(unresolved_only=False)
        self.assertTrue(any(a["kind"] == "double_effect" for a in anoms))
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)

    def test_late_failed_receipt_does_not_undo_effective(self):
        L = self.make("A")
        self._batch(L)
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=20,
                                   reorder=500)
        L.execute("b#000")
        # EFFECTIVE (seq 3) arrives first because STARTED is delayed.
        self.tick(L, 100)
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)
        self.tick(L, 600)
        self.assertEqual(self.status(L, "b#000"), state.EFFECTIVE)


if __name__ == "__main__":
    unittest.main()
