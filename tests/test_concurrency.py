"""Concurrency: multiple terminals racing on the same ledger file.

These tests use real OS processes (``multiprocessing`` spawn) so that WAL locking,
crash recovery and the verifying-terminal path are exercised the way they will
be in production, not just as in-process calls.
"""
import json
import os
import subprocess
import sys
import textwrap
import unittest

from ops_handoff import state

from ._base import LedgerCase


WORKER = textwrap.dedent('''
    import json, sys
    from ops_handoff.executor import FakeExecutor
    from ops_handoff.ledger import Ledger
    from ops_handoff import state

    ledger, executor, terminal, batch, mode, clock_base = sys.argv[1:7]
    clock_base = float(clock_base) / 1000.0
    ex = FakeExecutor(executor)


    # The worker ledger reads the same durable executor offset, so a clock
    # advanced in one process is visible in another.
    def clk():
        return clock_base + ex._offset()

    L = Ledger(ledger, ex, terminal, lease_ms=10_000, clock=clk)
    out = {"terminal": terminal}
    try:
        claim = L.claim(batch, limit=(1 if mode == "one" else None))
        out["claim"] = claim
        out["attempts"] = [a["id"] for a in L.show(batch)]
        while True:
            runnable = [a for a in L.resume_plan(batch)["executable"]]
            if not runnable:
                break
            a = runnable[0]
            try:
                L.execute(a["id"])
                out.setdefault("executed", []).append(a["id"])
            except state.StateError:
                out.setdefault("refused", []).append(a["id"])
                break
            L.sync()
        L.sync()
        out["statuses"] = {a["id"]: a["status"] for a in L.show(batch)}
    except state.LedgerError as e:
        out["error"] = e.as_dict()
    print(json.dumps(out))
''')


class TestConcurrency(LedgerCase):
    def _worker(self, terminal, batch="b", mode="all", clock_base=1_800_000_000_000):
        proc = subprocess.run(
            [sys.executable, "-c", WORKER,
             os.path.join(self.dir, "ledger.db"), os.path.join(self.dir, "executor.db"),
             terminal, batch, mode, str(clock_base)],
            capture_output=True, text=True, cwd=os.path.dirname(os.path.dirname(__file__)),
            env={**os.environ, "PYTHONPATH": os.path.dirname(os.path.dirname(os.path.abspath(__file__)))},
            timeout=60,
        )
        if proc.returncode != 0:
            raise AssertionError(f"worker {terminal} failed:\n{proc.stderr}")
        return json.loads(proc.stdout.strip().splitlines()[-1])

    def _setup(self, n_hosts=4, mode="host"):
        for i in range(n_hosts):
            self.executor.set_host(f"h{i}")
        A = self.make("A")
        rows = [{"command": f"deploy {i}", "host": f"h{i}"} for i in range(n_hosts)]
        A.create_batch("b", rows, mode=mode)
        return rows

    def _popen(self, terminal, mode="all"):
        return subprocess.Popen(
            [sys.executable, "-c", WORKER,
             os.path.join(self.dir, "ledger.db"), os.path.join(self.dir, "executor.db"),
             terminal, "b", mode, "1800000000000"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            env={**os.environ,
                 "PYTHONPATH": os.path.dirname(os.path.dirname(os.path.abspath(__file__)))},
        )

    def test_two_terminals_cannot_both_execute_one_command(self):
        self._setup(4, mode="host")
        self.executor.plan_attempt("b#000", start_delay_ms=10, latency_ms=600,
                                   lose_effective=True)
        procs = [(t, self._popen(t, "one")) for t in ("X", "Y")]
        outs = []
        for t, p in procs:
            o, e = p.communicate(timeout=60)
            self.assertEqual(p.returncode, 0, e)
            outs.append(json.loads(o.strip().splitlines()[-1]))
        executed = [x for out in outs for x in out.get("executed", [])]
        self.assertEqual(len(executed), len(set(executed)),
                         "both terminals executed the same attempt")
        self.assertLessEqual(len(executed), 2, "two units is the maximum one-per-host claim")

    def test_serialised_writers_never_lose_or_duplicate_rows(self):
        self._setup(6, mode="host")
        procs = [(t, self._popen(t, "all")) for t in ("P1", "P2", "P3")]
        for t, p in procs:
            o, e = p.communicate(timeout=90)
            self.assertEqual(p.returncode, 0, e)
        L = self.make("check")
        rows = L.show("b")
        self.assertEqual(sorted(r["id"] for r in rows),
                         [f"b#{i:03d}" for i in range(6)])
        # Every command was dispatched exactly once.  Receipts may still be in
        # flight (the workers do not advance the executor clock), so INFLIGHT is
        # legitimate — what must never occur is a second dispatch of one attempt.
        for i in range(6):
            n = L._conn().execute("SELECT COUNT(*) FROM runs WHERE attempt_id=?",
                                  (f"b#{i:03d}",)).fetchone()[0]
            self.assertEqual(n, 1, f"b#{i:03d} dispatched {n} times")
        # Independent executor check: advance the shared clock past completion,
        # then every host must show exactly one effect — never two from two terminals.
        self.clock.advance(400)
        self.executor.tick()
        for i in range(6):
            self.assertEqual(self.executor.key_effects(f"h{i}", f"deploy {i}"), 1)


if __name__ == "__main__":
    unittest.main()
