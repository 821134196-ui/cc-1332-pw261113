"""Receipt ordering and crash-window scenarios, driven by the CLI across processes.

These complement the in-process tests: they replay the same situations through
separate OS processes so the file-level guarantees (WAL, write-ahead rows,
--clock-ms) are exercised as a replacement terminal would exercise them.
"""
import json
import os
import subprocess
import sys
import unittest

from ._base import LedgerCase

CLI = [sys.executable, "-m", "ops_handoff.cli"]
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestCliScenarios(LedgerCase):
    def cli(self, *args, code=None):
        env = {**os.environ, "PYTHONPATH": ROOT}
        p = subprocess.run(CLI + list(args), cwd=self.dir, capture_output=True,
                           text=True, env=env, timeout=60)
        if code is not None:
            self.assertEqual(p.returncode, code, p.stderr)
        return p

    def test_full_cli_session(self):
        db = os.path.join(self.dir, "cli.db")
        ex = os.path.join(self.dir, "cli-exec.db")
        self.cli("init", "--db", db, "--executor", ex, code=0)
        self.cli("executor", "--db", db, "--executor", ex, "host", "h1", code=0)
        self.cli("executor", "--db", db, "--executor", ex, "host", "h2", code=0)
        plan = json.dumps([{"command": "reload", "host": "h1"},
                           {"command": "reload", "host": "h2"}])
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "submit", "--batch", "edge", "--mode", "host",
                 "--plan-json", plan, code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "executor", "plan", "--attempt", "edge#000", "--json",
                 json.dumps({"lose_effective": True, "latency_ms": 100}), code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "claim", "--batch", "edge", "--limit", "1", code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "run", "--attempt", "edge#000", code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "run", "--attempt", "edge#000", code=4)  # never re-sends
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "executor", "advance", "--ms", "200", code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "sync", code=0)
        v = self.cli("--db", db, "--executor", ex, "--terminal", "A",
                     "verify", "--attempt", "edge#000", code=0)
        self.assertEqual(json.loads(v.stdout)["status"], "EFFECTIVE")
        stats = self.cli("--db", db, "--executor", ex, "executor", "stats")
        self.assertEqual(json.loads(stats.stdout)["effects"], 1)

    def test_handoff_subcommand_verifies_then_runs(self):
        db = os.path.join(self.dir, "h.db")
        ex = os.path.join(self.dir, "he.db")
        self.cli("init", "--db", db, "--executor", ex, code=0)
        self.cli("executor", "--db", db, "--executor", ex, "host", "h1", code=0)
        plan = json.dumps([{"command": "restart", "host": "h1"}])
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "submit", "--batch", "ho", "--plan-json", plan, code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "executor", "plan", "--attempt", "ho#000", "--json",
                 json.dumps({"lose_effective": True}), code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "claim", "--batch", "ho", code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "run", "--attempt", "ho#000", code=0)
        # A stops working; its 10s lease expires (B's lease is also 10s).
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "executor", "advance", "--ms", "11000", code=0)
        h = self.cli("--db", db, "--executor", ex, "--terminal", "B",
                     "--clock-ms", "1800000000000", "handoff", "--batch", "ho")
        self.assertEqual(h.returncode, 0, h.stderr)
        out = json.loads(h.stdout)
        self.assertEqual([x["id"] for x in out["plan"]["verify"]], ["ho#000"])
        self.assertEqual(out["plan"]["executable"], [])
        # B verifies; it must never execute the same command.
        bv = self.cli("--db", db, "--executor", ex, "--terminal", "B",
                      "verify", "--attempt", "ho#000")
        self.assertEqual(json.loads(bv.stdout)["status"], "EFFECTIVE")
        br = self.cli("--db", db, "--executor", ex, "--terminal", "B",
                      "run", "--attempt", "ho#000")
        self.assertEqual(br.returncode, 3)
        self.assertEqual(json.loads(br.stdout)["error"], "bad_state")

    def test_requeue_is_explicit_and_audited(self):
        db = os.path.join(self.dir, "q.db")
        ex = os.path.join(self.dir, "qe.db")
        self.cli("init", "--db", db, "--executor", ex, code=0)
        self.cli("executor", "--db", db, "--executor", ex, "host", "h1", code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "submit", "--batch", "q", "--plan-json",
                 json.dumps([{"command": "x", "host": "h1"}]), code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "claim", "--batch", "q", code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "executor", "plan", "--attempt", "q#000", "--json",
                 json.dumps({"lose_all": True, "start_delay_ms": 1}), code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "run", "--attempt", "q#000", code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "executor", "advance", "--ms", "600", code=0)
        # Unconfirmed: resend refused.
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "run", "--attempt", "q#000", code=4)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "requeue", "--attempt", "q#000", "--reason", "proven no effect",
                 code=0)
        self.cli("--db", db, "--executor", ex, "--terminal", "A",
                 "run", "--attempt", "q#000", code=0)
        evs = json.loads(self.cli("--db", db, "--executor", ex, "--terminal", "A",
                                  "status", "--events", "q#000").stdout)["events"]
        kinds = [e["kind"] for e in evs]
        self.assertIn("requeued", kinds)
        self.assertIn("dispatch_intent", kinds)


if __name__ == "__main__":
    unittest.main()
