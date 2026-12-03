"""Shared fixtures: a simulated clock and a ledger/executor pair per test."""
from __future__ import annotations

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ops_handoff.executor import FakeExecutor  # noqa: E402
from ops_handoff.ledger import Ledger  # noqa: E402

T0 = 1_800_000_000.0  # a fixed, round epoch so assertions can be exact


class SimClock:
    def __init__(self, t0: float = T0):
        self.t = t0

    def __call__(self) -> float:
        return self.t

    def advance(self, ms: float) -> float:
        self.t += ms / 1000.0
        return self.t


class LedgerCase(unittest.TestCase):
    lease_ms = 10_000

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name
        self.clock = SimClock()
        self.executor = FakeExecutor(os.path.join(self.dir, "executor.db"),
                                     clock=self.clock)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def make(self, terminal: str, lease_ms: int | None = None, clock=None) -> Ledger:
        return Ledger(
            os.path.join(self.dir, "ledger.db"),
            self.executor,
            terminal,
            lease_ms=self.lease_ms if lease_ms is None else lease_ms,
            clock=clock or self.clock,
        )

    def status(self, ledger: Ledger, attempt_id: str) -> str:
        row = ledger._conn().execute(
            "SELECT status FROM attempts WHERE id=?", (attempt_id,)
        ).fetchone()
        return row["status"]

    def events(self, ledger: Ledger, attempt_id: str) -> list[dict]:
        return list(reversed(ledger.events(attempt_id)))

    def tick(self, ledger: Ledger, ms: float = 0) -> dict:
        self.clock.advance(ms)
        return ledger.sync()

    def hosts(self, *names: str) -> None:
        for n in names:
            self.executor.set_host(n)
