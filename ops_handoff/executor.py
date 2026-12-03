"""A local, file-backed fake executor used to rehearse handoffs.

It is deliberately *not* a queue.  Each dispatch carries a caller-supplied
``execution_id`` so retries of the same intent are deduplicated, while two
terminals inventing two ids really do apply the command twice.  Receipts carry
an intrinsic sequence number but their delivery order is configurable, which is
how we reproduce out-of-order logs and lost/late receipts.

Effects are committed independently of receipts: dropping the EFFECTIVE receipt
does not drop the effect.  That asymmetry is the whole reason verification
exists.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS hosts (
    name TEXT PRIMARY KEY,
    reachable INTEGER NOT NULL DEFAULT 1,
    maintenance INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS executions (
    id            TEXT PRIMARY KEY,
    attempt_id    TEXT NOT NULL,
    run_id        TEXT NOT NULL,
    host          TEXT NOT NULL,
    command       TEXT NOT NULL,
    accepted_at   REAL NOT NULL,
    start_at      REAL NOT NULL,
    complete_at   REAL NOT NULL,
    started       INTEGER NOT NULL DEFAULT 0,
    effect_applied INTEGER NOT NULL DEFAULT 0,
    finished      INTEGER NOT NULL DEFAULT 0,
    aborted       INTEGER NOT NULL DEFAULT 0,
    cancel_at     REAL,
    cancel_acked  INTEGER NOT NULL DEFAULT 0,
    fail          INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS effects (
    execution_id TEXT PRIMARY KEY,
    host         TEXT NOT NULL,
    command      TEXT NOT NULL,
    applied_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS scheduled (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id TEXT NOT NULL,
    attempt_id   TEXT NOT NULL,
    seq          INTEGER NOT NULL,
    status       TEXT NOT NULL,
    kind         TEXT NOT NULL DEFAULT 'execution',
    payload      TEXT NOT NULL DEFAULT '',
    due_at       REAL NOT NULL,
    emitted      INTEGER NOT NULL DEFAULT 0,
    emit_at      REAL,
    delivery     INTEGER NOT NULL DEFAULT 0,
    UNIQUE(execution_id, seq, status)
);
CREATE TABLE IF NOT EXISTS delivered (
    delivery   INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    seq        INTEGER NOT NULL,
    status     TEXT NOT NULL,
    kind       TEXT NOT NULL DEFAULT 'execution',
    payload    TEXT NOT NULL DEFAULT '',
    logged_at  REAL NOT NULL,
    delivered_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS plans (
    attempt_id TEXT PRIMARY KEY,
    plan       TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

# Default per-dispatch behaviour, all times in milliseconds.
DEFAULT_PLAN = {
    "start_delay_ms": 10,
    "latency_ms": 250,
    "receipt_delay_ms": 0,
    "partial": False,
    "lose_effective": False,       # effect happens, EFFECTIVE receipt never emitted
    "lose_all": False,
    "reorder": 0,                  # ms by which low-sequence receipts are delayed
    "cancel_outcome": "abort",     # "abort" if cancel lands before start, otherwise
                                   # a late effect is still allowed for "late"
    "fail": False,
}


class FakeExecutor:
    def __init__(self, path: str, clock=None):
        self.path = path
        # ``clock`` lets a simulation share one timeline with the ledger; without
        # it the executor uses wall time plus the durable offset set by advance().
        self.clock = clock
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._ensure()

    def _conn(self) -> sqlite3.Connection:
        c = sqlite3.connect(self.path, timeout=30, isolation_level=None, check_same_thread=False)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=FULL")
        c.execute("PRAGMA busy_timeout=30000")
        return c

    def now(self) -> float:
        if self.clock is not None:
            return self.clock()
        return time.time() + self._offset()

    def advance(self, ms: float) -> float:
        """Move the simulated executor clock forward; due receipts are emitted
        lazily by the next call to now()/tick()."""
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT value FROM meta WHERE key='clock_offset'").fetchone()
            offset = float(row["value"]) if row else 0.0
            offset += ms / 1000.0
            c.execute(
                "INSERT INTO meta(key, value) VALUES('clock_offset', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(offset),)
            )
            c.execute("COMMIT")
        finally:
            c.close()
        return offset

    def _offset(self) -> float:
        c = self._conn()
        try:
            row = c.execute("SELECT value FROM meta WHERE key='clock_offset'").fetchone()
        finally:
            c.close()
        return float(row["value"]) if row else 0.0


    def _ensure(self) -> None:
        c = self._conn()
        try:
            c.executescript(SCHEMA)
        finally:
            c.close()

    # --- control ---------------------------------------------------------
    def plan_attempt(self, attempt_id: str, **plan) -> dict:
        merged = {**DEFAULT_PLAN, **plan}
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            c.execute(
                "INSERT INTO plans(attempt_id, plan) VALUES(?, ?) "
                "ON CONFLICT(attempt_id) DO UPDATE SET plan=excluded.plan",
                (attempt_id, json.dumps(merged)),
            )
            c.execute("COMMIT")
        finally:
            c.close()
        return merged

    def set_host(self, host: str, reachable: bool = True, maintenance: bool = False) -> None:
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            c.execute(
                "INSERT INTO hosts(name, reachable, maintenance) VALUES(?,?,?) "
                "ON CONFLICT(name) DO UPDATE SET reachable=excluded.reachable, "
                "maintenance=excluded.maintenance",
                (host, int(reachable), int(maintenance)),
            )
            c.execute("COMMIT")
        finally:
            c.close()

    def preconditions(self, host: str) -> dict:
        c = self._conn()
        try:
            row = c.execute("SELECT * FROM hosts WHERE name=?", (host,)).fetchone()
        finally:
            c.close()
        if row is None:
            return {"host_known": False, "host_reachable": False, "not_maintenance": False}
        return {
            "host_known": True,
            "host_reachable": bool(row["reachable"]),
            "not_maintenance": not bool(row["maintenance"]),
        }

    # --- dispatch --------------------------------------------------------
    def dispatch(self, execution_id: str, attempt_id: str, run_id: str,
                 host: str, command: str, at: float | None = None) -> dict:
        now = self.now() if at is None else at
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            existing = c.execute(
                "SELECT * FROM executions WHERE id=?", (execution_id,)
            ).fetchone()
            if existing:
                c.execute("COMMIT")
                return {"execution_id": execution_id, "duplicate": True,
                        "accepted": True, "already_known": True}
            plan_row = c.execute(
                "SELECT plan FROM plans WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            plan = {**DEFAULT_PLAN, **json.loads(plan_row["plan"])} if plan_row else dict(DEFAULT_PLAN)
            start_at = now + plan["start_delay_ms"] / 1000.0
            complete_at = start_at + plan["latency_ms"] / 1000.0
            c.execute(
                "INSERT INTO executions(id, attempt_id, run_id, host, command, accepted_at,"
                " start_at, complete_at, fail) VALUES(?,?,?,?,?,?,?,?,?)",
                (execution_id, attempt_id, run_id, host, command, now,
                 start_at, complete_at, int(bool(plan["fail"]) )),
            )
            sched = []

            def add(seq: int, status: str, due: float, kind: str = "execution", payload: str = ""):
                sched.append((execution_id, attempt_id, seq, status, kind, payload, due))

            if plan["lose_all"]:
                pass
            else:
                started_due = start_at
                effective_due = complete_at + plan["receipt_delay_ms"] / 1000.0
                if plan["reorder"]:
                    started_due += plan["reorder"] / 1000.0
                add(1, "STARTED", started_due)
                if plan["partial"]:
                    p_due = start_at + plan["latency_ms"] / 2000.0
                    if plan["reorder"]:
                        p_due += plan["reorder"] / 1000.0
                    add(2, "PARTIAL", p_due, payload="50%")
                if not plan["lose_effective"]:
                    add(3, "FAILED" if plan["fail"] else "EFFECTIVE", effective_due,
                        payload="" if not plan["fail"] else "executor error")
            for row in sched:
                c.execute(
                    "INSERT OR IGNORE INTO scheduled(execution_id, attempt_id, seq, status,"
                    " kind, payload, due_at) VALUES(?,?,?,?,?,?,?)",
                    row,
                )
            c.execute("COMMIT")
        finally:
            c.close()
        return {"execution_id": execution_id, "duplicate": False, "accepted": True}

    # --- cancellation ----------------------------------------------------
    def cancel(self, execution_id: str, at: float | None = None,
               reason: str = "") -> dict:
        now = self.now() if at is None else at
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
            if row is None:
                # Nothing was ever accepted; a cancel is trivially safe but must
                # still produce a receipt so the ledger can settle it.
                c.execute(
                    "INSERT OR IGNORE INTO scheduled(execution_id, attempt_id, seq, status,"
                    " kind, payload, due_at) VALUES(?,?,?,?,?,?,?)",
                    (execution_id, "unknown", 99, "CANCEL_ACK", "cancel", "", now),
                )
                c.execute("COMMIT")
                return {"execution_id": execution_id, "known": False, "aborted": True}
            # Cancel is authoritative only if the command has not begun.  A run
            # that started already may still commit its effect after a cancel.
            started_any = bool(row["started"]) or now >= row["start_at"]
            aborted = 0 if started_any else 1
            c.execute(
                "UPDATE executions SET cancel_at=?, aborted=?, cancel_acked=1 WHERE id=?",
                (now, aborted, execution_id),
            )
            c.execute(
                "INSERT OR IGNORE INTO scheduled(execution_id, attempt_id, seq, status,"
                " kind, payload, due_at) VALUES(?,?,?,?,?,?,?)",
                (execution_id, row["attempt_id"], 90, "CANCEL_ACK", "cancel",
                 "aborted" if aborted else "cancel acknowledged; effect may already exist",
                 now),
            )
            c.execute("COMMIT")
        finally:
            c.close()
        return {"execution_id": execution_id, "known": True, "aborted": bool(aborted)}

    # --- time ------------------------------------------------------------
    def tick(self, at: float | None = None) -> int:
        """Advance the simulated clock; emit every receipt that is due.

        Starting a run and committing its effect are separated from *scheduling*
        receipts, so a slow clock cannot leave the effects table and the emitted
        receipts disagreeing: both are derived from the same execution row in the
        same transaction.
        """
        now = self.now() if at is None else at
        emitted = 0
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            rows = c.execute("SELECT * FROM executions").fetchall()
            for row in rows:
                if row["aborted"]:
                    # An aborted execution emits nothing; drop any receipts that
                    # were scheduled before the cancel landed.
                    c.execute(
                        "UPDATE scheduled SET emitted=1, emit_at=? WHERE execution_id=?"
                        " AND emitted=0 AND kind='execution'", (now, row["id"])
                    )
                    continue
                if not row["started"] and now >= row["start_at"]:
                    c.execute("UPDATE executions SET started=1 WHERE id=?", (row["id"],))
                if not row["finished"] and now >= row["complete_at"]:
                    if not row["fail"]:
                        c.execute(
                            "INSERT OR IGNORE INTO effects(execution_id, host, command,"
                            " applied_at) VALUES(?,?,?,?)",
                            (row["id"], row["host"], row["command"], row["complete_at"]),
                        )
                        c.execute("UPDATE executions SET effect_applied=1 WHERE id=?",
                                  (row["id"],))
                    c.execute("UPDATE executions SET finished=1 WHERE id=?", (row["id"],))
                if row["cancel_acked"] and not row["aborted"]:
                    # Whatever receipts already left must still be delivered, but
                    # a lost EFFECTIVE is a *probe* case, not a generate-now case.
                    pass
            due = c.execute(
                "SELECT * FROM scheduled WHERE emitted=0 AND due_at<=? ORDER BY due_at, id",
                (now,),
            ).fetchall()
            for s in due:
                c.execute(
                    "INSERT INTO delivered(execution_id, attempt_id, seq, status, kind,"
                    " payload, logged_at, delivered_at) VALUES(?,?,?,?,?,?,?,?)",
                    (s["execution_id"], s["attempt_id"], s["seq"], s["status"],
                     s["kind"], s["payload"], s["due_at"], now),
                )
                c.execute("UPDATE scheduled SET emitted=1, emit_at=? WHERE id=?",
                          (now, s["id"]))
                emitted += 1
            c.execute("COMMIT")
        finally:
            c.close()
        return emitted

    # --- observation -----------------------------------------------------
    def deliveries(self, after_delivery: int = 0) -> list[dict]:
        c = self._conn()
        try:
            rows = c.execute(
                "SELECT * FROM delivered WHERE delivery>? ORDER BY delivery", (after_delivery,)
            ).fetchall()
        finally:
            c.close()
        return [dict(r) for r in rows]

    def probe_attempt(self, attempt_id: str, execution_ids: list[str] | None = None) -> dict:
        """Report everything the executor knows about an attempt.

        ``execution_ids`` are the ids the ledger *believes* it sent.  A probe
        without them cannot distinguish "never sent" from "ledger lost the id",
        so the ledger always passes the ids from its run history.
        """
        execution_ids = list(execution_ids or [])
        c = self._conn()
        try:
            if execution_ids:
                marks = ",".join("?" for _ in execution_ids)
                # Trust ids, not the attempt tag: an attempt may have several runs
                # and the executor may have been handed an id by another terminal.
                execs = c.execute(
                    f"SELECT * FROM executions WHERE id IN ({marks})", execution_ids
                ).fetchall()
                eff = c.execute(
                    f"SELECT * FROM effects WHERE execution_id IN ({marks})", execution_ids
                ).fetchall()
            else:
                execs = c.execute(
                    "SELECT * FROM executions WHERE attempt_id=?", (attempt_id,)
                ).fetchall()
                eff = c.execute(
                    "SELECT * FROM effects WHERE execution_id IN "
                    "(SELECT id FROM executions WHERE attempt_id=?)", (attempt_id,)
                ).fetchall()
        finally:
            c.close()
        latest = None
        if execs:
            latest = max(execs, key=lambda e: e["accepted_at"])
        return {
            "attempt_id": attempt_id,
            "executions": [dict(e) for e in execs],
            "known_ids": bool(execs) if execution_ids else True,
            "effects": [dict(e) for e in eff],
            "effect_count": len(eff),
            "latest": dict(latest) if latest else None,
        }

    def key_effects(self, host: str, command: str) -> int:
        c = self._conn()
        try:
            return c.execute(
                "SELECT COUNT(*) FROM effects WHERE host=? AND command=?", (host, command)
            ).fetchone()[0]
        finally:
            c.close()

    def stats(self) -> dict:
        c = self._conn()
        try:
            return {
                "executions": c.execute("SELECT COUNT(*) FROM executions").fetchone()[0],
                "effects": c.execute("SELECT COUNT(*) FROM effects").fetchone()[0],
                "receipts_delivered": c.execute("SELECT COUNT(*) FROM delivered").fetchone()[0],
            }
        finally:
            c.close()
