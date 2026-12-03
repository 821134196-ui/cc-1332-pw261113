"""The handoff ledger: batch intake, claims, dispatch, verify, cancel, drain.

Two ownership granularities exist because the real trade-off is recovery
latency vs contention:

* ``batch`` mode — one lease covers every command in the batch.  A terminal
  crash costs the whole batch a wait for the lease to expire before anyone else
  can proceed, and only one terminal can make progress at a time.
* ``host`` mode — every command owns a per-host unit (one command per host in
  this model, which is what a serial deploy is).  A crash only delays that
  unit; other hosts keep draining.

Either way, the rule that protects the deployment is not the lock: it is that a
command whose dispatch may have reached the executor is *verify-only* forever
until a probe resolves it.
"""
from __future__ import annotations

import time
import uuid

from . import db, state
from .receipts import _apply_receipt, _anomaly, _event, ingest


class Ledger:
    def __init__(self, path: str, executor, terminal: str, lease_ms: int = 15_000,
                 clock=None):
        self.path = path
        self.executor = executor
        self.terminal = terminal
        self.lease_ms = lease_ms
        self.clock = clock or (lambda: time.time())
        db.init_db(path)
        self._conn_ = None

    # --- plumbing -----------------------------------------------------
    def _conn(self):
        if self._conn_ is None:
            self._conn_ = db.connect(self.path)
            self._conn_.execute("BEGIN IMMEDIATE")
            self._conn_.execute("ROLLBACK")  # warm the WAL writer path
            self._conn_.execute(
                "INSERT OR IGNORE INTO terminals(name, pid, started_at, last_seen)"
                " VALUES(?,?,?,?)",
                (self.terminal, _pid(), db.now(), db.now()),
            )
        return self._conn_

    def _ts(self) -> str:
        t = self.clock()
        return db.now(t)

    def _now(self) -> float:
        return self.clock()

    def _touch(self, c) -> None:
        c.execute("UPDATE terminals SET last_seen=? WHERE name=?",
                  (db.now(self._now()), self.terminal))

    def _lease_until(self) -> str:
        return db.now(self._now() + self.lease_ms / 1000.0)

    def _event(self, c, kind, attempt_id=None, old=None, new=None, detail="") -> None:
        c.execute(
            "INSERT INTO events(at, kind, attempt_id, terminal, from_status, to_status,"
            " detail) VALUES(?,?,?,?,?,?,?)",
            (db.now(self._now()), kind, attempt_id, self.terminal, old, new, detail),
        )

    # --- intake -------------------------------------------------------
    def create_batch(self, name: str, rows: list[dict], mode: str = "batch") -> dict:
        if mode not in ("batch", "host"):
            raise state.StateError(f"unknown handoff mode {mode!r}")
        conn = self._conn()
        with db.write_txn(conn) as c:
            existing = c.execute("SELECT * FROM batches WHERE name=?", (name,)).fetchone()
            if existing:
                if existing["mode"] != mode:
                    raise state.StateError(
                        f"batch {name!r} already exists in {existing['mode']} mode"
                    )
                return {"batch": name, "units": self._unit_names(c, name),
                        "existing": True}
            c.execute("INSERT INTO batches(name, mode, lease_ms, created_at) VALUES(?,?,?,?)",
                      (name, mode, self.lease_ms, db.now(self._now())))
            units = {}
            for order, row in enumerate(rows):
                attempt_id = f"{name}#{order:03d}"
                host = row.get("host") or ""
                unit_id = f"{name}:{host}" if mode == "host" else f"{name}:batch"
                allowed = row.get("requires_host", host not in ("", "*"))
                c.execute(
                    "INSERT INTO attempts(id, batch, command, host, cwd, notes, order_no,"
                    " status, created_at, updated_at, unit_id) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (attempt_id, name, row["command"], host, row.get("cwd", ""),
                     row.get("notes", ""), order, state.REQUESTED,
                     db.now(self._now()), db.now(self._now()), unit_id),
                )
                if unit_id not in units:
                    units[unit_id] = {
                        "unit_id": unit_id,
                        "batch": name,
                        "host": host if mode == "host" else None,
                        "kind": "host" if mode == "host" else "batch",
                        "attempt_ids": [],
                    }
                    c.execute(
                        "INSERT INTO units(id, batch, host, kind) VALUES(?,?,?,?)",
                        (unit_id, name, units[unit_id]["host"], units[unit_id]["kind"]),
                    )
                units[unit_id]["attempt_ids"].append(attempt_id)
                c.execute(
                    "UPDATE attempts SET requires_host=? WHERE id=?",
                    (int(bool(allowed)), attempt_id),
                )
            self._event(c, "batch_created", None, None, None,
                        f"{name} mode={mode} commands={len(rows)}")
            return {"batch": name, "units": list(units.values()), "existing": False}

    def _unit_names(self, c, batch):
        return [dict(r) for r in c.execute(
            "SELECT * FROM units WHERE batch=? ORDER BY id", (batch,)).fetchall()]

    # --- inspection -----------------------------------------------------
    def show(self, batch: str | None = None) -> list[dict]:
        conn = self._conn()
        sql = ("SELECT a.*, r.execution_id AS last_execution_id FROM attempts a"
               " LEFT JOIN runs r ON r.attempt_id=a.id"
               " AND r.attempt_no=(SELECT MAX(attempt_no) FROM runs WHERE attempt_id=a.id)")
        if batch:
            sql += " WHERE a.batch=?"
        sql += " ORDER BY a.batch, a.order_no"
        rows = conn.execute(sql, (batch,) if batch else ()).fetchall()
        return [{
            "id": r["id"], "batch": r["batch"], "host": r["host"],
            "command": r["command"], "order": r["order_no"],
            "status": r["status"], "owner": r["owner"],
            "last_execution_id": r["last_execution_id"],
            "unit": r["unit_id"], "updated_at": r["updated_at"],
        } for r in rows]

    def units(self, batch: str | None = None) -> list[dict]:
        conn = self._conn()
        sql = "SELECT * FROM units"
        if batch:
            sql += " WHERE batch=?"
        sql += " ORDER BY id"
        return [dict(r) for r in conn.execute(sql, (batch,) if batch else ()).fetchall()]

    def events(self, attempt_id: str | None = None, limit: int = 200) -> list[dict]:
        conn = self._conn()
        sql = "SELECT * FROM events"
        if attempt_id:
            sql += " WHERE attempt_id=?"
        sql += " ORDER BY id DESC LIMIT ?"
        return [dict(r) for r in conn.execute(sql, (attempt_id, limit) if attempt_id
                                               else (limit,)).fetchall()]

    def anomalies(self, unresolved_only: bool = True) -> list[dict]:
        conn = self._conn()
        sql = "SELECT * FROM anomalies"
        if unresolved_only:
            sql += " WHERE resolved=0"
        sql += " ORDER BY id"
        return [dict(r) for r in conn.execute(sql).fetchall()]

    def resume_plan(self, batch: str, terminal: str | None = None) -> dict:
        """What a new terminal must do, split into executable vs verify-only."""
        term = terminal or self.terminal
        rows = self.show(batch)
        me = self.units(batch)
        out = {"terminal": term, "batch": batch, "executable": [], "verify": [],
               "done": [], "blocked": [], "units_owned": [], "units_elsewhere": []}
        for u in me:
            holder = u["owner"]
            entry = {"unit_id": u["id"], "host": u["host"], "owner": holder,
                     "lease_until": u["lease_until"],
                     "live": bool(holder and holder != term and u["lease_until"]
                                  and db.parse(u["lease_until"]) > self._now())}
            (out["units_owned"] if holder == term else out["units_elsewhere"]).append(entry)
        for r in rows:
            item = {"id": r["id"], "status": r["status"], "host": r["host"]}
            if r["status"] in state.EXECUTABLE:
                out["executable"].append(item)
            elif r["status"] in state.VERIFY_ONLY:
                out["verify"].append(item)
            elif r["status"] == state.FAILED:
                out["blocked"].append(item)
            else:
                out["done"].append(item)
        out["ready"] = not out["verify"] and bool(out["executable"] or out["done"])
        return out

    # --- claiming -------------------------------------------------------
    def _claim_unit(self, c, unit: dict, force: bool) -> None:
        now = self._now()
        lease = db.now(now + self.lease_ms / 1000.0)
        c.execute(
            "UPDATE units SET owner=?, claimed_at=?, lease_until=?, revision=revision+1"
            " WHERE id=?",
            (self.terminal, db.now(now), lease, unit["id"]),
        )
        c.execute(
            "UPDATE attempts SET owner=?, claimed_at=?, lease_until=?,"
            " revision=revision+1 WHERE unit_id=?",
            (self.terminal, db.now(now), lease, unit["id"]),
        )

    def claim(self, batch: str, force: bool = False, limit: int | None = None,
              fresh: bool = False) -> dict:
        """Take ownership of units in a batch.

        ``batch`` mode has a single unit covering every command, so ``limit``
        is irrelevant.  ``host`` mode claims up to ``limit`` available host
        units (default: all) — a terminal that will work one host at a time
        passes ``limit=1`` so a crashed peer cannot strand the whole fleet.

        A unit is available if it is unowned or its lease expired.  ``force``
        steals a live lease and freezes the old owner's unconfirmed commands as
        ``UNKNOWN`` so the new owner must verify them.  ``fresh`` skip units this
        terminal already owns, which is what "claim one more host" means during a
        rolling deploy.
        """
        conn = self._conn()
        with db.write_txn(conn) as c:
            self._touch(c)
            b = c.execute("SELECT * FROM batches WHERE name=?", (batch,)).fetchone()
            if b is None:
                raise state.StateError(f"batch {batch!r} does not exist")
            units = self._unit_names(c, batch)
            claimed, skipped = [], []
            if limit is None:
                limit = len(units)
            taken = 0
            # Deterministic order: unit ids are host-sorted, so claiming one at a
            # time must follow deployment order, not lexical host order (web10
            # must not jump ahead of web2).
            order = {a["id"]: a["order_no"] for a in c.execute(
                "SELECT id, order_no FROM attempts WHERE batch=?", (batch,)).fetchall()}
            units = sorted(units, key=lambda u: min(order.get(a, 1 << 30)
                                                    for a in _unit_attempt_ids(c, u["id"])))
            for u in units:
                if taken >= limit:
                    break
                holder = u["owner"]
                # ISO-8601 UTC strings with a fixed format compare lexically.
                live = (holder is not None and holder != self.terminal
                        and u["lease_until"] is not None
                        and db.parse(u["lease_until"]) > self._now())
                if holder == self.terminal:
                    if fresh:
                        continue
                    # Re-claim (idempotent) extends the lease.
                    self._claim_unit(c, u, force)
                    claimed.append({"unit_id": u["id"], "renewed": True})
                    taken += 1
                    continue
                if live and not force:
                    skipped.append({"unit_id": u["id"], "holder": holder,
                                    "lease_until": u["lease_until"]})
                    continue
                if live and force:
                    self._event(c, "force_steal", None, None, None,
                                f"stole {u['id']} from {holder} (lease live)")
                    # Close every open run of the stolen unit so the new owner
                    # knows it must verify rather than trust the old terminal.
                    old = c.execute(
                        "SELECT * FROM attempts WHERE unit_id=? AND owner=?",
                        (u["id"], holder),
                    ).fetchall()
                    for a in old:
                        if a["status"] in state.VERIFY_ONLY | {state.REQUESTED}:
                            if a["status"] == state.REQUESTED:
                                continue  # nothing sent, new owner may execute
                            c.execute(
                                "UPDATE attempts SET status=?, updated_at=?"
                                " WHERE id=? AND status=?",
                                (state.UNKNOWN, db.now(self._now()), a["id"], a["status"]),
                            )
                            self._event(c, "orphaned_by_steal", a["id"], a["status"],
                                        state.UNKNOWN,
                                        f"stolen from {holder}; must verify")
                elif holder is not None:
                    self._event(c, "takeover", None, None, None,
                                f"took {u['id']} from crashed {holder} (lease expired)")
                self._claim_unit(c, u, force)
                claimed.append({"unit_id": u["id"], "renewed": False,
                                "from": holder})
                taken += 1
            if not claimed:
                raise state.OwnershipError(
                    "no unit available to claim", batch=batch,
                    skipped=skipped, holder=skipped[0]["holder"] if skipped else None,
                )
            self._event(c, "claimed", None, None, None,
                        f"{len(claimed)} unit(s) in {batch}")
            return {"batch": batch, "mode": b["mode"], "claimed": claimed,
                    "skipped": skipped,
                    "partial": bool(skipped and not force)}

    def heartbeat(self) -> dict:
        conn = self._conn()
        with db.write_txn(conn) as c:
            self._touch(c)
            lease = self._lease_until()
            rows = c.execute("SELECT id FROM units WHERE owner=?", (self.terminal,)).fetchall()
            for r in rows:
                c.execute("UPDATE units SET lease_until=?, revision=revision+1 WHERE id=?",
                          (lease, r["id"]))
            att = c.execute("SELECT id FROM attempts WHERE owner=?", (self.terminal,)).fetchall()
            for r in att:
                c.execute("UPDATE attempts SET lease_until=?, updated_at=? WHERE id=?",
                          (lease, db.now(self._now()), r["id"]))
            return {"units": len(rows), "attempts": len(att), "lease_until": lease}

    def requeue(self, attempt_id: str, note: str = "") -> dict:
        """Deliberately send a command whose previous attempt is inconclusive.

        Only legitimate when the operator has independent proof that no effect
        happened (for example a run that provably never reached the executor).
        The old run stays in history; the new dispatch gets a fresh id.
        """
        conn = self._conn()
        with db.write_txn(conn) as c:
            self._touch(c)
            a = self._attempt(c, attempt_id)
            self._assert_owner(c, a)
            if a["status"] not in state.VERIFY_ONLY:
                raise state.StateError(
                    f"{attempt_id} is {a['status']}; requeue is only for unresolved"
                    " attempts", attempt_id=attempt_id, status=a["status"])
            c.execute(
                "UPDATE attempts SET status=?, updated_at=?, revision=revision+1 WHERE id=?",
                (state.NOT_EXECUTED, db.now(self._now()), attempt_id))
            self._event(c, "requeued", attempt_id, a["status"], state.NOT_EXECUTED, note)
        return {"attempt_id": attempt_id, "status": state.NOT_EXECUTED,
                "note": "next execute() starts a fresh run"}

    # --- internals -----------------------------------------------------
    def _attempt(self, c, attempt_id: str):
        a = c.execute("SELECT * FROM attempts WHERE id=?", (attempt_id,)).fetchone()
        if a is None:
            raise state.StateError(f"unknown attempt {attempt_id!r}")
        return a

    def _assert_owner(self, c, a) -> None:
        unit = c.execute("SELECT * FROM units WHERE id=?", (a["unit_id"],)).fetchone()
        holder = unit["owner"] if unit else None
        if holder != self.terminal:
            live = (holder is not None and unit and unit["lease_until"]
                    and db.parse(unit["lease_until"]) > self._now())
            raise state.OwnershipError(
                f"terminal {self.terminal} does not own {a['unit_id']}"
                + (" (holder lease is live)" if live else " (claim expired)"),
                holder=holder, unit_id=a["unit_id"], lease_until=unit["lease_until"] if unit else None,
            )

    def _execution_ids(self, c, attempt_id: str) -> list[str]:
        return [r["execution_id"] for r in c.execute(
            "SELECT execution_id FROM runs WHERE attempt_id=? ORDER BY attempt_no",
            (attempt_id,)).fetchall()]

    def _preconditions(self, c, a) -> list[dict]:
        """Cheap executor-side facts checked immediately before a dispatch."""
        host = a["host"]
        if a["requires_host"] is None:
            # Column is nullable only for legacy rows; treat as required when a
            # concrete host is named.
            req = host not in ("", "*")
        else:
            req = bool(a["requires_host"])
        if not req or host in ("", "*"):
            return [{"name": "no_host_precondition", "met": True, "detail": "batch-wide"}]
        facts = self.executor.preconditions(host)
        out = []
        for name in ("host_known", "host_reachable", "not_maintenance"):
            met = bool(facts.get(name))
            out.append({"name": name, "met": met,
                        "detail": "" if met else f"{name} false on {host}"})
            c.execute(
                "INSERT INTO preconditions(attempt_id, name, met, detail, checked_at)"
                " VALUES(?,?,?,?,?) ON CONFLICT(attempt_id, name) DO UPDATE SET"
                " met=excluded.met, detail=excluded.detail, checked_at=excluded.checked_at",
                (a["id"], name, int(met), out[-1]["detail"], db.now(self._now())),
            )
        return out

    # --- dispatch ------------------------------------------------------
    def execute(self, attempt_id: str, at: float | None = None, force: bool = False,
                conflict_ok: bool = False) -> dict:
        conn = self._conn()
        with db.write_txn(conn) as c:
            self._touch(c)
            a = self._attempt(c, attempt_id)
            if not force:
                self._assert_owner(c, a)
            self._drain_locked(c)
            a = self._attempt(c, attempt_id)
            if conflict_ok:
                conflicts = c.execute(
                    "SELECT * FROM attempts WHERE batch=? AND host=? AND id<>?"
                    " AND status NOT IN (?,?,?)",
                    (a["batch"], a["host"], attempt_id, state.EFFECTIVE, state.FAILED,
                     state.CANCELLED_SETTLED)).fetchall()
                if conflicts:
                    raise state.StateError(
                        "another command for this host is unresolved; verify it first",
                        attempt_id=attempt_id, host=a["host"],
                        conflicts=[x["id"] for x in conflicts],
                    )
            if not state.executable(a["status"]):
                if state.requires_verification(a["status"]):
                    raise state.NeedsVerification(
                        f"{attempt_id} is {a['status']}: probe the executor before any"
                        " new dispatch", attempt_id=attempt_id, status=a["status"],
                        execution_ids=self._execution_ids(c, attempt_id),
                    )
                raise state.StateError(
                    f"{attempt_id} is {a['status']}; not executable",
                    attempt_id=attempt_id, status=a["status"],
                )
            pre = self._preconditions(c, a)
            failed = [p for p in pre if not p["met"]]
            if failed:
                self._event(c, "preconditions_failed", a["id"], a["status"], a["status"],
                            "; ".join(p["detail"] for p in failed))
                raise state.PreconditionsFailed(
                    f"{attempt_id} blocked by preconditions", attempt_id=attempt_id,
                    failed=failed,
                )
            run_no = c.execute("SELECT COUNT(*) FROM runs WHERE attempt_id=?",
                               (attempt_id,)).fetchone()[0] + 1
            execution_id = f"{attempt_id}/r{run_no}/{uuid.uuid4().hex[:8]}"
            sent_at = db.now(self._now())
            # Write-ahead: the run row exists before the executor is invoked, so
            # a crash between these two lines still yields a verifiable attempt.
            c.execute(
                "INSERT INTO runs(attempt_id, attempt_no, execution_id, sent_at, sent_by)"
                " VALUES(?,?,?,?,?)",
                (attempt_id, run_no, execution_id, sent_at, self.terminal),
            )
            self._event(c, "dispatch_intent", a["id"], a["status"], state.INFLIGHT,
                        f"run {run_no} execution_id={execution_id}")
            c.execute(
                "UPDATE attempts SET status=?, updated_at=?, revision=revision+1,"
                " lock_seq=lock_seq+1 WHERE id=?",
                (state.INFLIGHT, sent_at, attempt_id),
            )
            revision = c.execute("SELECT revision FROM attempts WHERE id=?",
                                 (attempt_id,)).fetchone()[0]
        # Outside the ledger transaction: talk to the executor, then record that
        # the send actually left this terminal.  If this process dies here, the
        # INFLIGHT + run row survive and the next terminal must verify.
        now_f = self._now() if at is None else at
        try:
            ack = self.executor.dispatch(execution_id, attempt_id, str(run_no), a["host"],
                                         a["command"], at=now_f)
        except Exception as exc:  # executor unreachable: outcome unknown
            with db.write_txn(conn) as c:
                c.execute("UPDATE attempts SET status=? WHERE id=? AND status=?",
                          (state.UNKNOWN, attempt_id, state.INFLIGHT))
                self._event(c, "dispatch_error", attempt_id, state.INFLIGHT, state.UNKNOWN,
                            repr(exc))
            raise state.ExecutorUnavailable(
                f"dispatch of {attempt_id} raised; outcome is UNKNOWN, verify first",
                attempt_id=attempt_id, execution_id=execution_id,
            ) from exc
        conn = self._conn()
        with db.write_txn(conn) as c:
            c.execute("UPDATE runs SET acked=1, ack_at=? WHERE execution_id=?",
                      (db.now(now_f), execution_id))
            self._event(c, "dispatched", attempt_id, state.INFLIGHT, state.INFLIGHT,
                        f"accepted={ack.get('accepted')} duplicate={ack.get('duplicate')}")
        return {"attempt_id": attempt_id, "execution_id": execution_id,
                "status": state.INFLIGHT, "run": run_no}

    # --- verification -------------------------------------------------
    def verify(self, attempt_id: str) -> dict:
        """Ask the executor what actually happened; never claim certainty we lack.

        Effects are the strongest evidence and are deduplicated by execution id.
        Receipt state is the second source.  A probe result is promoted to
        ``NOT_EXECUTED`` only when the ledger can prove the send never landed:
        a run row that was written ahead of the dispatch was never acknowledged,
        and the executor has no record of its id.
        """
        conn = self._conn()
        with db.write_txn(conn) as c:
            self._touch(c)
            a = self._attempt(c, attempt_id)
            self._assert_owner(c, a)
            self._drain_locked(c)  # absorb any receipts that already settle it
            a = self._attempt(c, attempt_id)
            old = a["status"]
            ids = self._execution_ids(c, attempt_id)
            runs = c.execute("SELECT * FROM runs WHERE attempt_id=? ORDER BY attempt_no",
                             (attempt_id,)).fetchall()
            last = c.execute(
                "SELECT * FROM receipts WHERE attempt_id=? ORDER BY arrived_at DESC,"
                " seq DESC LIMIT 1", (attempt_id,)).fetchone()
        # Let the executor settle any work that became due on its clock first;
        # probing before this would report "still running" for a finished run.
        now_f = self._now()
        self.executor.tick(at=now_f)
        probe = self.executor.probe_attempt(attempt_id, ids)
        conn = self._conn()
        with db.write_txn(conn) as c:
            outcome, detail = _decide_probe(old, probe, runs, last) if a["status"] == old \
                else (a["status"], "settled by receipts while verifying")
            if probe["effect_count"] > 1:
                c.execute(
                    "INSERT INTO anomalies(at, attempt_id, kind, detail, blocking)"
                    " VALUES(?,?,?,?,1)",
                    (db.now(now_f), attempt_id, "double_effect",
                     f"{probe['effect_count']} effects for one intent: {ids}"),
                )
            if outcome != old:
                state.check_transition(old, outcome)
                c.execute(
                    "UPDATE attempts SET status=?, updated_at=?, revision=revision+1"
                    " WHERE id=?", (outcome, db.now(now_f), attempt_id))
                self._event(c, "verified", attempt_id, old, outcome, detail)
            else:
                self._event(c, "verify_inconclusive", attempt_id, old, outcome, detail)
            c.execute(
                "INSERT INTO checks(at, attempt_id, terminal, outcome, detail)"
                " VALUES(?,?,?,?,?)",
                (db.now(now_f), attempt_id, self.terminal, outcome, detail))
        return {"attempt_id": attempt_id, "previous": old, "status": outcome,
                "detail": detail, "effect_count": probe["effect_count"],
                "execution_ids": ids, "changed": outcome != old}

    # --- cancel -----------------------------------------------------
    def cancel(self, attempt_id: str, note: str = "", every_run: bool = False) -> dict:
        conn = self._conn()
        with db.write_txn(conn) as c:
            self._touch(c)
            a = self._attempt(c, attempt_id)
            self._assert_owner(c, a)
            self._drain_locked(c)
            a = self._attempt(c, attempt_id)
            if a["status"] in state.TERMINAL:
                raise state.StateError(
                    f"{attempt_id} already {a['status']}; cannot cancel a decided command",
                    attempt_id=attempt_id, status=a["status"],
                )
            ids = self._execution_ids(c, attempt_id)
            if a["status"] == state.REQUESTED:
                # Nothing sent: cancel is locally provable.
                state.check_transition(a["status"], state.CANCELLED_SETTLED)
                c.execute("UPDATE attempts SET status=?, updated_at=? WHERE id=?",
                          (state.CANCELLED_SETTLED, db.now(self._now()), attempt_id))
                self._event(c, "cancel_local", attempt_id, a["status"],
                            state.CANCELLED_SETTLED, note or "not sent")
                return {"attempt_id": attempt_id, "status": state.CANCELLED_SETTLED,
                        "local": True}
            state.check_transition(a["status"], state.CANCELLED_UNSETTLED)
            c.execute("UPDATE attempts SET status=?, updated_at=? WHERE id=?",
                      (state.CANCELLED_UNSETTLED, db.now(self._now()), attempt_id))
            self._event(c, "cancel_requested", attempt_id, a["status"],
                        state.CANCELLED_UNSETTLED, note)
            runs = c.execute("SELECT * FROM runs WHERE attempt_id=? ORDER BY attempt_no",
                             (attempt_id,)).fetchall()
        res = {"aborted": True, "known": True, "execution_id": None}
        for run in runs:
            # Why every run: idempotency keys are per-send, so a command may have
            # more than one live execution if it was resent after a crash.
            res = self.executor.cancel(run["execution_id"], at=self._now())
        now_f = self._now()
        with db.write_txn(conn) as c:
            self._event(c, "cancel_acked", attempt_id, state.CANCELLED_UNSETTLED,
                        state.CANCELLED_UNSETTLED,
                        f"aborted={res['aborted']} known={res.get('known')}")
        # The CANCEL_ACK receipt arriving later is what settles it (or not).
        return {"attempt_id": attempt_id, "status": state.CANCELLED_UNSETTLED,
                "local": False, "aborted": res["aborted"],
                "execution_id": res.get("execution_id"),
                "note": "awaiting receipts; verify if no effect receipt settles it"}

    # --- receipts -----------------------------------------------------
    def sync(self, tick_ms: int | None = None, at: float | None = None) -> dict:
        """Advance the executor clock optionally, ingest new receipts in order."""
        if tick_ms is not None:
            self.executor.advance(tick_ms)
        now_f = at if at is not None else self._now()
        self.executor.tick(at=now_f)
        conn = self._conn()
        with db.write_txn(conn) as c:
            cursor = c.execute("SELECT delivery FROM receipt_cursor").fetchone()["delivery"]
        batch = self.executor.deliveries(cursor)
        result = {"fetched": len(batch), "applied": 0, "ignored": 0, "anomalies": 0,
                  "notes": []}
        if batch:
            result = ingest(self, batch, db.now(now_f), terminal=self.terminal)
            last = batch[-1]["delivery"]
            with db.write_txn(conn) as c:
                c.execute("UPDATE receipt_cursor SET delivery=?", (last,))
            result["fetched"] = len(batch)
        return result

    def _drain_locked(self, c) -> None:
        """Ingest receipts while already holding the writer lock.

        Sync normally opens its own transaction; here we avoid re-entering SQLite
        (which is not re-entrant) while state-changing calls are in progress.
        """
        cursor = c.execute("SELECT delivery FROM receipt_cursor").fetchone()["delivery"]
        batch = self.executor.deliveries(cursor)
        if not batch:
            return
        # Apply in place, reusing the receipt logic without a nested txn.
        for r in batch:
            attempt = c.execute("SELECT * FROM attempts WHERE id=?",
                                (r["attempt_id"],)).fetchone()
            prev = c.execute(
                "SELECT MAX(seq) AS m FROM receipts WHERE attempt_id=? AND execution_id=?",
                (r["attempt_id"], r["execution_id"]),
            ).fetchone()
            floor = prev["m"] if prev and prev["m"] is not None else -1
            if r["seq"] <= floor:
                c.execute(
                    "INSERT OR IGNORE INTO receipts(attempt_id, execution_id, seq, status,"
                    " kind, payload, arrived_at, applied) VALUES(?,?,?,?,?,?,?,0)",
                    (r["attempt_id"], r["execution_id"], r["seq"], r["status"], r["kind"],
                     r["payload"], db.now(self._now())),
                )
                _event(c, db.now(self._now()), "stale_receipt", r["attempt_id"],
                       self.terminal, None, None,
                       f"seq {r['seq']} <= {floor} for {r['execution_id']}")
                continue
            c.execute(
                "INSERT OR IGNORE INTO receipts(attempt_id, execution_id, seq, status,"
                " kind, payload, arrived_at, applied) VALUES(?,?,?,?,?,?,?,0)",
                (r["attempt_id"], r["execution_id"], r["seq"], r["status"], r["kind"],
                 r["payload"], db.now(self._now())),
            )
            if attempt is None:
                _anomaly(c, db.now(self._now()), r["attempt_id"], "orphan_receipt",
                         f"{r['status']} for unknown attempt")
                continue
            changed, note = _apply_receipt(c, attempt, r, db.now(self._now()),
                                           self.terminal, r["seq"])
            c.execute("UPDATE receipts SET applied=? WHERE attempt_id=? AND execution_id=?"
                      " AND seq=?", (int(changed), r["attempt_id"], r["execution_id"],
                                     r["seq"]))
        c.execute("UPDATE receipt_cursor SET delivery=?", (batch[-1]["delivery"],))


def _unit_attempt_ids(c, unit_id: str) -> list[str]:
    return [r["id"] for r in c.execute(
        "SELECT id FROM attempts WHERE unit_id=?", (unit_id,)).fetchall()]


def _pid() -> int:
    import os
    return os.getpid()


def _decide_probe(old: str, probe: dict, runs, last) -> tuple[str, str]:
    if probe["effect_count"]:
        return (state.EFFECTIVE, f"{probe['effect_count']} effect(s) observed")
    if not runs:
        return (state.NOT_EXECUTED, "no dispatch has ever been attempted")
    if last is not None and last["status"] == "EFFECTIVE":
        return (state.EFFECTIVE, "EFFECTIVE receipt already recorded")
    if last is not None and last["status"] == "FAILED":
        return (state.FAILED, "FAILED receipt already recorded")
    if last is not None and last["status"] == "CANCEL_ACK":
        if "aborted" in (last["payload"] or ""):
            return (state.CANCELLED_SETTLED, "cancel landed before start; no effect")
        if old == state.CANCELLED_UNSETTLED:
            return (state.CANCELLED_UNSETTLED,
                    "cancel acknowledged as non-aborting; a late effect remains possible")
    if not probe["known_ids"]:
        if all(r["acked"] == 0 for r in runs):
            return (state.NOT_EXECUTED,
                    "executor has no record of unacked ids; dispatch provably never landed")
        return (state.UNKNOWN,
                "executor has no record of an acknowledged send; verify again before resend")
    finished = [e for e in probe["executions"] if _execution_finished(e)]
    pending = [e for e in probe["executions"] if e not in finished]
    if pending:
        return (state.UNKNOWN, "executor still has work in progress")
    if not finished:
        return (state.UNKNOWN, "executor has no state for a run we believe we sent")
    cancels = [e for e in finished if e.get("cancel_acked")]
    if cancels and all(e.get("aborted") for e in cancels):
        return (state.CANCELLED_SETTLED, "every run aborted before start")
    if any(e.get("cancel_acked") and not e.get("aborted") for e in finished):
        return (state.UNKNOWN,
                "a run ran through after a cancel acknowledgement; no receipt survived")
    return (state.UNKNOWN,
            "runs finished but no terminal receipt survived; inspect executor directly")


def _execution_finished(e: dict) -> bool:
    """True once the executor has no further work that could apply an effect."""
    if e.get("aborted"):
        return True
    if e.get("effect_applied"):
        return True
    return False
