"""Read-only receipt log ingestion.

The executor writes receipts with an intrinsic ``seq`` but a configurable
delivery order.  The ledger ingests them in *delivery* order (a shared cursor),
and decides per attempt whether a receipt is allowed to move the lifecycle
state.  Monotonicity is enforced on ``(execution_id, seq)`` — never on arrival
time — so a reordered delivery cannot regress a decided attempt.  Anything that
is internally contradictory is recorded as a blocking anomaly instead of
guessed at.
"""
from __future__ import annotations

from typing import Iterable

from . import db, state

# Higher is more final.  A receipt may only move a lifecycle state forward.
RANK = {
    state.REQUESTED: 0,
    state.NOT_EXECUTED: 0,
    state.INFLIGHT: 1,
    state.PARTIAL: 2,
    state.CANCELLED_UNSETTLED: 2,
    state.UNKNOWN: 2,
    state.EFFECTIVE: 3,
    state.FAILED: 3,
    state.CANCELLED_SETTLED: 3,
}

RECEIPT_RANK = {"STARTED": 1, "PARTIAL": 2, "EFFECTIVE": 3, "FAILED": 3,
                "CANCEL_ACK": 3}


def _event(c, at, kind, attempt_id=None, terminal=None, old=None, new=None,
           detail="") -> None:
    c.execute(
        "INSERT INTO events(at, kind, attempt_id, terminal, from_status, to_status, detail)"
        " VALUES(?,?,?,?,?,?,?)",
        (at, kind, attempt_id, terminal, old, new, detail),
    )


def _anomaly(c, at, attempt_id, kind, detail, blocking=True) -> None:
    c.execute(
        "INSERT INTO anomalies(at, attempt_id, kind, detail, blocking) VALUES(?,?,?,?,?)",
        (at, attempt_id, kind, detail, int(blocking)),
    )


def _apply_receipt(c, attempt, receipt, at: str, terminal, seq_floor: int):
    """Move one attempt's status according to a single receipt.

    Returns (changed, note).  Never steals ownership; it only records knowledge.
    """
    old = attempt["status"]
    new = old
    note = ""
    rstatus = receipt["status"]
    if rstatus == "STARTED":
        if old == state.REQUESTED:
            new = state.INFLIGHT
            note = "started receipt for a run the ledger had not marked sent"
        elif old == state.NOT_EXECUTED:
            new = state.INFLIGHT
            note = "started receipt contradicts verified-not-executed"
            _anomaly(c, at, attempt["id"], "contradiction",
                     "executor reports STARTED after probe said NOT_EXECUTED")
    elif rstatus == "PARTIAL":
        if old in (state.REQUESTED, state.NOT_EXECUTED):
            new = state.PARTIAL
            note = "partial receipt for an allegedly unsent attempt"
            _anomaly(c, at, attempt["id"], "misattributed",
                     f"partial receipt arrived in {old}")
        elif old == state.INFLIGHT:
            new = state.PARTIAL
    elif rstatus == "EFFECTIVE":
        if old in (state.FAILED, state.CANCELLED_SETTLED):
            note = f"late EFFECTIVE after {old}"
            _anomaly(c, at, attempt["id"], "late_effect",
                     f"received {rstatus} while {old}; effect wins over earlier conclusion")
        new = state.EFFECTIVE
    elif rstatus == "FAILED":
        if old in (state.EFFECTIVE, state.CANCELLED_SETTLED):
            note = f"late FAILED after {old}"
            _anomaly(c, at, attempt["id"], "late_failure",
                     f"received FAILED while {old}; keeping first confirmed result")
            return False, note
        new = state.FAILED
    elif rstatus == "CANCEL_ACK":
        if old == state.CANCELLED_UNSETTLED:
            aborted = "aborted" in (receipt["payload"] or "")
            new = state.CANCELLED_SETTLED if aborted else state.CANCELLED_UNSETTLED
            if not aborted:
                note = "cancel acknowledged but effect may already exist; verify"
        elif old in (state.REQUESTED, state.NOT_EXECUTED):
            # Cancelled before anything was sent: settle immediately.
            new = state.CANCELLED_SETTLED
    else:
        _anomaly(c, at, attempt["id"], "unknown_receipt", f"status {rstatus}")

    if new != old:
        state.check_transition(old, new)
        c.execute(
            "UPDATE attempts SET status=?, updated_at=?, revision=revision+1,"
            " confirm_seq=MAX(confirm_seq, ?) WHERE id=?",
            (new, at, seq_floor, attempt["id"]),
        )
        _event(c, at, "receipt", attempt["id"], terminal, old, new,
               f"{rstatus} via {receipt['execution_id']}: {receipt['payload'] or ''}"
               + (f" ({note})" if note else ""))
        return True, note
    return False, note


def ingest(ledger, receipts: Iterable[dict], at: str, terminal=None) -> dict:
    """Apply a batch of executor receipts to the ledger, in delivery order."""
    applied = 0
    ignored = 0
    notes: list[str] = []
    anomalies = 0
    conn = ledger._conn()
    with db.write_txn(conn) as c:
        for r in receipts:
            attempt = c.execute(
                "SELECT * FROM attempts WHERE id=?", (r["attempt_id"],)
            ).fetchone()
            cursor = c.execute(
                "SELECT MAX(seq) AS m FROM receipts WHERE attempt_id=? AND execution_id=?",
                (r["attempt_id"], r["execution_id"]),
            ).fetchone()
            floor = cursor["m"] if cursor and cursor["m"] is not None else -1
            if r["seq"] <= floor:
                # Already applied or superseded by something later.
                c.execute(
                    "INSERT OR IGNORE INTO receipts(attempt_id, execution_id, seq, status,"
                    " kind, payload, arrived_at, applied)"
                    " VALUES(?,?,?,?,?,?,?,0)",
                    (r["attempt_id"], r["execution_id"], r["seq"], r["status"],
                     r["kind"], r["payload"], at),
                )
                ignored += 1
                _event(c, at, "stale_receipt", r["attempt_id"], terminal, None, None,
                       f"seq {r['seq']} <= {floor} for {r['execution_id']} (late delivery)")
                continue
            c.execute(
                "INSERT OR IGNORE INTO receipts(attempt_id, execution_id, seq, status,"
                " kind, payload, arrived_at, applied) VALUES(?,?,?,?,?,?,?,0)",
                (r["attempt_id"], r["execution_id"], r["seq"], r["status"],
                 r["kind"], r["payload"], at),
            )
            if attempt is None:
                _anomaly(c, at, r["attempt_id"], "orphan_receipt",
                         f"receipt {r['status']} for unknown attempt")
                anomalies += 1
                ignored += 1
                continue
            changed, note = _apply_receipt(c, attempt, r, at, terminal, r["seq"])
            c.execute(
                "UPDATE receipts SET applied=? WHERE attempt_id=? AND execution_id=? AND seq=?",
                (int(changed), r["attempt_id"], r["execution_id"], r["seq"]),
            )
            if note:
                notes.append(f"{attempt['id']}: {note}")
            applied += int(changed)
            if changed:
                _event(c, at, "receipt_applied", attempt["id"], terminal, None, None,
                       f"{r['status']} seq {r['seq']}")
        conn  # tx commits
    return {"applied": applied, "ignored": ignored, "anomalies": anomalies,
            "notes": notes}
