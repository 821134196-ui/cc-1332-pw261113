"""Command lifecycle states and the guards that make them safe.

The central invariant: once a dispatch has possibly reached the executor, the
ledger may never start another attempt until the old attempt's effect has been
*verified*.  Re-dispatching an ambiguous command is how a deployment gets
applied twice.

Ownership (which terminal may act) is tracked separately from lifecycle state
(what is known about the effect), so a crashed terminal's claim can expire
without erasing evidence of an in-flight effect.
"""
from __future__ import annotations

REQUESTED = "REQUESTED"                      # queued, never dispatched
NOT_EXECUTED = "NOT_EXECUTED"                # probe proved no effect; safe to send
INFLIGHT = "INFLIGHT"                        # send attempted, outcome unknown
PARTIAL = "PARTIAL"                          # only a partial receipt arrived
EFFECTIVE = "EFFECTIVE"                      # effect confirmed
FAILED = "FAILED"                            # failure confirmed, no effect
CANCELLED_UNSETTLED = "CANCELLED_UNSETTLED"  # cancel asked while in flight
CANCELLED_SETTLED = "CANCELLED_SETTLED"      # cancel confirmed: no effect
UNKNOWN = "UNKNOWN"                          # verification inconclusive

ALL_STATES = {
    REQUESTED, NOT_EXECUTED, INFLIGHT, PARTIAL, EFFECTIVE, FAILED,
    CANCELLED_UNSETTLED, CANCELLED_SETTLED, UNKNOWN,
}

# States in which a new dispatch is allowed.  FAILED is deliberately absent:
# re-running a confirmed failure is a decision, not a retry of something pending.
EXECUTABLE = {REQUESTED, NOT_EXECUTED}

# States that may only be touched to ask the executor what really happened.
VERIFY_ONLY = {INFLIGHT, PARTIAL, CANCELLED_UNSETTLED, UNKNOWN}

# A result was confirmed.
TERMINAL = {EFFECTIVE, CANCELLED_SETTLED}

# Awaiting a decision from a human (retry or write-off).
NEEDS_DECISION = {FAILED}


class LedgerError(Exception):
    """Base class for refusal conditions; ``code`` is stable for scripts."""

    code = "ledger_error"

    def __init__(self, message: str, **context):
        super().__init__(message)
        self.context = context

    def as_dict(self) -> dict:
        return {"error": self.code, "message": str(self), **self.context}


class NeedsVerification(LedgerError):
    code = "needs_verification"


class OwnershipError(LedgerError):
    code = "not_owner"


class StateError(LedgerError):
    code = "bad_state"


class PreconditionsFailed(LedgerError):
    code = "preconditions_failed"


class ExecutorUnavailable(LedgerError):
    code = "executor_unavailable"


def executable(state: str) -> bool:
    return state in EXECUTABLE


def requires_verification(state: str) -> bool:
    return state in VERIFY_ONLY


def describe(state: str) -> str:
    return {
        REQUESTED: "已请求，未发送过执行",
        NOT_EXECUTED: "已查证未执行，可安全发送",
        INFLIGHT: "已发送，结果未确认",
        PARTIAL: "仅收到部分回执，结果未确认",
        EFFECTIVE: "已确认生效，禁止重跑",
        FAILED: "已确认失败，需显式决定是否重试",
        CANCELLED_UNSETTLED: "已请求取消，等待最终结果",
        CANCELLED_SETTLED: "取消已确认，无副作用",
        UNKNOWN: "查证无法定论，需再次查证",
    }.get(state, state)


def check_transition(old: str, new: str) -> None:
    """Reject regressions that would erase confirmed facts."""
    if new not in ALL_STATES:
        raise StateError(f"unknown state {new}")
    if old == new:
        return
    if old == EFFECTIVE and new != EFFECTIVE:
        raise StateError(f"refusing to move confirmed EFFECTIVE command to {new}")
    if old == CANCELLED_SETTLED and new != EFFECTIVE:
        # Only a late receipt proving a real effect may override a cancellation.
        raise StateError(f"refusing to move settled cancellation to {new}")
    if old == FAILED and new == CANCELLED_SETTLED:
        raise StateError("confirmed failure may not become a settled cancellation")
