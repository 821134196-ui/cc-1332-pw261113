#!/usr/bin/env python3
"""Benchmark: recovery speed of whole-batch locking vs per-host handoff.

One workload (N hosts, one command each) runs under both handoff granularities.
Terminal A dispatches a few commands then "crashes" (stops heartbeating and
never verifies).  Terminal B arrives at the same instant and tries to resume.

The metric is the simulated time until B can dispatch its first command **that A
had not already dispatched**.  B is never allowed to re-dispatch one of A's
commands: those stay verify-only until the executor settles their effect.  Both
modes share that rule, so the measured difference is lock granularity alone.

* ``batch`` mode — a single lease covers the whole batch.  Even commands A never
  touched are locked out until A's lease expires.
* ``host`` mode — a lease per host.  B immediately works the hosts A never
  touched; only the in-flight hosts wait for verification.

A realistic serial deploy is modelled: A works one host at a time in host mode
and holds the whole batch in batch mode.

Usage:
    python3 -m ops_handoff.bench [--hosts 12] [--crash-after 3]
                                 [--lease-ms 60000] [--latency-ms 120000]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile

from .executor import FakeExecutor
from .ledger import Ledger

SECOND = 1000
MINUTE = 60 * SECOND
T0 = 1_800_000_000.0


def _owned_units(ledger: Ledger) -> set[str]:
    return {u["id"] for u in ledger.units() if u["owner"] == ledger.terminal}


def _unit_of(ledger: Ledger, attempt_id: str) -> str:
    return ledger._conn().execute(
        "SELECT unit_id FROM attempts WHERE id=?", (attempt_id,)
    ).fetchone()["unit_id"]


def run(mode: str, hosts: int = 12, crash_after: int = 3,
        lease_ms: int = 60 * SECOND, latency_ms: int = 120 * SECOND,
        step_ms: int = SECOND) -> dict:
    sim_t = [T0]

    def clock() -> float:
        return sim_t[0]

    with tempfile.TemporaryDirectory() as d:
        ex = FakeExecutor(os.path.join(d, "exec.db"), clock=clock)
        for i in range(hosts):
            ex.set_host(f"web{i}")
        L = Ledger(os.path.join(d, "ledger.db"), ex, "A", lease_ms=lease_ms,
                   clock=clock)
        rows = [{"command": f"deploy {i}", "host": f"web{i}"} for i in range(hosts)]
        L.create_batch("deploy", rows, mode=mode)
        for i in range(hosts):
            ex.plan_attempt(f"deploy#{i:03d}", start_delay_ms=SECOND,
                            latency_ms=latency_ms, lose_effective=True)

        # A dispatches its commands back to back, claiming only the host it is
        # about to touch in host mode.  Claiming every host upfront would
        # recreate a batch lock and make the comparison meaningless.
        dispatched = 0
        for i in range(crash_after):
            try:
                if mode == "host":
                    # A claims only the host it is about to touch, as a serial
                    # deploy would.  Claiming all hosts upfront would recreate a
                    # batch lock and make the measurement meaningless.
                    L.claim("deploy", limit=1, fresh=True)
                else:
                    L.claim("deploy", limit=None)
                L.execute(f"deploy#{i:03d}")
                dispatched += 1
            except Exception:
                break
        a_dispatched = {f"deploy#{i:03d}" for i in range(dispatched)}

        B = Ledger(os.path.join(d, "ledger.db"), ex, "B", lease_ms=lease_ms,
                   clock=clock)
        # B tries to take over everything that is free, which is what "resume the
        # batch in a fresh terminal" means.
        claim_at_ms = None
        recovery_ms = None
        startable_at_recovery = 0
        waited = 0
        horizon = lease_ms + latency_ms + 2 * MINUTE
        while waited <= horizon and recovery_ms is None:
            try:
                claim = B.claim("deploy", limit=None)
                claim_at_ms = waited if claim_at_ms is None else claim_at_ms
            except Exception:
                claim = None
            if claim is not None:
                owned = _owned_units(B)
                # Verify A's unresolved commands in units B now owns.  This is the
                # safety gate: no execution until the effect is known.
                for item in B.resume_plan("deploy")["verify"]:
                    if _unit_of(B, item["id"]) in owned:
                        B.verify(item["id"])
                for item in B.resume_plan("deploy")["executable"]:
                    if item["id"] in a_dispatched:
                        continue
                    if _unit_of(B, item["id"]) not in owned:
                        continue
                    B.execute(item["id"])
                    startable_at_recovery += 1
                    if recovery_ms is None:
                        recovery_ms = waited
            if recovery_ms is not None:
                break
            sim_t[0] += step_ms / 1000.0
            ex.tick()
            waited += step_ms
            B.sync()

        for _ in range(int((latency_ms + 2 * MINUTE) / step_ms)):
            sim_t[0] += step_ms / 1000.0
            ex.tick()
        B.sync()
        final = B.resume_plan("deploy")
        effects = [ex.key_effects(f"web{i}", f"deploy {i}") for i in range(hosts)]
        b_runs = B._conn().execute(
            "SELECT attempt_id, COUNT(*) AS n FROM runs WHERE sent_by='B'"
            " GROUP BY attempt_id").fetchall()
        overlap = [r["attempt_id"] for r in b_runs if r["attempt_id"] in a_dispatched]
        return {
            "mode": mode,
            "hosts": hosts,
            "dispatched_by_A": dispatched,
            "dispatched_by_B": sum(r["n"] for r in b_runs),
            "re_dispatched_A_commands": overlap,
            "claim_available_ms": claim_at_ms,
            "recovery_ms": recovery_ms,
            "recovery_minutes": (round(recovery_ms / MINUTE, 2)
                                 if recovery_ms is not None else None),
            "new_commands_startable_at_recovery": startable_at_recovery,
            "pending_verify_at_recovery": len(final["verify"]),
            "total_effects": sum(effects),
            "max_effects_per_command": max(effects, default=0),
            "executions_total": ex.stats()["executions"],
        }


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--hosts", type=int, default=12)
    p.add_argument("--crash-after", type=int, default=3)
    p.add_argument("--lease-ms", type=int, default=60 * SECOND)
    p.add_argument("--latency-ms", type=int, default=120 * SECOND)
    p.add_argument("--step-ms", type=int, default=SECOND)
    p.add_argument("--json", action="store_true")
    args = p.parse_args(argv)

    results = {}
    for mode in ("batch", "host"):
        results[mode] = run(mode, args.hosts, args.crash_after, args.lease_ms,
                            args.latency_ms, args.step_ms)
        r = results[mode]
        if not args.json:
            rec = (f"{r['recovery_minutes']:.2f} min"
                   if r["recovery_minutes"] is not None
                   else f">{args.lease_ms / 60000:.1f} min (blocked)")
            print(f"mode={mode:5s}  first new command after {rec:>22s}  "
                  f"A dispatched={r['dispatched_by_A']:2d}  "
                  f"B dispatched={r['dispatched_by_B']:2d}  "
                  f"free commands B could start={r['new_commands_startable_at_recovery']:2d}  "
                  f"re-dispatched A={len(r['re_dispatched_A_commands'])}  "
                  f"max effects/command={r['max_effects_per_command']}")
    if args.json:
        print(json.dumps(results, indent=2, ensure_ascii=False))
        return 0

    b, h = results["batch"], results["host"]
    print()
    if h["recovery_ms"] is not None and b["recovery_ms"] is not None:
        if h["recovery_ms"] == 0:
            print("per-host handoff started its first new command immediately; "
                  "the batch lock waited a full lease period.")
        else:
            print(f"per-host handoff resumed {b['recovery_ms'] / max(h['recovery_ms'], 1):.1f}x "
                  f"sooner than the batch lock.")
    print("Neither mode re-dispatched any of A's commands; max effects per command is "
          f"{max(b['max_effects_per_command'], h['max_effects_per_command'])}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
