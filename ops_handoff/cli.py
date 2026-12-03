"""Operator CLI.  Every message is bilingual-ish but terse; exit codes are stable.

    ops-handoff init      --db L --executor X
    ops-handoff submit    --db L --batch B --mode batch|host --plan plan.json [--force-suicide]
    ops-handoff claim     --db L --batch B [--limit N] [--force]
    ops-handoff status    --db L [--batch B] [--events A] [--anomalies]
    ops-handoff run       --db L --attempt A
    ops-handoff verify    --db L --attempt A
    ops-handoff requeue   --db L --attempt A --reason ...
    ops-handoff cancel    --db L --attempt A
    ops-handoff sync      --db L [--advance-ms N]
    ops-handoff resume    --db L --batch B
    ops-handoff handoff   --db L --batch B [--limit N]
"""
from __future__ import annotations

import argparse
import json
import os
import sys

from .executor import FakeExecutor
from .ledger import Ledger
from . import db, state


def _ledger(args) -> Ledger:
    if not os.path.exists(args.executor):
        raise SystemExit(f"executor db {args.executor!r} does not exist; run 'init' first")
    return Ledger(args.db, FakeExecutor(args.executor), args.terminal,
                  lease_ms=args.lease_ms, clock=_clock_for(args))


def _clock_for(args):
    """Shared simulated clock for multi-process runs.

    With ``--clock-ms`` the executor's clock offset is the clock: every process
    reads the same durable number, so a run spread across several terminals
    cannot disagree about the time.
    """
    if args.clock_ms is None:
        return None
    ex = FakeExecutor(args.executor)
    base = float(args.clock_ms) / 1000.0  # CLI takes milliseconds, like bench

    def clk():
        return base + ex._offset()
    return clk


def _dump(obj) -> None:
    print(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def _fail(err: state.LedgerError, code: int = 3) -> int:
    _dump(err.as_dict())
    return code


def cmd_init(args) -> int:
    db.init_db(args.db)
    FakeExecutor(args.executor)
    _dump({"ledger": args.db, "executor": args.executor, "initialised": True})
    return 0


def cmd_submit(args) -> int:
    L = _ledger(args)
    rows = (json.load(open(args.plan, encoding="utf-8")) if args.plan
            else json.loads(args.plan_json or "[]"))
    if not isinstance(rows, list):
        _dump({"error": "plan must be a JSON list of {command, host, cwd?, notes?}"})
        return 2
    res = L.create_batch(args.batch, rows, mode=args.mode)
    # Optional per-command executor simulation knobs, addressable by index.
    for i, row in enumerate(rows):
        params = row.get("executor") or {}
        if params:
            L.executor.plan_attempt(f"{args.batch}#{i:03d}", **params)
    _dump(res)
    return 0


def cmd_claim(args) -> int:
    try:
        _dump(_ledger(args).claim(args.batch, force=args.force, limit=args.limit))
        return 0
    except state.LedgerError as e:
        return _fail(e)


def cmd_handoff(args) -> int:
    """Resume a batch in a replacement terminal: claim, verify, then run."""
    L = _ledger(args)
    try:
        claimed = L.claim(args.batch, limit=args.limit)
    except state.LedgerError as e:
        return _fail(e)
    plan = L.resume_plan(args.batch)
    if not args.execute:
        _dump({"claim": claimed, "plan": plan})
        return 0
    # Verify everything that can be verified with this claim, then run only
    # commands that are executable afterwards.  Ordered output per attempt.
    verifications = []
    owned = {u["unit_id"] for u in plan["units_owned"]}
    for item in plan["verify"]:
        unit = L._conn().execute(
            "SELECT unit_id FROM attempts WHERE id=?", (item["id"],)
        ).fetchone()["unit_id"]
        if unit in owned:
            verifications.append(L.verify(item["id"]))
    plan = L.resume_plan(args.batch)
    executions, refusals = [], []
    for item in plan["executable"]:
        try:
            executions.append(L.execute(item["id"]))
        except state.LedgerError as e:
            refusals.append(e.as_dict())
    _dump({"claim": claimed, "verifications": verifications, "plan": plan,
           "executions": executions, "refusals": refusals})
    return 0


def cmd_status(args) -> int:
    L = _ledger(args)
    out = {"batch": args.batch, "attempts": L.show(args.batch),
           "units": L.units(args.batch)}
    if args.events:
        out["events"] = L.events(args.events)
    if args.anomalies:
        out["anomalies"] = L.anomalies(unresolved_only=False)
    _dump(out)
    return 0


def cmd_run(args) -> int:
    try:
        _dump(_ledger(args).execute(args.attempt))
        return 0
    except state.LedgerError as e:
        return _fail(e, 4 if isinstance(e, state.NeedsVerification) else 3)


def cmd_verify(args) -> int:
    try:
        _dump(_ledger(args).verify(args.attempt))
        return 0
    except state.LedgerError as e:
        return _fail(e)


def cmd_requeue(args) -> int:
    try:
        _dump(_ledger(args).requeue(args.attempt, args.reason))
        return 0
    except state.LedgerError as e:
        return _fail(e)


def cmd_cancel(args) -> int:
    try:
        _dump(_ledger(args).cancel(args.attempt, args.note or ""))
        return 0
    except state.LedgerError as e:
        return _fail(e)


def cmd_sync(args) -> int:
    L = _ledger(args)
    _dump(L.sync(tick_ms=args.advance_ms))
    return 0


def cmd_exec_host(args) -> int:
    ex = FakeExecutor(args.executor)
    ex.set_host(args.name, reachable=not args.down, maintenance=args.maintenance)
    _dump({"host": args.name, "reachable": not args.down,
           "maintenance": args.maintenance})
    return 0


def cmd_exec_plan(args) -> int:
    ex = FakeExecutor(args.executor)
    _dump(ex.plan_attempt(args.attempt, **json.loads(args.json)))
    return 0


def cmd_exec_stats(args) -> int:
    _dump(FakeExecutor(args.executor).stats())
    return 0


def cmd_exec_advance(args) -> int:
    ex = FakeExecutor(args.executor)
    ex.advance(args.ms)
    ex.tick()
    _dump({"offset": ex._offset(), "delivered": len(ex.deliveries())})
    return 0


def cmd_resume(args) -> int:
    try:
        _dump(_ledger(args).resume_plan(args.batch))
        return 0
    except state.LedgerError as e:
        return _fail(e)


def _global_opts(parent, suppress: bool = False) -> None:
    """Global options are valid before or after the sub-command.

    On the sub-parsers they default to ``SUPPRESS`` so they only override the
    top-level parse when the user actually typed them.
    """
    opt = argparse.SUPPRESS if suppress else None
    d = (lambda env, fallback: env) if not suppress else (lambda env, fallback: opt)
    parent.add_argument("--db", default=d(os.environ.get("OPS_LEDGER", "ledger.db"), "ledger.db"))
    parent.add_argument("--executor", default=d(os.environ.get("OPS_EXECUTOR", "executor.db"), "executor.db"))
    parent.add_argument("--terminal", default=d(os.environ.get("OPS_TERMINAL", "local"), "local"))
    parent.add_argument("--clock-ms", type=float,
                        default=opt if suppress else None,
                        help="base of the shared simulated clock (ms)")
    parent.add_argument("--lease-ms", type=int,
                        default=opt if suppress else 10_000,
                        help="claim lease length in ms (default 10000)")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="ops-handoff", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    _global_opts(p)  # accepted before the subcommand too
    common = argparse.ArgumentParser(add_help=False)
    _global_opts(common, suppress=True)  # and after it, which is how the docs show it
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("init", parents=[common]); sp.set_defaults(fn=cmd_init)

    sp = sub.add_parser("submit", parents=[common])
    sp.add_argument("--batch", required=True)
    sp.add_argument("--mode", choices=["batch", "host"], default="batch")
    sp.add_argument("--plan"); sp.add_argument("--plan-json")
    sp.add_argument("--force-suicide", action="store_true",
                    help="accepted for CLI compatibility; not implemented")
    sp.set_defaults(fn=cmd_submit)

    sp = sub.add_parser("claim", parents=[common])
    sp.add_argument("--batch", required=True)
    sp.add_argument("--limit", type=int, default=None)
    sp.add_argument("--force", action="store_true")
    sp.set_defaults(fn=cmd_claim)

    sp = sub.add_parser("handoff", parents=[common])
    sp.add_argument("--batch", required=True)
    sp.add_argument("--limit", type=int, default=None)
    sp.add_argument("--execute", action="store_true")
    sp.set_defaults(fn=cmd_handoff)

    sp = sub.add_parser("status", parents=[common])
    sp.add_argument("--batch", default=None)
    sp.add_argument("--events", default=None, metavar="ATTEMPT")
    sp.add_argument("--anomalies", action="store_true")
    sp.set_defaults(fn=cmd_status)

    for name, fn in (("run", cmd_run), ("verify", cmd_verify),
                     ("requeue", cmd_requeue), ("cancel", cmd_cancel)):
        sp = sub.add_parser(name, parents=[common])
        sp.add_argument("--attempt", required=True)
        if name == "requeue":
            sp.add_argument("--reason", default="")
        if name == "cancel":
            sp.add_argument("--note", default="")
        sp.set_defaults(fn=fn)

    sp = sub.add_parser("sync", parents=[common])
    sp.add_argument("--advance-ms", type=float, default=None)
    sp.set_defaults(fn=cmd_sync)

    sp = sub.add_parser("resume", parents=[common])
    sp.add_argument("--batch", required=True)
    sp.set_defaults(fn=cmd_resume)

    sp = sub.add_parser("executor", parents=[common],
                        help="control/inspect the local simulated executor")
    esp = sp.add_subparsers(dest="exec_cmd", required=True)
    h = esp.add_parser("host", parents=[common])
    h.add_argument("name")
    h.add_argument("--down", action="store_true")
    h.add_argument("--maintenance", action="store_true")
    h.set_defaults(fn=cmd_exec_host)
    pl = esp.add_parser("plan", parents=[common])
    pl.add_argument("--attempt", required=True)
    pl.add_argument("--json", required=True)
    pl.set_defaults(fn=cmd_exec_plan)
    st = esp.add_parser("stats", parents=[common])
    st.set_defaults(fn=cmd_exec_stats)
    ad = esp.add_parser("advance", parents=[common])
    ad.add_argument("--ms", type=float, required=True)
    ad.set_defaults(fn=cmd_exec_advance)
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
