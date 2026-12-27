"""Automatic backfill policies (AU-10) from an exact installed wheel.

    python3 -B tests/installed/engine_backfill_policy.py WHEEL [--postgres]

A fresh venv installs only the wheel; the deployment is SQLite or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 one. Days are
counted from ``T``, the UTC midnight at the start of the journey. Through
the installed ``rflow``, ``rflow project`` and ``rflow worker`` only:

1. (R32-AU10-1, R32-AU10-2, R32-AU10-3, R32-AU10-4) the flow ``orders``
   (``load``, retry-safe, then ``publish``, marked ``backfill: false``) has a
   daily schedule from ``T-10d`` under ``catchup: latest`` and a
   ``backfill:`` block with the fixed lookback ``T-6d``. Two workers start
   at once with short leases: the schedule runs only ``T`` (whose ``load``
   fails), and the policy ``daily.fill`` starts one backfill over the six
   coalesced ticks ``T-6d`` .. ``T-1d``; both workers are SIGKILLed while
   the first member's body runs. A third worker re-dispatches the lost
   retry-safe attempt and completes the campaign: exactly one policy
   backfill, started by ``policy daily.fill``; each of the six members ran
   once and ``publish`` was ``skipped: not_selected`` in every one; the
   member ``T-3d`` failed and the scheduled tick ``T`` failed, and neither
   was run again by later workers; no tick before the lookback ran;
   ``rflow schedules show daily`` reports the policy through ``T-1d`` or
   later, with one backfill started; ``rflow triggers list`` is empty;
2. (R32-AU10-5) the flow ``ledger`` (hold loss policy) with a schedule from
   ``T-3d`` and a rolling ``lookback: 3d``, ``order: sequential``: the
   worker running the policy backfill's first member ``T-2d`` is SIGKILLed
   inside its body and the attempt is held; idle workers admit nothing past
   it (``T-1d`` is not admitted) and never dispatch it again; only ``rflow
   recovery resolve --action authorise-repeat`` releases it, and the
   campaign completes with both members succeeded.

Killing the process inside the evaluation transaction itself is engine
conformance (``a_policy_starts_one_backfill_through_lost_commits_and_a_
second_evaluator``: a lost commit stores neither the backfill nor the
cursor, a lost acknowledgement both).
"""

import argparse
import sys
import time
from pathlib import Path

from engine_backfill import Case, Worker, execute, key
from local_preview import ROOT, require

DAY = 86400
ORDERS = """\
import time
from pathlib import Path

from rflow.local import run_context, task

FAIL = {fail!r}
STALL = {stall!r}
MARKER = Path({marker!r})


@task(loss_policy="retry_safe")
def load():
    current = run_context().key
    if current == STALL and not MARKER.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    if current in FAIL:
        raise ValueError(f"{{current}} is broken")
    return current


@task(after=["load"])
def publish():
    return 1
"""
# Only the first member stalls, and only while STALL exists.
LEDGER = """\
import time
from pathlib import Path

from rflow.local import run_context, task

FIRST = {first!r}
STALL = Path({stall!r})
MARKER = Path({marker!r})


@task
def post():
    if run_context().key == FIRST and STALL.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    return 1
"""


def day(at_s):
    return time.strftime("%Y-%m-%d", time.gmtime(at_s))


def instant(at_s):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at_s))


def project(case, ledger):
    t = case.t
    text = (f"schedules:\n  daily:\n    flow: orders\n    every: 1d\n"
            f"    start: '{instant(t - 10 * DAY)}'\n")
    settings = (f"flows:\n  settings:\n    orders:\n      backfill:\n"
                f"        lookback: '{day(t - 6 * DAY)}'\n"
                f"      tasks:\n        publish: {{backfill: false}}\n")
    if ledger:
        text += (f"  ledgerd:\n    flow: ledger\n    every: 1d\n"
                 f"    start: '{instant(t - 3 * DAY)}'\n")
        settings += ("    ledger:\n      backfill:\n        lookback: 3d\n"
                     "        order: sequential\n        max-active: 1\n")
    path = case.project / "rflow_project.yml"
    base = path.read_text().split("schedules:")[0]
    path.write_text(base + text + settings)


def policy_backfills(case):
    return [b for b in case.backfills("list")["backfills"]
            if b["started_by"].startswith("policy ")]


def inspect(case, run):
    return case.flow("deploy", "inspect", "--run-id", run)


def gaps(case):
    # 1. Fixed lookback, coalesced ticks, a failed tick, two killed workers.
    t = case.t
    marker = case.root / "orders.started"
    first = key(t - 6 * DAY)
    case.flow_file("orders", ORDERS.format(fail=[key(t), key(t - 3 * DAY)], stall=first,
                                           marker=str(marker)))
    project(case, ledger=False)
    case.flow("deploy", "init")
    case.apply()
    doomed = [Worker(case, name, "--lease-ms", "1000") for name in ("first", "second")]
    case.wait("the first member's body", marker.exists, *doomed)
    for worker in doomed:
        worker.kill()
    require(case.count("automation", "kind = 'backfill'") == 1,
            "not exactly one backfill when the workers were killed")
    Worker(case, "finish", "--idle-exit", "15").exited()
    (started,) = policy_backfills(case)
    name = f"daily.fill-{first}"
    require(started["name"] == name and started["started_by"] == "policy daily.fill",
            f"policy backfill: {started}")
    shown = case.show(name)
    members = [key(t - n * DAY) for n in range(6, 0, -1)]
    require([(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(k, "failed" if k == key(t - 3 * DAY) else "succeeded") for k in members],
            f"members: {shown['requests']}")
    require(shown["backfill"]["state"] == "completed", f"campaign: {shown['backfill']}")
    for request in shown["requests"]:
        require(request["run"] == f"{name}:{request['key']}"
                and request["context"]["exclude"] == ["publish"],
                f"member: {request}")
        tasks = inspect(case, request["run"])["tasks"]
        require(tasks["publish"]["state"] == "skipped", f"{request['run']}: {tasks}")
    scheduled = inspect(case, f"daily:{key(t)}")
    require(scheduled["state"] == "failed", f"the scheduled tick: {scheduled}")
    # Later workers start nothing more: the failed tick and the failed
    # member are never run again, and no tick before the lookback runs.
    Worker(case, "later", "--idle-exit", "15").exited()
    require(len(policy_backfills(case)) == 1, "a second policy backfill")
    require(case.count("run", "flow = 'orders'") == 7,
            "runs other than the scheduled tick and six members")
    for n in range(7, 11):
        require(case.count("run", f"run LIKE '%{key(t - n * DAY)}%'") == 0,
                f"a tick before the lookback ran: {key(t - n * DAY)}")
    show = case.flow("schedules", "show", "daily", "--json")["backfill"]
    require(show["policy"]["name"] == "daily.fill" and show["started"] == 1
            and show["through"] >= instant(t - DAY), f"schedules show: {show}")
    require(case.flow("triggers", "list", "--json")["triggers"] == [], "a policy is a trigger")
    print("gaps: two killed evaluating workers left one policy backfill of the six coalesced "
          "ticks inside the lookback; publish skipped; failed ticks never re-run")


def held(case):
    # 2. A rolling lookback; a held member is never passed.
    t = case.t
    first = key(t - 2 * DAY)
    stall, marker = case.root / "ledger.stall", case.root / "ledger.started"
    stall.write_text("")
    case.flow_file("ledger", LEDGER.format(first=first, stall=str(stall), marker=str(marker)))
    project(case, ledger=True)
    case.apply()
    name = f"ledgerd.fill-{first}"
    run = f"{name}:{first}"

    def holds():
        return [h for h in case.flow("recovery", "list")["holds"] if h["run"] == run]

    doomed = Worker(case, "ledger-doomed", "--lease-ms", "1000")
    case.wait("the first ledger body", lambda: marker.exists() or holds(), doomed)
    doomed.kill()
    stall.unlink()
    recovered = []

    def recover():
        found = holds()
        if found:
            return found
        recovered.append(Worker(case, f"ledger-recover{len(recovered)}", "--idle-exit", "1"))
        recovered[-1].exited()
        return None

    (hold,) = case.wait("the hold", recover)
    Worker(case, "ledger-idle", "--idle-exit", "15").exited()
    shown = case.show(name)
    require([(r["key"], r["state"], r["outcome"]) for r in shown["requests"]]
            == [(first, "dispatched", None)], f"passed the hold: {shown['requests']}")
    require(inspect(case, run)["tasks"]["post"]["state"].startswith("held"), "not held")
    case.flow("recovery", "resolve", "--run", run, "--task", "post",
              "--epoch", str(hold["epoch"]), "--action", "authorise-repeat",
              "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
              "--explanation", "the killed post wrote nothing outside the run")
    Worker(case, "ledger-resolved", "--idle-exit", "15").exited()
    shown = case.show(name)
    require([(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(first, "succeeded"), (key(t - DAY), "succeeded")],
            f"after the resolution: {shown['requests']}")
    require(shown["backfill"]["state"] == "completed", f"campaign: {shown['backfill']}")
    print("held: the policy backfill's held member blocked the campaign until authorise-repeat")


def run(journey, postgres):
    case = Case(journey, postgres, "policy")
    case.t = int(time.time()) // DAY * DAY
    try:
        gaps(case)
        held(case)
    finally:
        case.stop_all()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    args.wheel = args.wheel.resolve()
    if args.wheel.suffix != ".whl" or not args.wheel.is_file() or args.wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    return execute(args, "backfill policies", run)


if __name__ == "__main__":
    raise SystemExit(main())
