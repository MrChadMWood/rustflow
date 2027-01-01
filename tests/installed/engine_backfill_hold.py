"""A held backfill member is never passed (AU-07, R32-W15 on this route).

    python3 -B tests/installed/engine_backfill_hold.py WHEEL [--postgres]

A fresh venv installs only the wheel; the deployment is SQLite or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 one. The flow
``export`` keeps the default loss policy (hold). Through the installed
``rflow``:

1. (R32-AU07-4) a sequential campaign of three hourly members; the worker
   running the first member is SIGKILLed inside its body, and a live worker
   holds the lost attempt (``rflow recovery list``);
2. the campaign does not pass the hold: workers run to idle, the held
   member stays outstanding and no later member is admitted; ``pause`` and
   ``resume`` change nothing about it; the held member is not dispatched
   again;
3. only ``rflow recovery resolve --action authorise-repeat`` releases it;
   the repeated body succeeds, the members behind it run and the campaign
   completes with three succeeded members.

4. (R32-AU07-3/4) a held write scope blocks a member and a new run
   alike: the flow ``ledger`` declares the once-only target ``wh:ledger``;
   a manual run of it loses its worker inside the body and is held with
   the scope's reservation held. A campaign of two hourly members and a new
   run of ``ledger`` then start no body through idle workers, ``pause`` and
   ``resume``: ``tasks explain`` gives each of the three ``scope_reserved``
   held by the manual run. Only the operator's ``authorise-repeat`` releases
   the hold: the manual run's body runs once more and succeeds, and its
   once admission then keeps the members and the new run waiting
   (``once_admitted``); no body of theirs ever starts.
"""

import argparse
import sys
from pathlib import Path

from engine_backfill import DAY, DAY_S, Case, Worker, execute, key
from local_preview import ROOT, require

# Only an attempt that starts while STALL exists stalls; the journey removes
# it once the doomed worker is killed, so any later attempt succeeds.
EXPORT = """\
import time
from pathlib import Path

from rflow.local import task

STALL = Path({stall!r})
MARKER = Path({marker!r})


@task
def export():
    if STALL.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    return 1
"""


# A once-only target; only an attempt that starts while STALL exists stalls.
LEDGER = """\
import time
from pathlib import Path

from rflow.local import task

STALL = Path({stall!r})
MARKER = Path({marker!r})
BODIES = Path({bodies!r})


@task(once={{"asset": "wh:ledger"}})
def post():
    with BODIES.open("a", encoding="utf-8") as bodies:
        bodies.write("post\\n")
    if STALL.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    return 1
"""


def held(journey, postgres):
    case = Case(journey, postgres, "hold")
    try:
        steps(case)
        scope(case)
    finally:
        case.stop_all()


def steps(case):
    marker = case.root / "export.started"
    stall = case.root / "export.stall"
    case.flow_file("export", EXPORT.format(stall=str(stall), marker=str(marker)))
    case.flow("deploy", "init")
    case.apply()
    case.backfills("create", "export", "--every", "1h", "--from", DAY, "--to",
                   f"{DAY}T03:00:00Z", "--order", "sequential", "--name", "held")
    first = f"held:{key(DAY_S)}"
    stall.write_text("")
    hold = case.lose(first, "export", marker, stall, "doomed")
    # Nothing passes it: another idle run of a worker admits no member.
    Worker(case, "idle", "--idle-exit", "15").exited()
    shown = case.show("held")
    require([(r["key"], r["state"], r["outcome"]) for r in shown["requests"]]
            == [(key(DAY_S), "dispatched", None)], f"passed the hold: {shown['requests']}")
    require(shown["coverage"]["running"] == 1, f"coverage: {shown['coverage']}")
    case.backfills("pause", "held")
    case.backfills("resume", "held")
    Worker(case, "after-resume", "--idle-exit", "15").exited()
    require(len(case.show("held")["requests"]) == 1, "resume passed the hold")
    require([h["run"] for h in case.flow("recovery", "list")["holds"]] == [first],
            "the hold changed")
    report = case.flow("deploy", "inspect", "--run-id", first)
    require(report["tasks"]["export"]["state"].startswith("held"), f"held run: {report['tasks']}")
    # Only a resolution releases it.
    case.flow("recovery", "resolve", "--run", first, "--task", "export",
              "--epoch", str(hold["epoch"]), "--action", "authorise-repeat",
              "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
              "--explanation", "the killed export wrote nothing outside the run")
    Worker(case, "resolved", "--idle-exit", "15").exited()
    shown = case.show("held")
    require([(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(key(DAY_S + h * 3600), "succeeded") for h in range(3)],
            f"after the resolution: {shown['requests']}")
    require(shown["backfill"]["state"] == "completed" and shown["coverage"]["succeeded"] == 3,
            f"campaign: {shown['backfill']} {shown['coverage']}")
    print("hold: the killed member was held, no member passed it through idle workers, "
          "pause or resume; after authorise-repeat the campaign completed")


def scope(case):
    # 4. A held once scope blocks a backfill member and a new run alike.
    marker = case.root / "post.started"
    stall = case.root / "post.stall"
    bodies = case.root / "post.bodies"
    case.flow_file("ledger", LEDGER.format(stall=str(stall), marker=str(marker),
                                           bodies=str(bodies)))
    case.apply()
    stall.write_text("")
    case.flow("deploy", "submit", "--flow", "ledger", "--run-id", "manual")
    hold = case.lose("manual", "post", marker, stall, "scope-doomed")
    held = case.flow("recovery", "inspect", "--run", "manual", "--task", "post")
    require([(r["name"], r["state"]) for r in held["reservations"]] == [("wh:ledger", "held")],
            f"manual reservations: {held['reservations']}")
    case.backfills("create", "ledger", "--every", "1h", "--from", DAY, "--to",
                   f"{DAY}T02:00:00Z", "--name", "scoped")
    case.flow("deploy", "submit", "--flow", "ledger", "--run-id", "fresh")

    def runs():
        members = [r["run"] for r in case.show("scoped")["requests"] if r.get("run")]
        return [*members, "fresh"]

    def blocked(label):
        # Idle workers admit nothing past the held scope.
        worker = Worker(case, label, "--idle-exit", "15")
        worker.exited()
        require(bodies.read_text().count("post") == 1, f"{label}: a body ran past the hold")
        waiting = runs()
        require(len(waiting) == 3, f"{label}: members {case.show('scoped')['requests']}")
        for run in waiting:
            state = case.flow("deploy", "inspect", "--run-id", run)["tasks"]["post"]["state"]
            require(state == "ready", f"{label}: {run} post is {state}")
        for run, found in case.waits(waiting, "post", f"{label}-explain").items():
            require(all(w["reason"] == "scope_reserved" and w["held"]
                        and w["run"] == "manual" and w["task"] == "post" for w in found),
                    f"{label}: {run} {found}")
        return waiting

    waiting = blocked("scope-idle")
    case.backfills("pause", "scoped")
    case.backfills("resume", "scoped")
    require(blocked("scope-resumed") == waiting, "pause and resume changed the members")
    # Only the operator's resolution releases the hold: the repeat it
    # authorises completes the manual run, whose once admission then keeps
    # every other writer of wh:ledger out.
    case.flow("recovery", "resolve", "--run", "manual", "--task", "post",
              "--epoch", str(hold["epoch"]), "--action", "authorise-repeat",
              "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
              "--explanation", "the killed post wrote nothing to the ledger")
    Worker(case, "scope-resolved", "--idle-exit", "15").exited()
    require(case.flow("deploy", "inspect", "--run-id", "manual")["state"] == "succeeded",
            "the repeated manual run did not succeed")
    for run, found in case.waits(waiting, "post", "scope-once").items():
        require(all(w["reason"] == "once_admitted" and w["run"] == "manual" for w in found),
                f"once admitted: {run} {found}")
    require(bodies.read_text().count("post") == 2, f"after the resolution: {bodies.read_text()}")
    print("scope: the held wh:ledger scope blocked both members and a new run through idle "
          "workers, pause and resume; after authorise-repeat the manual run completed and "
          "the others wait once_admitted")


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
    return execute(args, "backfill hold", held)


if __name__ == "__main__":
    raise SystemExit(main())
