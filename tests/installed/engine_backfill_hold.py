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

A held scope blocking a new run of an overlapping write scope (the rest of
R32-W15) needs a declared ``once`` scope, which the shared-deployment route
does not lower yet; the engine conformance case
``a_backfill_run_and_a_new_run_wait_on_a_held_scope_until_it_is_resolved``
covers it on every backend.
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


def held(journey, postgres):
    case = Case(journey, postgres, "hold")
    try:
        steps(case)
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
    doomed = Worker(case, "doomed", "--lease-ms", "1000")

    def holds():
        return [h for h in case.flow("recovery", "list")["holds"] if h["run"] == first]

    # Under load the short lease may lapse before the body starts; the
    # attempt is then held just as if it had been killed inside its body.
    case.wait("the first body", lambda: marker.exists() or holds(), doomed)
    doomed.kill()
    stall.unlink()
    recovered = []

    def recover():
        found = holds()
        if found:
            return found
        recovered.append(Worker(case, f"recover{len(recovered)}", "--idle-exit", "1"))
        recovered[-1].exited()
        return None

    (hold,) = case.wait("the hold", recover)
    require(hold["task"] == "export", f"hold: {hold}")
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
