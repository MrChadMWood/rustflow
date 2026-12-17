"""Move an ordered task group between workers on SQLite or PostgreSQL (R32-WP08).

Drives the public wheel CLI with configured ordinary placement, on local
SQLite or with `--postgres` on a disposable socket-only PostgreSQL 16 server.
`day1`..`day4` form an ordered chain: `day1` is the initial task and every
later day consumes its predecessor's accepted value. The `daily` group is
routed to slot `east`.

`day1` is accepted on `east` and `day2` is admitted there. While `day2` runs,
a replacement revision regroups the chain into `moved`, routes it to slot
`west` and takes `east` offline. `day2` still completes on its original fence
and revision; `west` waits for that receipt instead of claiming `day2` again,
then admits `day3` and `day4` under revision 2 with the accepted predecessor
values. A third revision that moves the group back to `east` re-runs nothing:
the chain keeps its initial task, receipts and fences.

The stock ordered capture scope with an explicit initial boundary is covered
on PostgreSQL by `ordinary_postgres_ordered_reassignment.py`.
"""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

from local_preview import ROOT, require
from ordinary_rerun import install
from ordinary_shared_join import GATE, Lane, statuses
from postgres_preview import Journey

CHAIN = ("day1", "day2", "day3", "day4")

CHAIN_DAG = GATE + """

@task
def day1():
    gate("day1")
    return 10


@task(inputs={"prior": "day1"})
def day2(prior):
    gate("day2")
    return prior + 1


@task(inputs={"prior": "day2"})
def day3(prior):
    gate("day3")
    return prior + 1


@task(inputs={"prior": "day3"})
def day4(prior):
    gate("day4")
    return prior + 1
"""


def policy(group, slot, *, east=True, west=False, expected=None):
    config = {
        "groups": {group: {"tasks": list(CHAIN)}},
        "group_routes": {group: [slot]},
        "profiles": {"east": {"online": east}, "west": {"online": west}},
    }
    if expected is not None:
        config["expected_revision"] = expected
    return config


def check(journey, postgres):
    lane = Lane(journey, "ordered_move", CHAIN_DAG, postgres)
    lane.configured = True
    lane.placement.write_text(json.dumps(policy("daily", "east")), encoding="utf-8")
    procs = []
    try:
        original = lane.start(lane.args("run"))
        procs.append(original)
        lane.wait_entered(1, procs)
        lane.release("day1")
        require(lane.wait_entered(2, procs) == {"day1", "day2"}, "day2 was not admitted")
        before = lane.attempts()
        workers = lane.workers()
        require({t: (workers[w], e, r) for t, (w, e, _, r) in before.items()}
                == {"day1": ("east", 1, 1), "day2": ("east", 1, 1)},
                f"the chain did not start on east under revision 1: {before}")

        # Regroup the chain, route it to west and take east offline while
        # day2 is admitted on east.
        lane.placement.write_text(json.dumps(policy("moved", "west", east=False, west=True,
                                                    expected=1)), encoding="utf-8")
        replacement = lane.start(lane.args("resume"))
        procs.append(replacement)
        lane.wait_revision(2, procs)
        lane.release("day2")
        lane.wait_entered(3, [replacement])
        lane.release("day3")
        lane.wait_entered(4, [replacement])
        lane.release("day4")
        first = lane.finish("original runner", original, codes=(1,))
        moved = lane.finish("replacement runner", replacement)
    finally:
        lane.cleanup(procs)
    require(first["tasks"]["day2"] == moved["tasks"]["day2"]
            and statuses(first)["day1"] == "succeeded",
            f"the original runner lost its admitted task: {first}")
    require(moved.pop("placement_revision") == 2
            and statuses(moved) == dict.fromkeys(CHAIN, "succeeded")
            and [moved["tasks"][t]["value"] for t in CHAIN] == [10, 11, 12, 13],
            f"the moved chain did not consume its accepted predecessors: {moved}")
    after = lane.attempts()
    workers = lane.workers()
    require(after["day1"][:2] == before["day1"][:2] and after["day2"][:2] == before["day2"][:2]
            and after["day1"][3] == after["day2"][3] == 1,
            f"moving the group changed an earlier fence or revision: {before} {after}")
    require({t: (workers[after[t][0]], after[t][1], after[t][3]) for t in ("day3", "day4")}
            == {"day3": ("west", 1, 2), "day4": ("west", 1, 2)},
            f"the moved days were not admitted on west under revision 2: {after}")
    require(lane.entered() == set(CHAIN), "a day ran more than once")
    print("day2 completed on its east revision-1 fence after the move; day3 and day4 ran on "
          "west under revision 2 with values 12 and 13")

    # Moving the group back re-runs nothing and keeps the initial task.
    lane.placement.write_text(json.dumps(policy("daily", "east", expected=2)), encoding="utf-8")
    back = lane.finish("move back", lane.start(lane.args("resume")))
    require(back.pop("placement_revision") == 3 and back == moved,
            f"moving the group back changed outcomes: {back}")
    require(lane.attempts() == after and lane.entered() == set(CHAIN),
            "moving the group back repeated work or changed fences")
    print("Moving the group back to east under revision 3 re-ran nothing")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-ordered-move-") as temporary, ExitStack() as stack:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve() if docker else None)
            install(root, wheel, journey.env)
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "use a shorter TMPDIR")
                backend = f"PostgreSQL {stack.enter_context(journey.server(args.image))}"
            check(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed ordered group reassignment ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordered group reassignment ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
