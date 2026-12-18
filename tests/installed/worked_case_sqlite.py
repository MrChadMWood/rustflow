"""R32-J worked case on SQLite from one offline-installed wheel.

One installation runs the case's parts in order, each in its own private
directory and native store:

1. scheduled capture: successful empty polls, mixed historical schemas and the
   typed reader pins (`incremental_capture` raw and typed journeys);
2. the event-time capture and its exported static catalog;
3. current-poll task success versus materialization: one completed-empty
   poll satisfies a task-success scope but not a materialization scope, and
   cannot satisfy a later poll (`local_capture_inbox` and `schedule_operator`
   installed fixtures, using this installation); the historical counterpart
   is the empty prior day of part 5;
4. sparse daily batches merged into one unpartitioned target, a no-op merge
   with no invented materialization, and a lost destination acknowledgement
   held and settled from the original receipt (`daily_backfill_campaign`,
   `noop_merge_consumption`);
5. the declared daily predecessor policy (wait, skip, fail) from two
   installations, execution- versus materialization-satisfied empty prior
   days, and an explicit repair of a failed day;
6. a once-only loader on a scheduled ordinary root: its worker is SIGKILLed
   after the effect and the hold survives lease expiry, refuses its own
   relaunch and another schedule's backfill of that day while the backfill's
   other day proceeds, and is settled by one deliberate repeat, a
   reconciliation and a release without repeat; a second schedule's wake
   refuses a day whose once scope is already retained, and an occurrence
   that lost its scope to another schedule after admission is cancelled
   before dispatch (`schedule_operator` installed fixtures, using this
   installation).

The parts share the installation, not a native store: the capture, campaign
and scheduled-root routes are separate routes.
"""

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from daily_backfill_campaign import installed_journey, predecessor_journey, repair_journey
from incremental_capture import capture_journey, event_time_journey, typed_capture_journey
from local_preview import ROOT, require
from noop_merge_consumption import verify as verify_noop
from ordinary_retry import install_sqlite_venv

ONCE_FIXTURES = (
    "scheduled_once::wheel_installed_scheduled_once_hold_survives_backfill_and_resolves",
    "scheduled_once::wheel_installed_wake_refuses_once_blocked_occurrence_and_cancels_lost_race",
)
# R32-W02: one completed-empty poll satisfies a current task-success scope but
# not a materialization scope. R32-W03: a prior empty success cannot satisfy a
# later poll request.
EMPTY_PREDICATE = (
    "local_capture_inbox",
    "empty_predicate::wheel_installed_completed_empty_poll_satisfies_task_success_but_not_materialization",
)
FUTURE_POLL = (
    "schedule_operator",
    "installed_public_future_poll::wheel_installed_public_prior_empty_poll_cannot_satisfy_future_poll",
)


def part(root, name):
    path = root / name
    path.mkdir(mode=0o700)
    return path


def installed_fixtures(test, selector, fixtures, env):
    """Run ignored installed cargo fixtures against this installation."""
    result = subprocess.run(
        [
            "cargo", "test", "--offline", "--locked", "-j", "2", "-p", "flow-cli",
            "--test", test, selector, "--", "--ignored", "--test-threads", "1",
        ],
        cwd=ROOT,
        env={**os.environ, **env},
        stdout=subprocess.PIPE,
        text=True,
        check=False,
    )
    print(result.stdout, end="", flush=True)
    result.check_returncode()
    for fixture in fixtures:
        require(f"{fixture} ... ok" in result.stdout, f"{fixture} did not pass")


def predicates(flow, env):
    """Current-poll task success versus materialization, from this installation."""
    engine = subprocess.run(
        [flow.with_name("python"), "-I", "-c",
         "from flow_sdk.local import _NATIVE; print(_NATIVE)"],
        env=env, stdout=subprocess.PIPE, text=True, check=True,
    ).stdout.strip()
    require(Path(engine).is_relative_to(flow.parent.parent), "flow-local is not this installation's")
    installed_fixtures(*EMPTY_PREDICATE, (EMPTY_PREDICATE[1],),
                       {"RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE": engine})
    installed_fixtures(*FUTURE_POLL, (FUTURE_POLL[1],), {"RF_M405_INSTALLED_FLOW": str(flow)})


def scheduled_once(flow):
    installed_fixtures("schedule_operator", "scheduled_once::", ONCE_FIXTURES,
                       {"RF_M405_INSTALLED_FLOW": str(flow)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve(strict=True)
    if wheel.suffix != ".whl" or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-worked-case-j-") as directory:
            root = Path(directory).resolve()
            flow, env = install_sqlite_venv(root, wheel)
            capture = part(root, "capture")
            capture_journey(capture, flow, env)
            typed_capture_journey(capture, flow, env)
            event_time_journey(capture, flow, env)
            print("worked case: capture, mixed schemas and catalog passed", flush=True)
            predicates(flow, env)
            print("worked case: task success versus materialization passed", flush=True)
            merge = part(root, "merge")
            installed_journey(flow, env, merge, 5)
            verify_noop(merge)
            print("worked case: sparse merge, no-op and lost acknowledgement passed", flush=True)
            predecessor_journey(wheel, flow, env, part(root, "predecessor"))
            repair_journey(flow, env, part(root, "repair"))
            print("worked case: daily predecessor policy and repair passed", flush=True)
            scheduled_once(flow)
            print("worked case: scheduled once loader passed", flush=True)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"FAIL installed R32-J worked case (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed R32-J worked case (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
