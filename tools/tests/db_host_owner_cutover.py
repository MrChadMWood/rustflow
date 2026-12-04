"""Test-only local retirement witness for the source-built native DB-host fixture.

No old SQL connector or worker is provisioned. This is not a ServiceControl
adapter, production retirement receipt, or way to reopen a launch grant.
"""

import hashlib
import json
import os
import pickle
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path
from select import select
from time import monotonic_ns

from tools.deployment_assignment import AssignmentError, AssignmentPlan, DbHostRegistration, _encode
from tools.deployment_maintenance import ServiceRun, SqlEpochAdmission


def refuse(message, call):
    try:
        call()
    except AssignmentError as error:
        if message not in str(error):
            raise
    else:
        raise AssertionError(f"expected refusal: {message}")


def no_effect(*_args):
    raise AssertionError("old owner reached a connector, launcher or maintenance adapter")


def legacy(root, review):
    native = review["manifest"]
    old_run = ServiceRun(review["run"]["instance"], review["run"]["cluster"], "fixture-offline-python")
    plan = AssignmentPlan(native["namespace"], native["incarnation"], old_run.generation, 2, 9, 8192, 48)
    registration = DbHostRegistration(**{**review["registration"], "server_run": old_run.generation})
    return SqlEpochAdmission(root, plan, old_run, epochs=1), registration


def old_owner(root, review, cutoff, interrupted):
    barrier, registration = legacy(root, review)
    store = barrier.current_assignments()
    if interrupted:
        # Fault on the real O_EXCL debit path. Preserve the exact partial file;
        # it never yields a grant, including on a second debit.
        from unittest.mock import patch

        write = os.write
        with patch.object(os, "write", side_effect=lambda fd, _raw: write(fd, b"{")):
            refuse("incomplete assignment write", lambda: store.debit(0, cutoff_ns=cutoff,
                                                                      registration=registration))
        refuse("already spent", lambda: store.debit(0, cutoff_ns=cutoff, registration=registration))
        grant = None
    else:
        grant = store.debit(0, cutoff_ns=cutoff, registration=registration)
        try:
            pickle.dumps(grant)
        except TypeError:
            pass
        else:
            raise AssertionError("old live grant serialized")
    os.write(1, b"D")
    assert os.read(0, 1) == b"C"
    refuse("closed", lambda: store.debit(1, cutoff_ns=cutoff))
    if grant is not None:
        refuse("closed", lambda: grant.start_registered_preselected(
            registration=registration, plan_bytes=b"", connect_once=no_effect,
            grant={}, endpoints=(), start=no_effect,
        ))
    os.write(1, b"C")
    # The exact child still holds its grant when it reports the closed gate.
    # Exit instead of returning the grant; no subprocesses or FD transfers.
    assert os.read(0, 1) == b"X"


def observe(child, byte, cutoff):
    assert select([child.stdout], [], [], max(0, (cutoff - monotonic_ns()) / 1e9))[0], "owner timed out"
    assert os.read(child.stdout.fileno(), 1) == byte, "unexpected owner disposition"


def operand(barrier, fd, registration, cutoff, review, reaped_pid):
    runs, closed = barrier._history(fd)
    if not closed or runs != [barrier._initial]:
        raise AssignmentError("exact old close missing")
    store = barrier._store(0, runs[0])
    info = os.fstat(fd)
    with store._open() as assignments:
        store._check_plan(assignments)
        # In this finite two-slot fixture no earlier effects were handed off.
        # Do not extend this to historical binding/selection records by ignoring them.
        if set(os.listdir(assignments)) != {"plan", "slot-0"}:
            raise AssignmentError("uncertain old debit inventory")
        try:
            debit = store._read(assignments, "slot-0", durable=True)
        except (AssignmentError, OSError) as error:
            raise AssignmentError("uncertain old debit") from error
        if debit != store._debit_record(store._commit(0), cutoff, registration):
            raise AssignmentError("uncertain old debit")
        old_assignment = os.fstat(assignments)
    return _encode({
        "format": "fixture-python-owner-retirement-v1",
        "owner_pid_reaped": reaped_pid,
        "old_root": [info.st_dev, info.st_ino],
        "old_assignments": [old_assignment.st_dev, old_assignment.st_ino],
        "old_run": asdict(runs[0]),
        "old_budget": asdict(store._plan),
        "old_debit_sha256": hashlib.sha256(debit).hexdigest(),
        "successor_sha256": hashlib.sha256(_encode(review)).hexdigest(),
    })


def checked_retirement(barrier, registration, cutoff, review, reaped_pid):
    with barrier._lock() as fd:
        expected = operand(barrier, fd, registration, cutoff, review, reaped_pid)
        if barrier._optional(fd, "owner-retired-0") != expected:
            raise AssignmentError("exact owner retirement missing or mismatched")


def cutover(base, review, interrupted=False):
    root = base / "python-epochs"
    barrier, registration = legacy(root, review)
    barrier.initialize()
    cutoff = monotonic_ns() + 10_000_000_000
    debit = root / "assignments-0" / "slot-0"
    # A direct, exact child: Popen retains wait custody; only the two private
    # control pipes cross exec. No inherited grants, endpoints or child owners.
    with subprocess.Popen(
        [sys.executable, "-E", "-B", "-m", "tools.tests.db_host_owner_cutover",
         "old", str(root), str(cutoff), str(int(interrupted)), _encode(review).decode("ascii")],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0, close_fds=True,
    ) as child:
        try:
            observe(child, b"D", cutoff)
            charged = debit.read_bytes()
            # Existing maintenance closes first, then refuses to activate any
            # second Python epoch. No simulated stop/fence/restart is supplied.
            refuse("lifetime assignments exhausted", lambda: barrier.maintain(None, cutoff_ns=cutoff))
            os.write(child.stdin.fileno(), b"C")
            observe(child, b"C", cutoff)
            assert child.poll() is None
            os.write(child.stdin.fileno(), b"X")
            assert child.wait(timeout=max(0, (cutoff - monotonic_ns()) / 1e9)) == 0
            assert os.read(child.stdout.fileno(), 1) == b""
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=2)
        retired_pid = child.pid
    assert debit.read_bytes() == charged
    # Validate exact disposition before advancing; a reaped owner alone does
    # not make a partial debit intelligible or a fresh budget available.
    def check(pins=review):
        checked_retirement(barrier, registration, cutoff, pins, retired_pid)

    if interrupted:
        refuse("uncertain old debit", check)
        assert charged == b"{"
        assert not (root / "owner-retired-0").exists()
        print("interrupted old debit stayed charged and blocked cutover")
        return
    refuse("exact owner retirement missing", check)
    with barrier._lock() as fd:
        record = operand(barrier, fd, registration, cutoff, review, retired_pid)
        barrier._root._write(fd, "owner-retired-0", record)
    # Real receipt, wrong independently reviewed successor (same DB/run,
    # different reservation). Also refuse a different owner identity.
    wrong = {**review, "manifest": {**review["manifest"], "sql_starts_per_slot": 16}}
    refuse("exact owner retirement missing or mismatched", lambda: check(wrong))
    refuse("exact owner retirement missing or mismatched", lambda: checked_retirement(
        barrier, registration, cutoff, review, retired_pid + 1,
    ))
    check()
    reopened, _ = legacy(root, review)
    refuse("closed", reopened.current_assignments)
    retained = reopened._store(0, reopened._initial)
    refuse("closed", lambda: retained.debit(1, cutoff_ns=cutoff))
    assert not (root / "assignments-1").exists()
    assert not (root / "assignments-0" / "slot-1").exists()
    print(f"retired exact Python owner {retired_pid}; missing and mismatched evidence refused; "
          "old debit held; separate native reservation matched")


def main():
    if sys.argv[1] == "old":
        _, _, root, cutoff, interrupted, review = sys.argv
        old_owner(Path(root), json.loads(review), int(cutoff), interrupted == "1")
        return
    _, mode, base = sys.argv
    assert mode == "coordinate"
    base = Path(base)
    review = json.load(sys.stdin)
    native = review["manifest"]
    assert native["launch_owner"] == "native-db-host-fixture-v1"
    # Registration, worker readiness, three issuer and three worker starts.
    assert (native["slots"], native["sql_starts_per_slot"], native["stage_bytes_per_slot"],
            native["fds_per_slot"]) == (1, 8, 4096, 32)
    assert native["server_run"] != "fixture-offline-python"
    assert Path(review["root"]) == base / "postgres"
    for case in ("interrupted", "checked"):
        scratch = base / f"cutover-{case}"
        scratch.mkdir(mode=0o700)
        cutover(scratch, review, interrupted=case == "interrupted")
        assert not Path(review["root"]).exists()


if __name__ == "__main__":
    main()
