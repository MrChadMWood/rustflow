"""Race repeated route activations against real worker claims (R32-P36).

Installed configured ordinary placement on SQLite or private PostgreSQL 16:
every task carries an explicit task route. Revision 1 routes all of them to
the ``alpha`` slot. A controller then repeatedly resumes the run with a
complete replacement that moves every route to the other slot (``beta``, then
back), using the inspected ``expected_revision``. Each
replacement is a new process that installs the revision and fresh worker
incarnations and immediately races its own workers' claims against the
still-running workers of every earlier process.

A separate observer repeatedly reads the active head and every attempt in one
read snapshot. The checks after the run:

- the store holds one contiguous accepted revision history whose stored routes
  alternate exactly as activated, with a disjoint roster per revision;
- every task has exactly one attempt (epoch 1), its body ran once and it was
  accepted; there is no double claim;
- each attempt records exactly one revision, its worker belongs to that
  revision's roster and its slot is in that revision's route for the task (no
  claim under a mix of revisions);
- an attempt first observed after a snapshot that showed head ``H`` records a
  revision of at least ``H`` (an activation committed before the claim applies
  to it, so no worker excluded by a committed activation is admitted), and no
  attempt records a revision newer than the head of the snapshot that first
  showed it;
- attempts admitted under an older revision that were still running when a
  newer activation was observed keep their epoch, worker and revision and are
  accepted on their own fence (no retroactive invalidation).

Odd rounds additionally hold the placement authority (the SQLite writer lock,
or the PostgreSQL placement head ``FOR UPDATE``) for brief random intervals so
claims, completions and activations queue and are released together.

With ``--postgres`` a deterministic step queues an excluded worker's claim
behind a waiting activation (observed in ``pg_stat_activity``) and checks that
the activation's commit applies to it.
"""

import argparse
import json
import os
import random
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from time import monotonic, sleep

from local_preview import ROOT, require
from ordinary_placement import Case
from ordinary_rerun import install
from postgres_preview import Journey

TASKS = tuple(f"t{index:02d}" for index in range(64))
# Configured local placement runs at most two online slots per cohort.
PAIRS = (("alpha",), ("beta",))
BODY_SECONDS = 0.04
HEAD_LOCK = "SELECT 1 FROM flow_native_v1.placement_head FOR UPDATE"
HEADER = '''\
"""Installed route/claim race fixture: import probe 86d71120."""

import os
from time import sleep

from flow_sdk.local import task


def record(name):
    descriptor = os.open(name + ".effect", os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(descriptor, b"once\\n")
    finally:
        os.close(descriptor)
    sleep(%s)
''' % BODY_SECONDS


def source():
    bodies = "".join(
        f"\n\n@task\ndef {name}():\n    record(\"{name}\")\n    return {index}\n"
        for index, name in enumerate(TASKS)
    )
    return (HEADER + bodies).encode()


def route_slots(revision):
    """Revision 1 routes to alpha; each activation moves every route to the other slot."""
    return PAIRS[(revision - 1) % 2]


def config(revision):
    slots = list(route_slots(revision))
    policy = {
        "task_routes": {name: slots for name in TASKS},
        "profiles": {slot: {} for pair in PAIRS for slot in pair},
    }
    if revision > 1:
        policy["expected_revision"] = revision - 1
    return policy


class Psql:
    """A persistent psql session inside the private server's container."""

    def __init__(self, case):
        journey = case.journey
        self.proc = subprocess.Popen(
            [*journey.docker, "exec", "-i", journey.name, "psql", "-h", "/run/rustflow",
             "-U", "postgres", "-d", case.pg, "-XAtq", "-v", "ON_ERROR_STOP=0"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            text=True, bufsize=1, env=journey.env,
        )

    def query(self, statement):
        """Rows of one statement; a failed statement prints no rows."""
        self.proc.stdin.write(f"{statement};\n\\echo @@END\n")
        self.proc.stdin.flush()
        lines = []
        while (line := self.proc.stdout.readline()) != "@@END\n":
            require(line != "", "psql session exited")
            lines.append(line.rstrip("\n"))
        return lines

    def close(self):
        if self.proc.poll() is None:
            self.proc.stdin.close()
            self.proc.wait(timeout=10)


class Contender(threading.Thread):
    """Briefly hold the placement authority so claims and activations queue.

    SQLite: an empty ``BEGIN IMMEDIATE`` holds the writer lock. PostgreSQL:
    ``FOR UPDATE`` on the placement head conflicts with both the claims' shared
    lock and the activation's exclusive lock. On release the queued commands
    acquire the authority in an order the store, not this fixture, decides.
    """

    def __init__(self, case, seed):
        super().__init__(daemon=True)
        self.case = case
        self.rng = random.Random(seed)
        self.stop = threading.Event()
        self.holds = 0
        self.error = None

    def run(self):
        psql = conn = None
        try:
            if self.case.pg:
                psql = Psql(self.case)
            else:
                conn = sqlite3.connect(self.case.db, timeout=5, isolation_level=None)
            while not self.stop.is_set():
                if psql is not None:
                    psql.query("BEGIN")
                    require(psql.query(HEAD_LOCK) == ["1"], "contender did not lock the head")
                else:
                    conn.execute("BEGIN IMMEDIATE")
                self.holds += 1
                sleep(self.rng.uniform(0.01, 0.06))
                if psql is not None:
                    psql.query("ROLLBACK")
                else:
                    conn.execute("ROLLBACK")
                sleep(self.rng.uniform(0.005, 0.03))
        except BaseException as error:  # reported by the main thread
            self.error = error
        finally:
            if psql is not None:
                psql.close()
            if conn is not None:
                conn.close()

    def finish(self):
        self.stop.set()
        self.join(timeout=30)
        require(not self.is_alive(), "contender did not stop")
        if self.error is not None:
            raise AssertionError(f"contender failed: {self.error!r}")
        return self.holds


class Observer(threading.Thread):
    """Poll (head, attempts) pairs, each pair from one read snapshot."""

    def __init__(self, case):
        super().__init__(daemon=True)
        self.case = case
        self.stop = threading.Event()
        self.snapshots = []
        self.error = None
        self.psql = None

    def read_sqlite(self, conn):
        conn.execute("BEGIN")
        try:
            (head,) = conn.execute("SELECT coalesce(max(revision), 0) FROM placement_policy").fetchone()
            attempts = conn.execute(
                "SELECT task, epoch, placement_revision, worker, state FROM attempt"
            ).fetchall()
        finally:
            conn.execute("COMMIT")
        return int(head), {
            (task, int(epoch)): (revision, worker, state)
            for task, epoch, revision, worker, state in attempts
        }

    def read_postgres(self):
        # One statement is one snapshot even under READ COMMITTED.
        rows = self.psql.query(
            "SELECT 'H' || coalesce((SELECT revision FROM flow_native_v1.placement_head), 0)"
            " || coalesce((SELECT string_agg(task || ',' || epoch || ',' ||"
            " coalesce(placement_revision::text, '') || ',' || worker || ',' || state, ';')"
            " FROM flow_native_v1.attempt), '')"
        )
        # Before the schema exists the statement fails and prints no row.
        if not rows:
            return 0, {}
        text = rows[-1][1:]
        digits = ""
        while text and text[0].isdigit():
            digits, text = digits + text[0], text[1:]
        attempts = {}
        for item in filter(None, text.split(";")):
            task, epoch, revision, worker, state = item.split(",")
            attempts[(task, int(epoch))] = (int(revision) if revision else None, worker, state)
        return int(digits), attempts

    def run(self):
        try:
            if self.case.pg:
                self.psql = Psql(self.case)
                read = self.read_postgres
            else:
                conn = None

                def read():
                    nonlocal conn
                    if conn is None:
                        if not self.case.db.exists():
                            return 0, {}
                        conn = sqlite3.connect(
                            self.case.db.as_uri() + "?mode=ro", uri=True, timeout=5,
                            isolation_level=None,
                        )
                    try:
                        return self.read_sqlite(conn)
                    except sqlite3.OperationalError as error:
                        if "no such table" in str(error):
                            return 0, {}
                        raise
            while True:
                stopping = self.stop.is_set()
                self.snapshots.append((*read(), monotonic()))
                if stopping:
                    break
                sleep(0.003)
        except BaseException as error:  # reported by the main thread
            self.error = error
        finally:
            if self.psql is not None:
                self.psql.close()

    def finish(self):
        self.stop.set()
        self.join(timeout=30)
        require(not self.is_alive(), "observer did not stop")
        if self.error is not None:
            raise AssertionError(f"observer failed: {self.error!r}")
        return self.snapshots


def head_of(case):
    return json.loads(case.inspect()).get("placement_revision")


def policies(case):
    snapshot = "encode(snapshot, 'hex')" if case.pg else "hex(snapshot)"
    return {
        int(revision): json.loads(bytes.fromhex(encoded))
        for revision, encoded in case.rows(
            f"SELECT revision, {snapshot} FROM {case.schema}placement_policy ORDER BY revision"
        )
    }


def stored_route(policy, task):
    route = policy["task_routes"][task]
    return tuple(sorted(route["slots"])) if isinstance(route, dict) else tuple(sorted(route))


def check_race(case, *, activations, seed, contend):
    rng = random.Random(seed)
    case.exact = source()
    case.source.write_bytes(case.exact)
    accepted_state = "complete" if case.pg else "accepted"
    observer = Observer(case)
    contender = Contender(case, seed)
    procs = []
    activated = 1
    stalled = None

    def launch(operation, revision):
        path = case.cwd / f"placement-{revision}.json"
        path.write_text(json.dumps(config(revision)), encoding="utf-8")
        args = case.cli(operation)
        args[args.index(case.config)] = path
        proc = subprocess.Popen(
            args, cwd=case.cwd, env=case.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, start_new_session=True,
        )
        procs.append((operation, revision, proc))
        return proc

    def claimed():
        return len(observer.snapshots[-1][1]) if observer.snapshots else 0

    observer.start()
    try:
        launch("run", 1)
        deadline = monotonic() + 30
        while claimed() == 0:
            if procs[0][2].poll() is not None:
                stdout, stderr = procs[0][2].communicate(timeout=10)
                raise AssertionError(f"the original run admitted nothing: {stdout}\n{stderr}")
            require(monotonic() < deadline, "the original run admitted nothing")
            sleep(0.005)
        # The store exists now; never create it from the fixture.
        if contend:
            contender.start()
        while activated <= activations and claimed() < len(TASKS):
            # Vary the gap so activations land at different points of claims,
            # bodies and completions.
            sleep(rng.uniform(0.0, 0.1))
            target = activated + 1
            proc = launch("resume", target)
            deadline = monotonic() + 30
            while True:
                if observer.snapshots and observer.snapshots[-1][0] >= target:
                    activated = target
                    break
                if proc.poll() is not None:
                    stalled = (target, proc.returncode)
                    break
                require(monotonic() < deadline, f"revision {target} was not activated")
                sleep(0.002)
            if stalled is not None:
                break
        # The newest accepted cohort finishes the run; earlier ones retire.
        results = []
        for operation, revision, proc in procs:
            stdout, stderr = proc.communicate(timeout=120)
            results.append((operation, revision, proc.returncode, stdout, stderr))
    finally:
        for _, _, proc in procs:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.communicate(timeout=10)
        holds = contender.finish() if contender.is_alive() or contender.ident else 0
        snapshots = observer.finish()

    if stalled is not None:
        # Only a replacement that found no remaining work may decline to activate.
        require(claimed() == len(TASKS), f"replacement {stalled} exited before activation")
    head = snapshots[-1][0]
    require(head == activated, f"head {head} differs from observed activations {activated}")
    require(activated >= min(activations + 1, 4),
            f"only {activated - 1} activations raced claims; raise the task count")

    # Process outcomes. A superseded cohort retires with an incomplete or
    # complete report; the cohort of the head revision completes the run.
    final = None
    for operation, revision, code, stdout, stderr in results:
        case.output(f"{operation} revision {revision}", code, stdout, stderr, (0, 1))
        if revision == head:
            require(code == 0, f"head cohort failed: {stdout}\n{stderr}")
            final = json.loads(stdout)
    require(final is not None and final["placement_revision"] == head
            and all(final["tasks"][name]["value"] == index for index, name in enumerate(TASKS)),
            f"wrong final report: {final}")

    # Accepted history: contiguous, routes as activated, disjoint rosters.
    history = policies(case)
    require(list(history) == list(range(1, head + 1)), f"revision history {list(history)}")
    rosters = {}
    for revision, policy in history.items():
        rosters[revision] = {incarnation: facts["slot"] for incarnation, facts in policy["workers"].items()}
        require(sorted(rosters[revision].values()) == sorted(s for p in PAIRS for s in p),
                f"revision {revision} roster {rosters[revision]}")
        for name in TASKS:
            require(stored_route(policy, name) == route_slots(revision),
                    f"revision {revision} stored route for {name}: {policy['task_routes'][name]}")
    owners = {}
    for revision, roster in rosters.items():
        for incarnation in roster:
            require(incarnation not in owners, f"incarnation {incarnation} reused by {revision}")
            owners[incarnation] = revision

    # Per-attempt revision consistency and no double claim.
    attempts = {(task, int(epoch)): (int(revision), worker, slot, state)
                for task, epoch, revision, worker, slot, state in (
                    (row[0], row[4], row[5], row[2], row[3], row[6]) for row in case.attempts()
                )}
    require(sorted(attempts) == sorted((name, 1) for name in TASKS),
            f"double, missing or retried claims: {sorted(attempts)}")
    case.effects(TASKS)
    first_seen = {}
    previous_head = 0
    for index, (snapshot_head, seen, _) in enumerate(snapshots):
        require(snapshot_head >= previous_head, "observed head moved backwards")
        for key, (revision, worker, _) in seen.items():
            if key not in first_seen:
                first_seen[key] = (previous_head, snapshot_head, index)
            require(revision == attempts[key][0] and worker == attempts[key][1],
                    f"{key} changed its recorded admission while observed")
        previous_head = snapshot_head
    require(set(first_seen) == set(attempts), "observer missed an attempt")
    per_revision = {}
    for key, (revision, worker, slot, state) in attempts.items():
        require(state == accepted_state, f"{key} ended {state}")
        require(owners.get(worker) == revision,
                f"{key}: worker {worker} of revision {owners.get(worker)} admitted under {revision}")
        require(rosters[revision][worker] == slot and slot in route_slots(revision),
                f"{key}: slot {slot} is outside revision {revision}'s route")
        lower, upper, _ = first_seen[key]
        require(lower <= revision <= upper,
                f"{key}: admitted under {revision}, first observed between heads {lower} and {upper}")
        per_revision[revision] = per_revision.get(revision, 0) + 1

    # Admitted under an older revision and still running after a newer
    # activation was observed: completed on the original admission.
    overtaken = set()
    for snapshot_head, seen, _ in snapshots:
        for key, (revision, _, state) in seen.items():
            if revision < snapshot_head and state in ("dispatch", "active"):
                overtaken.add(key)
    # Attempts that first appeared in the same observation window as one or
    # more activations: committed just before (old revision) or after them.
    straddling = [(lower, upper, attempts[key][0])
                  for key, (lower, upper, _) in first_seen.items() if lower < upper]
    before = sum(1 for lower, _, revision in straddling if revision == lower)
    # Closest observed claim on either side of each activation, in ms.
    changes = [snapshots[i][2] for i in range(1, len(snapshots))
               if snapshots[i][0] > snapshots[i - 1][0]]
    appeared = [snapshots[index][2] for _, _, index in first_seen.values()]
    gaps = sorted(min(abs(at - change) for at in appeared) * 1000 for change in changes)
    require(len(per_revision) >= 3, f"too few revisions admitted work: {per_revision}")
    require(overtaken, "no admitted attempt was running across an activation")
    label = "PostgreSQL" if case.pg else "SQLite"
    print(
        f"Route/claim race ({label}, seed {seed}): {head - 1} activations, "
        f"{len(snapshots)} snapshots, attempts per revision {dict(sorted(per_revision.items()))}, "
        f"{len(overtaken)} admitted attempts overtaken by an activation, "
        f"{len(straddling)} attempts first observed across an activation "
        f"({before} under the older revision), "
        f"claim-to-activation gaps ms min/median {gaps[0]:.1f}/{gaps[len(gaps) // 2]:.1f}, "
        f"{holds} authority holds{'' if contend else ' (uncontended round)'}",
        flush=True,
    )


GATED = b'''\
"""Installed queued-claim fixture: import probe 86d71120."""

from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def gate(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")
    deadline = monotonic() + 60
    while not Path(name + ".go").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.005)


@task
def first():
    gate("first")
    return 1


@task
def second():
    gate("second")
    return 2
'''


def blocked_by(monitor, holder):
    """Sessions queued on the placement head behind the holder, directly or not.

    The first waiter waits on the holder's transaction; later waiters queue on
    the row's tuple lock held by that first waiter.
    """
    return [
        tuple(row.split("|", 1)) for row in monitor.query(
            "SELECT pid, CASE WHEN query LIKE '%FOR UPDATE%' THEN 'activation' "
            "WHEN query LIKE '%FOR SHARE%' THEN 'claim' ELSE 'other' END "
            "FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
            "AND query LIKE '%flow_native_v1.placement_head%' "
            f"AND pid <> {holder} AND cardinality(pg_blocking_pids(pid)) > 0 ORDER BY pid"
        )
    ]


def check_queued_claim(case):
    """PostgreSQL: an excluded worker's claim queued behind a committed activation.

    The fixture holds the placement head ``FOR UPDATE``. The replacement's
    activation queues on it first; the original worker then finishes its
    admitted body and its claim of the other ready task queues behind the
    activation. After the release the activation commits first, the queued
    claim validates the new revision and is not admitted, and the replacement's
    own worker takes the task under the new revision.
    """
    tasks = ("first", "second")
    case.exact = GATED
    case.source.write_bytes(GATED)

    def policy(revision):
        slot = route_slots(revision)[0]
        config = {"task_routes": {name: [slot] for name in tasks},
                  "profiles": {"alpha": {}, "beta": {}}}
        if revision > 1:
            config["expected_revision"] = revision - 1
        return config

    def attempts():
        return {row[0]: row for row in case.attempts()}

    def created():
        # The run creates the schema; until then there is nothing to read.
        if not case.rows("SELECT 1 FROM pg_tables WHERE schemaname = 'flow_native_v1' "
                         "AND tablename = 'attempt'"):
            return {}
        return attempts()

    def launch(operation, revision):
        path = case.cwd / f"placement-{revision}.json"
        path.write_text(json.dumps(policy(revision)), encoding="utf-8")
        args = case.cli(operation)
        args[args.index(case.config)] = path
        return subprocess.Popen(args, cwd=case.cwd, env=case.env, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True, start_new_session=True)

    def wait(label, predicate, procs, seconds):
        deadline = monotonic() + seconds
        while not (value := predicate()):
            for proc in procs:
                if proc.poll() is not None:
                    stdout, stderr = proc.communicate(timeout=10)
                    raise AssertionError(f"{label}: a process exited {proc.returncode}\n"
                                         f"{stdout}\n{stderr}")
            require(monotonic() < deadline, f"{label}: timed out")
            sleep(0.002)
        return value

    holder = monitor = None
    procs = []
    try:
        original = launch("run", 1)
        procs.append(original)
        admitted = wait("original admission", created, procs, 30)
        require(len(admitted) == 1, f"one alpha worker admitted {admitted}")
        (running, row), = admitted.items()
        waiting = next(name for name in tasks if name != running)
        require(row[3:6] == ("alpha", 1, 1), f"original admission {row}")
        holder, monitor = Psql(case), Psql(case)
        [holder_pid] = holder.query("SELECT pg_backend_pid()")
        holder.query("BEGIN")
        require(holder.query(HEAD_LOCK) == ["1"], "fixture did not lock the placement head")
        replacement = launch("resume", 2)
        procs.append(replacement)
        wait("activation queued behind the held head",
             lambda: [kind for _, kind in blocked_by(monitor, holder_pid)] == ["activation"],
             procs, 30)
        (case.cwd / f"{running}.go").touch()
        queued = wait("excluded claim queued behind the activation",
                      lambda: sorted(kind for _, kind in blocked_by(monitor, holder_pid))
                      == ["activation", "claim"] and blocked_by(monitor, holder_pid), procs, 10)
        require(attempts()[running][6] == "complete" and waiting not in attempts(),
                f"queued state {attempts()}")
        holder.query("ROLLBACK")
        # The superseded original may retire now; the replacement must not.
        wait("replacement claim", lambda: waiting in attempts(), [replacement], 30)
    finally:
        for session in (holder, monitor):
            if session is not None:
                session.close()
        for name in tasks:
            (case.cwd / f"{name}.go").touch()
        results = []
        for proc in procs:
            try:
                results.append((proc, *proc.communicate(timeout=30)))
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.communicate(timeout=10)
                raise
    history = policies(case)
    require(list(history) == [1, 2], f"revision history {list(history)}")
    roster = {revision: {i: f["slot"] for i, f in policy["workers"].items()}
              for revision, policy in history.items()}
    final = attempts()
    claim = final[waiting]
    require(claim[4:6] == (1, 2) and claim[3] == "beta" and roster[2].get(claim[2]) == "beta",
            f"{waiting} was not admitted to the new revision's worker: {claim}")
    require(final[running][2:] == row[2:6] + ("complete",),
            f"the admitted attempt changed: {final[running]} from {row}")
    require(sorted(final) == sorted(tasks) and len(case.attempts()) == 2,
            f"double claim: {case.attempts()}")
    (_, out, err), (_, report, rerr) = results[0], results[1]
    case.output("superseded original run", original.returncode, out, err, (0, 1))
    report = json.loads(case.output("replacement", replacement.returncode, report, rerr, (0,)))
    require(report["placement_revision"] == 2
            and [report["tasks"][name]["value"] for name in tasks] == [1, 2],
            f"replacement report {report}")
    case.effects(tasks)
    print(f"Queued claim (PostgreSQL): activation committed first; the original alpha "
          f"worker's queued claim of {waiting} was not admitted; beta took it under "
          f"revision 2 ({len(queued)} blocked sessions observed)", flush=True)


def run_cases(journey, postgres, rounds, activations, seed):
    for number in range(rounds):
        case = Case(journey, f"route_claim_race_{number}", postgres)
        # Odd rounds also queue claims and activations behind brief holds.
        check_race(case, activations=activations, seed=seed + number, contend=number % 2 == 1)
    if postgres:
        check_queued_claim(Case(journey, "route_claim_queued", True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image for --postgres")
    parser.add_argument("--rounds", type=int, default=2, help="independent fresh stores")
    parser.add_argument("--activations", type=int, default=24, help="most route moves per store")
    parser.add_argument("--seed", type=int, default=3601, help="activation timing seed")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    if args.rounds < (0 if args.postgres else 1) or args.activations < 3:
        parser.error("use at least one round and three activations")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-route-race-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve() if docker else None)
            install(root, wheel, journey.env)
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "use a shorter TMPDIR")
                with journey.server(args.image) as version:
                    backend = f"PostgreSQL {version}"
                    run_cases(journey, True, args.rounds, args.activations, args.seed)
            else:
                run_cases(journey, False, args.rounds, args.activations, args.seed)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed route/claim race ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed route/claim race ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
