"""History export before run removal: the ``history.export`` job and ``rflow history export-engine``, from an exact installed wheel.

    python3 -B tests/installed/history_export_job.py WHEEL [--postgres] [--s3]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, and
with the history destination a local directory or (``--s3``) a prefix of a
bucket on a disposable MinIO (``s3://``, credentials from an owner-private
keys file), a
project with one two-task flow (``etl.orders``), ``retention.runs.keep-last:
1`` and ``auto-maintenance: false`` is planned and applied with ``flow
project plan/apply``, runs are submitted by flow name and run by ``flow
worker``, and runs are removed only by ``rflow maintenance run``. The journey
checks that:

1. (R32-PC07-1) without a history destination ``rflow project show``
   resolves ``generate.history.export`` to false, and show and the plan
   carry ``HISTORY_NOT_ARCHIVED``; the ``history.export`` job is listed,
   implemented, never due and never claimed, nothing is written, and a run
   ``rflow maintenance run`` removes leaves a tombstone naming no batch and
   no archive. ``rflow maintenance run --job history.export`` is refused
   with ``MAINTENANCE_JOB`` (R32-PC07-5);
2. (R32-PC07-2, R32-PC07-5) with a history destination applied the warning
   is gone and the job is due. A tasks-only worker runs its tasks and never
   claims it, nor a worker whose profile's destinations omit it. The
   finished runs are kept with ``unexported_history`` and ``flow
   maintenance run`` removes none of them;
3. (R32-PC07-4) ``rflow history export-engine`` stopped between writing a
   run batch and acknowledging it (``RUSTFLOW_HISTORY_CRASH=after-write``)
   leaves the batch open and the run still kept; a second stopped export
   writes the same files. Other bytes under the run batch's name are never
   replaced: the export fails with ``HISTORY_BATCH_DIVERGED`` and
   acknowledges nothing. With the run batch removed the next export writes
   it byte for byte and acknowledges it; nothing more is exported after
   that (R32-PC07-7 with ``--s3``);
4. (R32-PC07-2, R32-PC07-3) ``rflow maintenance run`` then removes the
   archived run; its tombstone names the batch, and ``rflow deploy inspect``
   answers from the tombstone and the batch file, with each task's final
   state and each accepted outcome naming an outcome batch that is in the
   archive, also with every other file of the archive moved away; with the
   batch file gone it answers ``HISTORY_BATCH_UNAVAILABLE``, with other
   bytes under its name (the same size, or the pinned bytes followed by
   more) ``HISTORY_BATCH_DIVERGED`` and, on S3 with the keys refused or the
   applied endpoint unreachable (a closed loopback port),
   ``HISTORY_DESTINATION_UNAVAILABLE`` (R32-PC07-8 with ``--s3``);
5. (R32-PC07-5) a default worker that exits after its tasks archives its run
   first, also with ``auto-maintenance`` off; a later idle worker finds
   nothing to export and writes nothing; a ``history``-role worker whose
   profile lists the destination archives a tasks-only worker's run.

The guard and the run batches on every store are covered by the engine and
reader conformance cases.
"""

import argparse
import contextlib
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import quote

from destination_fixture import Directory, Prefix
from local_preview import ROOT, require
from minio_fixture import Minio, store_config
from postgres_preview import Journey

# `rflow history export-engine --postgres` reads the engine's own schema.
SCHEMA = "flow_native_v2"
DATABASE = "archive"
PASSWORD = "rflow-history-password-never-in-a-plan"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
    auto-maintenance: false
retention:
  runs:
    keep-last: 1
"""
FLOW = """\
from rflow.local import task


@task
def extract():
    return [1, 2, 3]


@task(inputs={"rows": "extract"})
def orders(rows):
    return len(rows)
"""
DESTINATION = """\
destinations:
  archive:
    kind: history
{location}
  docs:
    kind: contracts
    location: ../contracts
workers:
  profiles:
    elsewhere:
      destinations: [docs]
    archiver:
      roles: [history]
      destinations: [archive]
"""
# Run argv[2:] as a forked child and write its peak RSS (KiB) to argv[1].
PEAK = """\
import os, sys
pid = os.fork()
if pid == 0:
    os.execv(sys.argv[2], sys.argv[2:])
_, status, usage = os.wait4(pid, 0)
with open(sys.argv[1], "w") as out:
    out.write(str(usage.ru_maxrss))
sys.exit(os.waitstatus_to_exitcode(status))
"""
BUCKET = "rf-history"
CRASH = "RUSTFLOW_HISTORY_CRASH"
JOB = "history.export"
WARNING = "HISTORY_NOT_ARCHIVED"


class Case:
    def __init__(self, journey, postgres, minio=None):
        self.journey, self.postgres, self.minio = journey, postgres, minio
        self.root = journey.root / "history-job"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        (self.project / "flows" / "etl").mkdir(parents=True)
        self.empty.mkdir()
        if minio is None:
            self.archive = Directory(self.root / "history")
            self.object_store = []
            self.location = "    location: ../history"
        else:
            self.archive = Prefix(minio, BUCKET, "sales/history")
            self.keys = store_config(self.root / "s3.json", minio.endpoint, BUCKET, minio.user,
                                     minio.password)
            self.object_store = ["--object-store", self.keys]
            self.location = (f"    location: {self.archive.location}\n"
                             f"    endpoint: {json.dumps(minio.endpoint)}\n"
                             f"    credentials: {{file: {json.dumps(str(self.keys))}}}")
        self.profile = self.root / "profile.json"
        self.runs, self.plans = [], 0
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                       "password: {env: RFLOW_PASSWORD}}}")
            self.env = {**journey.flow_env(DATABASE), "RFLOW_PASSWORD": PASSWORD}
            self.store = ["--postgres"]
        else:
            db = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(db)}
            backend = f"{{sqlite: {json.dumps(str(db))}}}"
            self.env = dict(journey.env)
            self.store = ["--db", str(db)]
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        self.base = PROJECT.format(backend=backend)
        (self.project / "flows" / "etl" / "orders.py").write_text(FLOW)

    def command(self, label, *args, cwd=None, env=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.empty,
                                    env=env or self.env, code=code, error=error)

    def json(self, label, *args, **kwargs):
        return json.loads(self.command(label, *args, **kwargs))

    def apply(self, extra=""):
        """Plan and apply; the plan's warnings."""
        (self.project / "rflow_project.yml").write_text(self.base + extra)
        self.plans += 1
        plan = self.root / f"plan-{self.plans}.json"
        report = self.json("project plan", "project", "plan", "--out", plan, "--json",
                           cwd=self.project)
        if self.minio is not None:
            require(self.minio.password.encode() not in plan.read_bytes(),
                    "the plan holds the S3 secret key")
        applied = self.json("project apply", "project", "apply", plan, "--json", cwd=self.project)
        require(applied["generation"] == self.plans, f"project apply: {applied}")
        return report["warnings"]

    def show(self):
        return self.json("project show", "project", "show", "--json", cwd=self.project)

    def submit(self):
        run_id = f"orders-{len(self.runs) + 1}"
        self.runs.append(run_id)
        self.command(f"submit {run_id}", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                     run_id, "--profile", self.profile)
        return run_id

    def worker(self, *options):
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1",
                              *options)
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        return next(e for e in events if e.get("event") == "exited")

    def job(self):
        status = self.json("maintenance status", "maintenance", "status", "--profile",
                           self.profile, "--json")
        return next(job for job in status["jobs"] if job["kind"] == JOB)

    def maintenance(self, *args, code=0, error=None):
        stdout = self.command(f"maintenance run {' '.join(args)}", "maintenance", "run",
                              "--profile", self.profile, *args, "--json", code=code, error=error)
        if code != 0:
            return None
        return {job["kind"]: job for job in json.loads(stdout)["jobs"]}

    def removed(self):
        """The runs one ``rflow maintenance run`` removes."""
        return self.maintenance()["retention.runs"]["removed"]

    def explain(self, run_id):
        return self.json(f"retention explain {run_id}", "retention", "explain", run_id,
                         "--profile", self.profile, "--json")["runs"][0]

    def inspect(self, run_id):
        return self.json(f"inspect {run_id}", "deploy", "inspect", "--run-id", run_id,
                         "--profile", self.profile)

    def inspect_peak(self, run_id):
        """`deploy inspect` of `run_id` and the peak resident memory, in
        bytes, of the command and every process it waited for. A fresh
        launcher forks the command, so the peak is the command's own and not
        this process's (which a spawned child's exec would record)."""
        peak = self.root / "peak"
        result = subprocess.run(
            [sys.executable, "-I", "-c", PEAK, peak, self.journey.flow, "deploy", "inspect",
             "--run-id", run_id, "--profile", self.profile],
            cwd=self.empty, env=self.env, stdin=subprocess.DEVNULL, capture_output=True,
            check=False)
        text = result.stdout.decode("utf-8", errors="replace")
        require(result.returncode == 0, f"inspect {run_id}: {result.returncode}: "
                f"{text[-2000:]} {result.stderr[-2000:]!r}")
        return json.loads(text), int(peak.read_text()) * 1024

    def export(self, env=None, code=0, error=None):
        stdout = self.command("history export-engine", "history", "export-engine",
                              self.archive.location, *self.object_store, *self.store, env=env,
                              code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    @contextlib.contextmanager
    def refused_keys(self):
        """The keys file holds a secret the store refuses, then the right one."""
        store_config(self.keys, self.minio.endpoint, BUCKET, self.minio.user, "RF_WRONG_SECRET_KEY")
        try:
            yield
        finally:
            store_config(self.keys, self.minio.endpoint, BUCKET, self.minio.user,
                         self.minio.password)


def steps(exited):
    return [step for step in exited["maintenance"] if step["kind"] == JOB]


def files(archive):
    """Every file or object of `archive`, by name, with its bytes."""
    return archive.files()


def run_batches(archive):
    """Each run batch file, checked: its name, document and runs by id."""
    out = {}
    for name, data in files(archive).items():
        if not name.startswith("runs-"):
            continue
        document = json.loads(data)
        require(document["schema"] == "rustflow.history-runs/1"
                and name == f"runs-{document['batch'].removeprefix('sha256:')}.json"
                and data.endswith(b"\n") and document["namespace"] == "sales"
                and data == (json.dumps(document, sort_keys=True, separators=(",", ":"))
                             + "\n").encode(),
                f"run batch {name}: {data[:200]!r}")
        out[name] = document
    return out


def archived(archive):
    """Every archived run id, each in exactly one batch."""
    runs = [run["run"] for document in run_batches(archive).values()
            for run in document["runs"]]
    require(len(runs) == len(set(runs)), f"a run is archived twice: {runs}")
    return set(runs)


def reasons(case, run_id):
    view = case.explain(run_id)
    return view["state"], view.get("reasons", [])


def no_destination(case):
    # 1. No history destination: off, warned, no job, nothing archived.
    document = case.show()
    export = document["settings"]["generate"]["history"]["export"]
    require(export["value"] is False and export["origin"] == "derived",
            f"history export without a destination: {export}")
    require([w["code"] for w in document["warnings"]].count(WARNING) == 1,
            f"show warnings: {document['warnings']}")
    first = case.submit()
    exited = case.worker()
    require(exited["succeeded"] == 2 and not steps(exited), f"default worker: {exited}")
    job = case.job()
    require(job["implemented"] and not job["due"] and job["epoch"] == 0
            and job["deletes"] is False, f"{JOB} without a destination: {job}")
    case.maintenance("--job", JOB, code=2, error="MAINTENANCE_JOB")
    case.submit()
    require(case.worker()["succeeded"] == 2, "second run")
    require(case.removed() == [first], "keep-last 1 removes the first run")
    report = case.inspect(first)
    require(report["state"] == "removed" and report["tombstone"]["archive_batch"] is None
            and report["archive"] is None, f"tombstone without export: {report}")
    require(not case.archive.exists(), "history was written without a destination")


def destination(case):
    # 2. A history destination: kept until archived; only a history worker
    # that may write it exports.
    warnings = case.apply(DESTINATION.format(location=case.location))
    require(WARNING not in [w["code"] for w in warnings], f"plan warnings: {warnings}")
    document = case.show()
    export = document["settings"]["generate"]["history"]["export"]
    require(export["value"] is True and export["origin"] == "derived", f"export: {export}")
    require(WARNING not in [w["code"] for w in document["warnings"]], "warned with a destination")
    require(case.job()["due"], f"{JOB} is not due with a destination: {case.job()}")
    case.submit()
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 2 and not steps(tasks), f"tasks-only worker: {tasks}")
    elsewhere = case.worker("--profile-name", "elsewhere")
    require(not steps(elsewhere), f"a worker without the destination claimed {JOB}: {elsewhere}")
    require(not case.archive.exists(), "a worker that may not write it wrote the archive")
    second = case.runs[1]
    require(reasons(case, second) == ("kept", ["unexported_history"]),
            f"{second}: {case.explain(second)}")
    require(case.removed() == [], "a run was removed before its history was archived")


def crash(case):
    # 3. Stopped between write and acknowledgement: the same bytes again.
    stopped = {**case.env, CRASH: "after-write"}
    case.export(env=stopped, code=86)
    written = files(case.archive)
    batches = run_batches(case.archive)
    require(len(batches) == 1 and any(n.startswith("batch-") for n in written)
            and any(n.startswith("outcomes-") for n in written), f"stopped export: {sorted(written)}")
    require(case.archive.private(), "the archive was created non-private")
    [(name, document)] = batches.items()
    require({run["run"] for run in document["runs"]} == set(case.runs[1:]),
            f"run batch members: {document['runs']}")
    second = case.runs[1]
    require(reasons(case, second) == ("kept", ["unexported_history"]),
            f"open batch released {second}: {case.explain(second)}")
    require(case.removed() == [], "a run of an unacknowledged batch was removed")
    case.export(env=stopped, code=86)
    require(files(case.archive) == written, "a second stopped export differs")
    # Other bytes under the batch's name are never replaced.
    other = b'{"schema":"not-this-batch"}\n'
    case.archive.remove(name)
    case.archive.write(name, other)
    case.export(code=2, error="HISTORY_BATCH_DIVERGED")
    require(files(case.archive) == {**written, name: other}, "a diverged batch was replaced")
    require(reasons(case, second) == ("kept", ["unexported_history"]),
            f"a diverged batch was acknowledged: {case.explain(second)}")
    case.archive.remove(name)
    replay = case.export()
    [batch] = replay["run_batches"]
    require(batch["file"] == name and replay["batches"] == [] and replay["open_run_batch"] is None
            and replay["backend"] == ("postgres" if case.postgres else "sqlite")
            and batch["sha256"] == "sha256:" + hashlib.sha256(written[name]).hexdigest(),
            f"replay: {replay}")
    require(files(case.archive) == written, "the replayed batch differs")
    again = case.export()
    require(again["batches"] == [] and again["run_batches"] == [] and again["pending"] == 0
            and files(case.archive) == written, f"exported after the replay: {again}")
    return document


def removed(case, document):
    # 4. Removed once archived; inspect answers from the tombstone and the
    # one batch file.
    second, newest = case.runs[1], case.runs[2]
    require(reasons(case, second)[0] == "due", f"{second}: {case.explain(second)}")
    require(case.removed() == [second], f"after the export: {case.explain(second)}")
    require(reasons(case, newest)[0] == "kept", f"{newest} is kept by keep-last")
    name = f"runs-{document['batch'].removeprefix('sha256:')}.json"
    report = case.inspect(second)
    require(report["state"] == "removed" and report["tombstone"]["archive_batch"]
            == document["batch"] and "tasks" not in report, f"inspect {second}: {report}")
    archive = report["archive"]
    entry = next(run for run in document["runs"] if run["run"] == second)
    require(archive["batch"] == document["batch"] and archive["destination"] == "archive"
            and archive["file"] == name and archive["run"] == entry, f"archive: {archive}")
    require(entry["outcome"] == "succeeded" and entry["flow"] == "etl.orders"
            and entry["tasks"] == 2
            and [(i["task"], i["state"]) for i in entry["invocations"]]
            == [("extract", "succeeded"), ("orders", "succeeded")]
            and sorted(o["task"] for o in entry["outcomes"]) == ["extract", "orders"],
            f"archived run: {entry}")
    for outcome in entry["outcomes"]:
        manifest = f"batch-{outcome['batch'].removeprefix('sha256:')}.json"
        require(manifest in files(case.archive), f"no outcome batch {manifest}")
        require(outcome["event"] in json.loads(files(case.archive)[manifest])["member_ids"],
                f"{outcome['event']} is not in {manifest}")
    # Only the one batch file is read.
    aside = files(case.archive)
    for other in aside:
        if other != name:
            case.archive.remove(other)
    require(case.inspect(second) == report, "inspect read another batch")
    case.archive.remove(name)
    missing = case.inspect(second)["archive"]
    require(missing == {"batch": document["batch"], "error": "HISTORY_BATCH_UNAVAILABLE"},
            f"inspect without the batch file: {missing}")
    case.archive.write(name, aside[name][:-1] + b" \n")
    diverged = case.inspect(second)["archive"]
    require(diverged == {"batch": document["batch"], "error": "HISTORY_BATCH_DIVERGED"},
            f"inspect of other bytes: {diverged}")
    case.archive.remove(name)
    # The pinned bytes followed by 64 MiB more: the object is not the batch,
    # and the read is bounded by the pinned size, so the command's peak
    # memory stays far below what reading the object would take.
    case.archive.write(name, aside[name])
    _, baseline = case.inspect_peak(second)
    extra = 64 << 20
    case.archive.remove(name)
    case.archive.write(name, aside[name] + b" " * extra)
    longer, peak = case.inspect_peak(second)
    require(longer["archive"] == {"batch": document["batch"], "error": "HISTORY_BATCH_DIVERGED"},
            f"inspect of a longer object: {longer}")
    require(peak < baseline + extra // 2,
            f"inspect of a longer object peaked at {peak} bytes ({baseline} for the batch)")
    print(f"inspect peak RSS: {baseline} bytes for the batch, {peak} bytes with "
          f"{extra} bytes more in the object")
    case.archive.remove(name)
    for other, data in aside.items():
        case.archive.write(other, data)
    if case.minio is not None:
        with case.refused_keys():
            refused = case.inspect(second)["archive"]
        require(refused == {"batch": document["batch"],
                            "error": "HISTORY_DESTINATION_UNAVAILABLE"},
                f"inspect with refused keys: {refused}")
        # The applied endpoint cannot be reached: nothing listens on it.
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            closed = f"http://127.0.0.1:{probe.getsockname()[1]}"
        case.apply(DESTINATION.format(location=case.location.replace(
            json.dumps(case.minio.endpoint), json.dumps(closed))))
        unreachable = case.inspect(second)["archive"]
        require(unreachable == {"batch": document["batch"],
                                "error": "HISTORY_DESTINATION_UNAVAILABLE"},
                f"inspect with an unreachable endpoint: {unreachable}")
        case.apply(DESTINATION.format(location=case.location))
    require(case.inspect(second) == report, "inspect after the archive was restored")


def exits_after_tasks(case):
    # 5. A default worker archives its run before it exits; an idle one
    # writes nothing; a history worker archives a tasks-only worker's run.
    run_id = case.submit()
    exited = case.worker()
    exported = steps(exited)
    require(exited["succeeded"] == 2 and exported
            and not any(step["refused"] for step in exported) and exported[-1]["items"],
            f"the worker did not archive its run: {exited}")
    require(run_id in archived(case.archive), f"{run_id} is not archived")
    before = files(case.archive)
    idle = case.worker()
    require(idle["claimed"] == 0 and not steps(idle), f"idle worker with nothing to export: {idle}")
    require(files(case.archive) == before, "an idle worker changed the archive")
    later = case.submit()
    require(case.worker("--role", "tasks")["succeeded"] == 2, "tasks-only worker")
    require(later not in archived(case.archive), "a tasks-only worker archived")
    archiver = case.worker("--profile-name", "archiver")
    [step] = steps(archiver)
    require(archiver["claimed"] == 0 and step["items"] and later in archived(case.archive),
            f"history worker: {archiver}")
    job = case.job()
    require(job["cursor"] == step["items"][-1] and job["last_error"] is None, f"status: {job}")
    require(archived(case.archive) == set(case.runs[1:]), f"archived: {archived(case.archive)}")


def run(journey, postgres, minio=None):
    case = Case(journey, postgres, minio)
    case.command("deploy init", "deploy", "init", "--profile", case.profile)
    warnings = case.apply()
    require([w["code"] for w in warnings].count(WARNING) == 1, f"plan warnings: {warnings}")
    no_destination(case)
    destination(case)
    document = crash(case)
    removed(case, document)
    exits_after_tasks(case)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    parser.add_argument("--s3", action="store_true",
                        help="write the history destination to a disposable MinIO bucket")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = ("PostgreSQL" if args.postgres else "SQLite") + (", S3" if args.s3 else "")
    try:
        with tempfile.TemporaryDirectory(prefix="r32-history-export-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres or args.s3 else None
            if args.postgres or args.s3:
                require(docker is not None, "the PostgreSQL and MinIO fixtures need Docker")
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with contextlib.ExitStack() as stack:
                if args.postgres:
                    stack.enter_context(journey.server(args.image))
                minio = None
                if args.s3:
                    minio = stack.enter_context(Minio(root, docker, name=f"{root.name}-minio"))
                    minio.make_bucket(BUCKET, versioned=False)
                    journey.sentinels = (*journey.sentinels, minio.password)
                run(journey, args.postgres, minio)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed history export ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed history export ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
