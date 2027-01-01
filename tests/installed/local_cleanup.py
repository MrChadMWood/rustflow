"""Local cleanup: a SQLite target deletes nothing on its own, and
``rflow maintenance run`` removes what the rules allow, from an exact
installed wheel.

    python3 -B tests/installed/local_cleanup.py WHEEL [--postgres]

From a fresh venv with the wheel installed, through the installed ``rflow``,
a project with one target ``local`` (a SQLite file, or with ``--postgres``
a disposable socket-only PostgreSQL 16.4 schema), a local artifact
directory, a catalog destination and rules that let almost everything go
(``retention.runs.keep-last: 1``, ``retention.workers.idle: 1s``, the
orphan sweep with a one-second grace, ``retention.catalog.keep-generations:
1``):

1. (R32-LC01-1) ``rflow project show`` lists ``targets.local.auto-maintenance``
   with its derived default: ``false`` for SQLite, ``true`` for PostgreSQL;
   ``rflow maintenance status`` reports the same;
2. (R32-LC01-2) on SQLite, three runs of the single scheduled-job command
   ``rflow run --target local daily`` (with the test-only ``--reap-idle-ms 1``
   that makes the reap due at once), a plain ``rflow worker`` after every
   rule's age and interval has passed, and three ``rflow run tasks.py``
   runs on a store of their own delete nothing: every run, worker
   registration, the orphan object and every catalog generation stays, no
   worker takes a step that deletes, and the worker names each kind it
   leaves with ``not_automatic``. On PostgreSQL the same workers take the
   kinds that delete on their own once due: the first scheduled job reads
   the target's artifact store and its sweep condemns the orphan, which
   stays condemned until a pass an hour later; two more runs with
   ``--no-maintenance`` and a second orphan are left for the steps below;
3. (R32-LC01-3) ``rflow maintenance run --target local --dry-run --json``
   names the runs, registrations, orphan and generations that would go and
   writes nothing: the deployment (every row) and the artifact and catalog
   directories are unchanged;
4. (R32-LC01-4) ``rflow maintenance run --target local --json`` removes
   exactly what the dry run named of the runs and generations, condemns the
   orphan (a later run deletes it once it stayed unreferenced for the sweep
   interval, one hour by default; there the test-only ``--sweep-interval-ms
   1``), and names all of it with every object still condemned (on
   PostgreSQL the first orphan too); a removed run answers with its tombstone, the kept run stays;
   ``--job artifacts.sweep`` then deletes the orphan and runs nothing else,
   and a ``--job`` that deletes nothing is refused;
5. (R32-LC01-5, SQLite) with ``auto-maintenance: true`` applied, ``flow
   project show`` reports it as explicit, ``maintenance status`` as
   ``true``, and the next ``rflow run --target local`` worker reaps the
   drained registration of the earlier ``maintenance run`` on its own and
   prunes the catalog to one generation.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_tidy"
DATABASE = "tidy"
PASSWORD = "rflow-tidy-password-never-in-a-plan"
PROJECT = """\
version: 1
name: tidy
default-target: local
targets:
  local:
    backend: {backend}
    artifacts: {{local: artifacts}}
{auto}destinations:
  site:
    kind: catalog
    location: site
retention:
  runs: {{keep-last: 1}}
  workers: {{idle: 1s}}
  orphans: {{sweep: true, grace: 1s}}
  catalog: {{keep-generations: 1}}
"""
DAILY = """\
from rflow.local import task


@task
def first():
    return 1


@task(inputs={"x": "first"})
def second(x):
    return x + 1
"""
DELETING = {"artifacts.sweep", "retention.automation", "retention.runs", "retention.values",
            "workers.reap"}
RUN_KINDS = ["artifacts.sweep", "catalog.export", "retention.automation", "retention.runs",
             "retention.values", "workers.reap"]


def events(stdout):
    found = []
    for line in stdout.splitlines():
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict) and "event" in value:
            found.append(value)
    return found


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "tidy"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.cas = self.project / "artifacts"
        self.site = self.project / "site"
        self.profile = self.root / "profile.json"
        self.env = {**journey.env, "RFLOW_PASSWORD": PASSWORD}
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            self.backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                            "password: {env: RFLOW_PASSWORD}}}")
        else:
            self.database = self.project / ".rflow" / "local.db"
            fields = {"backend": "sqlite", "path": str(self.database)}
            self.backend = "{sqlite: .rflow/local.db}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "tidy", **fields}))
        self.profile.chmod(0o600)
        (self.project / "flows" / "daily.py").write_text(DAILY)
        self.plans = 0

    def write(self, automatic=None):
        auto = "" if automatic is None else f"    auto-maintenance: {str(automatic).lower()}\n"
        (self.project / "rflow_project.yml").write_text(
            PROJECT.format(backend=self.backend, auto=auto))

    def flow(self, label, *args, code=0, error=None, cwd=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.project,
                                    env=self.env, code=code, error=error)

    def json(self, label, *args, **kwargs):
        return json.loads(self.flow(label, *args, **kwargs))

    def apply(self):
        self.plans += 1
        out = self.root / f"plan-{self.plans}.json"
        self.flow("project plan", "project", "plan", "--out", out, "--json")
        return self.json("project apply", "project", "apply", out, "--json")

    def show(self):
        return self.json("project show", "project", "show", "--json")["settings"]

    def status(self):
        return self.json("maintenance status", "maintenance", "status", "--target", "local",
                         "--json")

    def scheduled(self, run_id):
        """One ``rflow run --target local daily``: its ``exited`` event."""
        stdout = self.flow(f"rflow run {run_id}", "run", "--target", "local", "daily", "--run-id",
                           run_id, "--reap-idle-ms", "1")
        [exited] = [e for e in events(stdout) if e["event"] == "exited"]
        require(exited["succeeded"] == 2, f"{run_id}: {exited}")
        return exited

    def maintenance(self, *args, code=0, error=None):
        stdout = self.flow(f"maintenance run {' '.join(args)}", "maintenance", "run", "--target",
                           "local", *args, "--json", code=code, error=error)
        if code != 0:
            return None
        report = json.loads(stdout)
        require(report["version"] == 1, f"maintenance run: {report}")
        return report

    def workers(self):
        listed = self.json("workers list", "workers", "list", "--profile", self.profile)
        return {worker["incarnation"]: worker for worker in listed["workers"]}

    def retained(self):
        report = self.json("retention explain", "retention", "explain", "--profile",
                           self.profile, "--json")
        return {row["run"]: row["state"] for row in report["runs"]}

    def snapshot(self):
        """Every row of the deployment, and every file of the directories
        maintenance may remove from."""
        if self.postgres:
            rows = self.journey.snapshot(DATABASE)
        else:
            connection = sqlite3.connect(self.database)
            try:
                rows = tuple(connection.iterdump())
            finally:
                connection.close()
        files = tuple(sorted(str(path.relative_to(self.project))
                             for directory in (self.cas, self.site)
                             for path in directory.rglob("*")))
        return rows, files

    def generations(self):
        directory = self.site / "generations"
        return sorted(p.name for p in directory.iterdir()) if directory.is_dir() else []

    def orphan(self, name):
        data = f"an object no value names: {name}".encode()
        digest = "sha256:" + hashlib.sha256(data).hexdigest()
        hexes = digest.removeprefix("sha256:")
        path = self.cas / "sha256" / hexes[:2] / hexes[2:]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        written = time.time() - 3600
        os.utime(path, (written, written))
        return digest, path


def by_kind(report):
    return {job["kind"]: job for job in report["jobs"]}


def deleting_steps(exited):
    return [step for step in exited["maintenance"] if step["kind"] in DELETING]


def steps(case, postgres):
    # 1. The derived default, shown with its origin.
    case.write()
    shown = case.show()["targets"]["local"]["auto-maintenance"]
    require(shown["value"] is postgres and shown["origin"] == "derived",
            f"auto-maintenance: {shown}")
    (case.project / ".rflow").mkdir()
    case.flow("deploy init", "deploy", "init", "--target", "local")
    case.apply()
    status = case.status()
    require(status["automatic"] == {"value": postgres, "origin": "derived"},
            f"status automatic: {status['automatic']}")
    require({job["kind"] for job in status["jobs"] if job["deletes"]} == DELETING,
            f"deleting kinds: {status['jobs']}")
    digest, orphan = case.orphan("first")
    # On PostgreSQL the automatic sweep condemns it; it stays until removed.
    condemned, first = [], orphan

    # 2. Repeated past every interval: nothing goes on SQLite.
    exits = [case.scheduled(f"r{n}") for n in (1, 2, 3)]
    time.sleep(1.5)  # past retention.workers.idle and the orphans' grace
    idle = events(case.flow("idle worker", "worker", "--profile", case.profile, "--idle-exit",
                            "1", "--artifact-root", case.cas, "--reap-idle-ms", "1",
                            "--retention-interval-ms", "1", "--sweep-interval-ms", "1"))
    [registered] = [e for e in idle if e["event"] == "registered"]
    [exited] = [e for e in idle if e["event"] == "exited"]
    exits.append(exited)
    reasons = {kind["kind"]: kind["reason"] for kind in registered["maintenance_kinds"]}
    if postgres:
        require(any(deleting_steps(e) for e in exits),
                f"PostgreSQL took no deleting step on its own: {exits}")
        require(all(reasons[kind] is None for kind in DELETING), f"reasons: {reasons}")
        sweeps = [step for e in exits for step in e["maintenance"]
                  if step["kind"] == "artifacts.sweep"]
        require(sweeps and orphan.is_file(), f"the automatic sweep: {exits}")
        condemned.append(digest)
        # What the on-demand run below removes: two more runs whose workers
        # take no maintenance (and whatever the retention interval left),
        # and another orphan.
        for run_id in ("r4", "r5"):
            case.flow(f"rflow run {run_id}", "run", "--target", "local", "daily", "--run-id",
                      run_id, "--no-maintenance")
        digest, orphan = case.orphan("second")
        states = case.retained()
        due, kept = sorted(run for run, state in states.items() if state == "due"), "r5"
        require({"r3", "r4"} <= set(due) and states[kept] == "kept", f"before: {states}")
    else:
        due, kept = ["r1", "r2"], "r3"
        require(not any(deleting_steps(e) for e in exits), f"a deleting step ran: {exits}")
        require(all(reasons[kind] == {"code": "not_automatic"} for kind in DELETING),
                f"reasons: {reasons}")
        require(orphan.is_file() and case.retained() == {f"r{n}": state for n, state in
                                                         zip((1, 2, 3), ("due", "due", "kept"))},
                f"after the runs: {case.retained()}")
        require(len(case.workers()) == 4, f"registrations: {case.workers()}")
        require(len(case.generations()) >= 3, f"generations: {case.generations()}")
        status = case.status()
        for job in status["jobs"]:
            if job["deletes"]:
                require(job["last_success_at_ms"] is None and job["items_removed"] == 0,
                        f"{job['kind']} ran: {job}")
        # `rflow run tasks.py`: a store of its own, run three times.
        store = case.root / "plain.db"
        for n in (1, 2, 3):
            case.flow(f"rflow run {n}", "run", case.project / "flows" / "daily.py", "--db",
                      store, "--new-run", cwd=case.root)
        listed = case.json("runs list", "runs", "list", "--db", store, cwd=case.root)
        require(len(listed["runs"]) == 3, f"plain runs: {listed}")

    # 3. The dry run names what would go and writes nothing.
    time.sleep(1.5)  # the idle worker is past retention.workers.idle
    before = case.snapshot()
    workers = set(case.workers())
    planned = by_kind(case.maintenance("--dry-run"))
    require(sorted(planned) == RUN_KINDS, f"dry-run kinds: {sorted(planned)}")
    require(sorted(planned["retention.runs"]["removed"]) == due,
            f"dry-run runs: {planned['retention.runs']}")
    require(planned["artifacts.sweep"]["condemned"] == [digest]
            and planned["artifacts.sweep"]["removed"] == [],
            f"dry-run sweep: {planned['artifacts.sweep']}")
    reaped = set(planned["workers.reap"]["removed"])
    require(reaped <= workers and (postgres or reaped),
            f"dry-run reap: {planned['workers.reap']} of {workers}")
    pruned = planned["catalog.export"]["removed"]
    generations = case.generations()
    require(set(pruned) < {f"site/{g}" for g in generations}
            and len(pruned) == len(generations) - 1,
            f"dry-run catalog: {pruned} of {generations}")
    require(case.snapshot() == before, "the dry run wrote")

    # 4. The run removes what the rules allow and names it.
    report = case.maintenance()
    done = by_kind(report)
    require(report["dry_run"] is False and report["worker"] is not None, f"run: {report}")
    require(sorted(done["retention.runs"]["removed"]) == due, f"runs: {done['retention.runs']}")
    require(done["catalog.export"]["removed"] == pruned, f"catalog: {done['catalog.export']}")
    require(reaped <= set(done["workers.reap"]["removed"]), f"reap: {done['workers.reap']}")
    condemned = sorted([*condemned, digest])
    require(sorted(done["artifacts.sweep"]["condemned"]) == condemned and orphan.is_file(),
            f"sweep: {done['artifacts.sweep']}")
    require(len(case.generations()) == 1, f"generations: {case.generations()}")
    require(case.retained() == {kept: "kept"}, f"after the run: {case.retained()}")
    view = case.json(f"explain {due[0]}", "retention", "explain", due[0], "--profile",
                     case.profile, "--json")["runs"][0]
    require(view["tombstone"]["rule"] == "keep_last", f"{due[0]}: {view}")
    time.sleep(0.1)
    swept = case.maintenance("--job", "artifacts.sweep", "--sweep-interval-ms", "1")
    require([job["kind"] for job in swept["jobs"]] == ["artifacts.sweep"]
            and sorted(swept["jobs"][0]["removed"]) == condemned and not orphan.exists()
            and not first.exists(),
            f"second sweep: {swept}")
    case.maintenance("--job", "lineage.emit", code=2, error="MAINTENANCE_JOB")
    if postgres:
        return

    # 5. auto-maintenance: true restores automatic cleanup on SQLite.
    drained = report["worker"]
    require(case.workers()[drained]["draining"], f"the run's worker is drained: {drained}")
    case.write(automatic=True)
    case.apply()
    shown = case.show()["targets"]["local"]["auto-maintenance"]
    require(shown["value"] is True and shown["origin"] == "explicit", f"explicit: {shown}")
    require(case.status()["automatic"] == {"value": True, "origin": "explicit"},
            f"status: {case.status()['automatic']}")
    exited = case.scheduled("r4")
    reaped = [item for step in exited["maintenance"] if step["kind"] == "workers.reap"
              for item in step["items"]]
    require(drained in reaped and drained not in case.workers(),
            f"automatic reap: {exited['maintenance']}")
    require(len(case.generations()) == 1, f"automatic prune: {case.generations()}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-tidy-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                steps(Case(journey, args.postgres), args.postgres)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed local cleanup ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed local cleanup ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
