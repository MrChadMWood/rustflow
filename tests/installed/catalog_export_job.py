"""Catalog generations: content identity, window, pruning and crash order, from an exact installed wheel.

    python3 -B tests/installed/catalog_export_job.py WHEEL

A fresh venv installs only the wheel. On SQLite, a project with two Python
flows (``etl.orders`` and ``etl.refunds``) is planned and applied with
``flow project plan/apply`` to its SQLite target, runs are submitted by flow
name with ``flow deploy submit --flow`` and run by ``flow worker``, and the
deployment is published with ``flow catalog export-engine``. The journey
checks that:

1. exporting an unchanged store twice leaves one generation: the second
   export answers ``unchanged: true`` with the same generation, and the head
   is byte-identical. An idle ``flow worker`` registration (no attempt) does
   not change the cut either; ``export-workspace`` over the same file names
   the same generation (one identity for both commands);
2. with ``--keep-generations 2``, four exports of four different stores
   leave two generations, the served one and its predecessor, and after
   every export the head names a complete generation;
3. ``--runs-per-flow 1 --days 0`` exports the newest run of each flow; the
   root states the window (anchor, rules, runs and runs in the window) and
   ``runs`` coverage ``complete_within_window``, and a run outside the window
   is found through the index with coverage ``outside_window``, not missing;
4. an export stopped between staging and the head move (the ordering hook
   ``RUSTFLOW_CATALOG_CRASH=before-root-move``) leaves the previous head
   valid and readable; the next export restages the leftover generation
   under the same name. Stopped after the head move and before pruning
   (``before-prune``), the new head is valid, and the next export prunes.

5. (PC08-5) without a catalog destination the ``catalog.export`` job is
   listed, implemented, never due and never claimed: every worker of cases
   1-4 exits without a ``catalog.export`` step;
6. with the project's ``destinations`` naming two catalog directories
   (``site`` and ``mirror``) applied, the job is due. (PC08-6) A tasks-only
   worker runs its tasks and never claims it; a worker whose profile
   declares ``destinations: [site]`` does not hold ``mirror`` and never
   claims it either; a ``catalog``-role worker whose profile lists both
   claims it and publishes one generation to each destination, the same
   generation ``flow catalog export-engine`` names for the applied window
   and retention;
7. a default worker that runs a submitted run and exits after its tasks
   publishes the new evidence before it exits; a later idle worker finds the
   store unchanged and neither claims the job nor writes a destination;
8. a worker stopped inside the step between staging and the head move
   (``RUSTFLOW_CATALOG_CRASH=before-root-move``) leaves each previous head
   valid; once its lease ends, the next worker publishes the leftover
   generation under the same name, and ``maintenance status`` reports the
   job's last success and the generations published.

PostgreSQL shares the publication path (only the source reader differs; its
reader is exercised by ``backend_parity``), so this journey runs on SQLite;
the engine conformance case covers the job's due and claim rule on SQLite,
PostgreSQL and the memory store.
"""

import argparse
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from local_preview import ROOT, require
from postgres_preview import Journey

sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402

PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {{sqlite: {db}}}
"""
FLOW = """\
from flow_sdk.local import task


@task
def extract():
    return [1, 2, 3]


@task(inputs={{"rows": "extract"}})
def {name}(rows):
    return len(rows)
"""
DESTINATIONS = """\
destinations:
  site:
    kind: catalog
    location: ../site
  mirror:
    kind: catalog
    location: ../mirror
workers:
  profiles:
    site-only:
      destinations: [site]
    publisher:
      roles: [catalog]
      destinations: [site, mirror]
"""
CRASH = "RUSTFLOW_CATALOG_CRASH"
JOB = "catalog.export"


def generations(directory):
    root = directory / "generations"
    return sorted(p.name for p in root.iterdir()) if root.is_dir() else []


def served(directory):
    """The head, read and verified through the app's reading rules."""
    export = Export(directory)
    sealed = directory / "generations" / export.generation / "root.json"
    require(sealed.read_bytes() == export.raw, f"head and sealed root differ: {export.generation}")
    # Every exported run and its relations read back from the pinned packs.
    for run in export.collection("runs"):
        export.related(run, "invocations")
    return export


class Case:
    def __init__(self, journey):
        self.journey = journey
        self.root = journey.root / "catalog"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        (self.project / "flows" / "etl").mkdir(parents=True)
        self.empty.mkdir()
        self.profile = self.root / "profile.json"
        self.db = self.root / "deployment.db"
        self.env = dict(journey.env)
        self.runs = []
        self.exits = []
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales",
                                            "backend": "sqlite", "path": str(self.db)}))
        self.profile.chmod(0o600)
        (self.project / "rflow_project.yml").write_text(
            PROJECT.format(db=json.dumps(str(self.db))))
        for name in ("orders", "refunds"):
            (self.project / "flows" / "etl" / f"{name}.py").write_text(FLOW.format(name=name))

    def command(self, label, *args, cwd=None, env=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.empty,
                                    env=env or self.env, code=code, error=error, timeout=600)

    def setup(self):
        self.command("deploy init", "deploy", "init", "--profile", self.profile)
        plan = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", plan, "--json", cwd=self.project)
        applied = json.loads(self.command("project apply", "project", "apply", plan, "--json",
                                          cwd=self.project))
        require(applied["generation"] == 1, f"project apply: {applied}")

    def run(self, flow="etl.orders"):
        """One more finished run: new evidence."""
        run_id = f"{flow.rsplit('.', 1)[-1]}-{len(self.runs) + 1}"
        self.runs.append(run_id)
        self.command(f"submit {run_id}", "deploy", "submit", "--flow", flow, "--run-id", run_id,
                     "--profile", self.profile)
        exited = self.worker()
        require(exited["succeeded"] == 2, f"worker for {run_id}: {exited}")
        return run_id

    def worker(self, *options, env=None, code=0):
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1",
                              *options, env=env, code=code)
        if code:
            return None
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = next(e for e in events if e.get("event") == "exited")
        self.exits.append(exited)
        return exited

    def job(self):
        status = json.loads(self.command("maintenance status", "maintenance", "status",
                                         "--profile", self.profile, "--json"))
        return next(job for job in status["jobs"] if job["kind"] == JOB)

    def export(self, directory, *options, verb="export-engine", env=None, code=0):
        directory.mkdir(mode=0o700, exist_ok=True)
        if verb == "export-engine":
            args = ["catalog", "export-engine", directory, "--db", self.db, *options]
        else:
            args = ["catalog", verb, directory, self.db, *options]
        stdout = self.command(f"catalog {verb}", *args, env=env, code=code)
        return json.loads(stdout) if code == 0 else None


def unchanged(case):
    # 1. An unchanged store is one generation, whichever command exports it.
    case.run()
    case.run("etl.refunds")
    catalog = case.root / "unchanged"
    first = case.export(catalog)
    head = (catalog / "catalog-v1.json").read_bytes()
    require(first["unchanged"] is False and generations(catalog) == [first["generation"]],
            f"first export: {first} {generations(catalog)}")
    again = case.export(catalog)
    require(again["unchanged"] is True and again["generation"] == first["generation"]
            and again["cut"] == first["cut"] and again["pruned"] == [],
            f"second export of an unchanged store: {again}")
    require((catalog / "catalog-v1.json").read_bytes() == head, "the head changed")
    require(generations(catalog) == [first["generation"]], f"generations: {generations(catalog)}")
    # A worker that registers and finds nothing to do is not evidence.
    exited = case.worker()
    require(exited["claimed"] == 0, f"idle worker claimed work: {exited}")
    idle = case.export(catalog)
    require(idle["unchanged"] is True and idle["generation"] == first["generation"],
            f"export after an idle worker registration: {idle}")
    export = served(catalog)
    attempted = {a["worker"]["id"] for a in export.attempts()}
    workers = {w["id"] for w in export.collection("workers")}
    require(workers == attempted, f"exported workers {workers} != workers of attempts {attempted}")
    other = case.root / "workspace"
    same = case.export(other, verb="export-workspace")
    require(same["generation"] == first["generation"],
            f"export-workspace names another generation: {same} {first}")


def keep_two(case):
    # 2. Four exports of four stores; two generations remain, the head
    # always complete.
    catalog = case.root / "keep"
    published = []
    for n in range(4):
        if n:
            case.run()
        reply = case.export(catalog, "--keep-generations", "2")
        require(reply["unchanged"] is False, f"export {n + 1}: {reply}")
        published.append(reply["generation"])
        export = served(catalog)
        require(export.generation == reply["generation"], "the head is the new generation")
        require(len(generations(catalog)) <= 2, f"generations: {generations(catalog)}")
    require(generations(catalog) == sorted(published[2:]),
            f"kept {generations(catalog)}, expected the last two of {published}")
    require(served(catalog).data["previous_generation"] == published[2],
            "the served generation links the kept predecessor")


def window(case):
    # 3. A windowed export states its coverage.
    case.run()
    case.run("etl.refunds")
    catalog = case.root / "window"
    reply = case.export(catalog, "--runs-per-flow", "1", "--days", "0")
    export = served(catalog)
    stated = export.data["window"]
    require(stated["anchor"] == "newest_recorded" and stated["runs_per_flow"] == 1
            and stated["days"] == 0 and reply["window"] == {"runs_per_flow": 1, "days": 0},
            f"window: {stated} {reply}")
    require(export.data["coverage"]["runs"] == "complete_within_window",
            f"runs coverage: {export.data['coverage']['runs']}")
    exported = export.collection("runs")
    require(len(exported) == 2 and stated["runs_in_window"] == 2
            and stated["runs"] == len(case.runs), f"exported {len(exported)} runs: {stated}")
    [source] = export.data["cut"]["sources"]
    deployment = source["deployment"]["id"]
    runs = [export.get("runs", {"type": "run", "id": run_id, "deployment": deployment})
            for run_id in case.runs]
    outside = [run for run in runs if run["coverage"] == "outside_window"]
    require(len(outside) == len(case.runs) - 2
            and all("links" not in run and run["status"] == "succeeded" for run in outside),
            f"outside the window: {outside}")
    require({run["id"] for run in exported}
            == {run["id"] for run in runs if run["coverage"] == "complete"},
            "exported runs are the complete ones")
    # Each flow's exported run is its newest (creation, then run ID).
    for flow in ("orders", "refunds"):
        mine = sorted((r for r in runs if r["id"].startswith(f"{flow}-")),
                      key=lambda r: r["id"])
        newest = max(mine, key=lambda r: r["created_at"])
        newest = [r for r in mine if r["created_at"] == newest["created_at"]][0]
        require(newest["coverage"] == "complete", f"{flow}: {newest['id']} not exported")


def crash(case):
    # 4. The ordering hook: stopped before the head moves, then after.
    catalog = case.root / "crash"
    before = case.export(catalog, "--keep-generations", "1")
    head = (catalog / "catalog-v1.json").read_bytes()
    case.run()
    stopped = {**case.env, CRASH: "before-root-move"}
    case.export(catalog, "--keep-generations", "1", env=stopped, code=86)
    require((catalog / "catalog-v1.json").read_bytes() == head, "the head moved")
    require(served(catalog).generation == before["generation"], "the previous head is not valid")
    leftover = [g for g in generations(catalog) if g != before["generation"]]
    require(len(leftover) == 1, f"leftover stage: {generations(catalog)}")
    after = case.export(catalog, "--keep-generations", "1")
    require(after["generation"] == leftover[0] and after["pruned"] == [before["generation"]],
            f"restaged export: {after} (leftover {leftover})")
    require(served(catalog).generation == after["generation"]
            and generations(catalog) == [after["generation"]], f"after restage: {generations(catalog)}")
    case.run()
    stopped = {**case.env, CRASH: "before-prune"}
    case.export(catalog, "--keep-generations", "1", env=stopped, code=86)
    moved = served(catalog)
    require(moved.generation != after["generation"]
            and sorted([moved.generation, after["generation"]]) == generations(catalog),
            f"after a stop before pruning: {moved.generation} {generations(catalog)}")
    pruned = case.export(catalog, "--keep-generations", "1")
    require(pruned["unchanged"] is True and pruned["pruned"] == [after["generation"]]
            and generations(catalog) == [moved.generation], f"late prune: {pruned}")


def steps(exited):
    return [step for step in exited["maintenance"] if step["kind"] == JOB]


def no_destination(case):
    # 5. No catalog destination: no job, whatever the worker.
    job = case.job()
    require(job["implemented"] and not job["due"] and job["epoch"] == 0
            and job["last_success_at_ms"] is None, f"{JOB} without a destination: {job}")
    require(case.exits and not any(steps(exited) for exited in case.exits),
            f"a worker claimed {JOB} without a destination: {case.exits}")


def heads(case):
    return {name: (case.root / name / "catalog-v1.json").read_bytes()
            for name in ("site", "mirror") if (case.root / name / "catalog-v1.json").exists()}


def destination(case):
    # 6. Apply the destinations; only a worker holding the catalog role and
    # both destinations claims the job.
    project = case.project / "rflow_project.yml"
    project.write_text(project.read_text() + DESTINATIONS)
    plan = case.root / "plan-destinations.json"
    case.command("project plan", "project", "plan", "--out", plan, "--json", cwd=case.project)
    applied = json.loads(case.command("project apply", "project", "apply", plan, "--json",
                                      cwd=case.project))
    require(applied["generation"] == 2, f"project apply: {applied}")
    require(case.job()["due"], f"{JOB} is not due with a destination: {case.job()}")
    run_id = f"orders-{len(case.runs) + 1}"
    case.runs.append(run_id)
    case.command(f"submit {run_id}", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                 run_id, "--profile", case.profile)
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 2 and not steps(tasks), f"tasks-only worker: {tasks}")
    require(heads(case) == {}, "a tasks-only worker wrote a destination")
    partial = case.worker("--profile-name", "site-only")
    require(not steps(partial) and heads(case) == {},
            f"a worker without the mirror destination claimed {JOB}: {partial}")
    published = case.worker("--profile-name", "publisher")
    [step] = steps(published)
    require(published["claimed"] == 0 and not step["refused"] and len(step["items"]) == 1,
            f"catalog worker: {published}")
    [generation] = step["items"]
    for name in ("site", "mirror"):
        export = served(case.root / name)
        require(export.generation == generation and export.data["window"]["runs_per_flow"] == 200
                and export.data["window"]["days"] == 30, f"{name}: {export.generation} {generation}")
    same = case.export(case.root / "same", "--runs-per-flow", "200", "--days", "30",
                       "--keep-generations", "2")
    require(same["generation"] == generation,
            f"export-engine names another generation: {same} {generation}")
    require(((case.root / "site").stat().st_mode & 0o777) == 0o700,
            "the job created the destination non-private")
    return generation


def exits_after_tasks(case, previous):
    # 7. A worker that exits after its tasks publishes them; an unchanged
    # store is no work.
    case.run()
    exited = case.exits[-1]
    # An idle moment between the two tasks may publish once more; the last
    # step, taken after the tasks, holds the run.
    published = steps(exited)
    require(published and not any(step["refused"] for step in published)
            and published[-1]["items"], f"the worker did not publish its run: {exited}")
    generation = published[-1]["items"][-1]
    require(generation != previous, f"no new generation: {exited}")
    for name in ("site", "mirror"):
        export = served(case.root / name)
        require(export.generation == generation, f"{name} after the run: {export.generation}")
        require(len(generations(case.root / name)) == 2 and generation in generations(case.root / name),
                f"{name} keeps two generations: {generations(case.root / name)}")
        require(case.runs[-1] in {run["id"] for run in export.collection("runs")},
                f"{name} does not show {case.runs[-1]}")
    before = heads(case)
    idle = case.worker()
    require(idle["claimed"] == 0 and not steps(idle), f"idle worker over an unchanged store: {idle}")
    require(heads(case) == before, "an unchanged store changed a destination")
    return generation


def interrupted(case, previous):
    # 8. Stopped inside the step: the heads stay valid, the next claim
    # restages the same generation. Destinations publish in name order, so
    # the stop is in `mirror`, before `site` is touched.
    before = heads(case)
    kept = {name: generations(case.root / name) for name in ("site", "mirror")}
    run_id = f"orders-{len(case.runs) + 1}"
    case.runs.append(run_id)
    case.command(f"submit {run_id}", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                 run_id, "--profile", case.profile)
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 2 and not steps(tasks), f"tasks-only worker: {tasks}")
    case.worker("--role", "catalog", "--lease-ms", "2000",
                env={**case.env, CRASH: "before-root-move"}, code=86)
    require(heads(case) == before, "a head moved before the stop")
    for name in ("site", "mirror"):
        require(served(case.root / name).generation == previous, f"{name} head is not valid")
    require(generations(case.root / "site") == kept["site"], "site was written before mirror")
    leftover = [g for g in generations(case.root / "mirror") if g not in kept["mirror"]]
    require(len(leftover) == 1, f"mirror after the stop: {generations(case.root / 'mirror')}")
    deadline = time.monotonic() + 60
    while (lease := case.job()["lease"]) is not None and not lease["expired"]:
        require(time.monotonic() < deadline, f"the stopped step's lease did not end: {lease}")
        time.sleep(0.2)
    resumed = case.worker("--role", "catalog")
    [step] = steps(resumed)
    require(not step["refused"] and step["items"] == leftover, f"restaged: {resumed} {leftover}")
    for name in ("site", "mirror"):
        require(served(case.root / name).generation == leftover[0], f"{name} after the restage")
    job = case.job()
    require(job["state"] == "idle" and job["last_success_at_ms"] is not None
            and job["last_items_removed"] == 1 and job["last_error"] is None
            and job["cursor"] == leftover[0], f"status after the restage: {job}")


def run(journey):
    case = Case(journey)
    case.setup()
    unchanged(case)
    keep_two(case)
    window(case)
    crash(case)
    no_destination(case)
    generation = destination(case)
    generation = exits_after_tasks(case, generation)
    interrupted(case, generation)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-catalog-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, "docker")
            journey.install(wheel)
            run(journey)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed catalog export: {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed catalog export: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
