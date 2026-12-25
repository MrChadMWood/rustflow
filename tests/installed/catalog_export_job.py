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

PostgreSQL shares the publication path (only the source reader differs; its
reader is exercised by ``backend_parity``), so this journey runs on SQLite.

The ``catalog.export`` maintenance job, its destination wiring and its role
cases wait for the maintenance kind (store format 209).
"""

import argparse
import json
import subprocess
import sys
import tempfile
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
CRASH = "RUSTFLOW_CATALOG_CRASH"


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

    def worker(self):
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1")
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        return next(e for e in events if e.get("event") == "exited")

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


def run(journey):
    case = Case(journey)
    case.setup()
    unchanged(case)
    keep_two(case)
    window(case)
    crash(case)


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
