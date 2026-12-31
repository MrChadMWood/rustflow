"""Catalog generations: content identity, window, pruning and crash order, from an exact installed wheel.

    python3 -B tests/installed/catalog_export_job.py WHEEL

A fresh venv installs only the wheel. On SQLite, a project with two Python
flows (``etl.orders`` and ``etl.refunds``) is planned and applied with
``rflow project plan/apply`` to its SQLite target, runs are submitted by flow
name with ``rflow deploy submit --flow`` and run by ``rflow worker``, and the
deployment is published with ``rflow catalog export-engine``. The journey
checks that:

1. exporting an unchanged store twice leaves one generation: the second
   export answers ``unchanged: true`` with the same generation, and the head
   is byte-identical. An idle ``rflow worker`` registration (no attempt) does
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
   generation ``rflow catalog export-engine`` names for the applied window
   and retention;
7. a default worker that runs a submitted run and exits after its tasks
   publishes the new evidence before it exits; a later idle worker finds the
   store unchanged and neither claims the job nor writes a destination;
8. a worker stopped inside the step between staging and the head move
   (``RUSTFLOW_CATALOG_CRASH=before-root-move``) leaves each previous head
   valid; once its lease ends, the next worker publishes the leftover
   generation under the same name, and ``maintenance status`` reports the
   job's last success and the generations published.

9. (R32-G01) a three-task ``rflow run`` store exports, per task, the
   function's bundle-relative file and ``def`` line, its docstring, its
   retry policy and declared slots, and per accepted value the slot, size
   and digest the store holds; each run of a registered flow names it as
   its ``job``. Two exports of the store name one generation with the same
   packs, a re-export of the unchanged store is ``unchanged``, and no value,
   source text or local path appears in any exported body. Each value's
   ``version`` and each invocation's ``outcome_digest`` are the deployment's
   keyed IDs (HMAC-SHA256 of the stored ``version_key`` over
   ``rustflow/value-version/v1`` or ``rustflow/outcome-version/v1``, NUL and
   the stored digest), never the stored digest (R32-G06-5).
10. (R32-G07) an asset declared with ``description=``, ``owners=`` and
    ``tags=`` in Python, in a YAML manifest, and in an assets file
    (``--assets``) beside a manifest without them, plans the same assets;
    after ``rflow run`` the catalog shows its owners, tags and description
    as ``declared``, an asset declared without them has none of them, and a
    description, owner or tag that is empty or of the wrong shape is
    refused by ``rflow run`` before any store exists, with
    ``INVALID_ASSET_METADATA`` naming the asset and the key, at the
    declaring Python line (``line 3:``) or YAML asset location (``YAML line
    4, column 3:``).
11. (R32-G01-4) a run of the project deployment submitted with ``rflow
    deploy submit --param``: the parameter is stored as the run's context,
    and its value appears in no body of the deployment's export.

PostgreSQL shares the publication path (only the source reader differs; its
reader is exercised by ``backend_parity``), so this journey runs on SQLite;
the engine conformance case covers the job's due and claim rule on SQLite,
PostgreSQL and the memory store.
"""

import argparse
import gzip
import hashlib
import hmac
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, require, wait_past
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
    # The workers' catalog.export keeps two generations (case 7): a SQLite
    # target prunes on its own only when it says so.
    auto-maintenance: true
"""
FLOW = """\
from rflow.local import task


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
# R32-G01: three tasks; the returned value is computed at run time, so it is
# in no source line or docstring.
FACTS = """\
from rflow.local import task


@task
def extract():
    \"\"\"Read the order rows.

    One row per order.
    \"\"\"
    return "-".join(["g01", "private", "value"])


@task(inputs={"rows": "extract"}, retry={"delay_ms": 1000})
def clean(rows):
    'Drop cancelled orders.'
    return rows.upper()


@task(inputs={"rows": "clean"})
def report(rows):
    return len(rows) + len("never-exported-source-text")
"""
# R32-G07: one described and one undescribed asset, in Python and in YAML.
DESCRIBED = """\
from rflow.local import AssetView, asset, task

orders = asset("dw:orders", roles={"key": "order_id"}, description="One row per order.",
               owners=["team:sales", {"name": "user:jdoe", "type": "MAINTAINER"}],
               tags=["pii", {"tier": "gold"}])
plain = asset("dw:plain", roles={"key": "id"})


@task(bind={"orders": "dw:orders", "plain": "dw:plain"})
def load(orders: AssetView, plain: AssetView):
    return len(orders.roles) + len(plain.roles)
"""
DESCRIBED_TASKS = """\
def load(orders, plain):
    return len(orders.roles) + len(plain.roles)
"""
DESCRIBED_YAML = """\
schema_version: 1
dag_id: described
assets:
  "dw:orders":
    roles: {key: order_id}
    description: One row per order.
    owners: [team:sales, {name: user:jdoe, type: MAINTAINER}]
    tags: [pii, {tier: gold}]
  "dw:plain":
    roles: {key: id}
producers:
  load:
    callable: tasks.load
    bind: {orders: "dw:orders", plain: "dw:plain"}
"""
DESCRIBED_ASSETS = """\
assets:
  "dw:orders":
    roles: {key: order_id}
    description: One row per order.
    owners: [team:sales, {name: user:jdoe, type: MAINTAINER}]
    tags: [pii, {tier: gold}]
  "dw:plain":
    roles: {key: id}
"""
# R32-G07-2 and 3: (replaced, replacement, the key the refusal names), in
# the Python module and in the YAML manifest.
REFUSED_PYTHON = (
    ('"team:sales", ', "42, ", "owners entry 1"),
    ('description="One row per order."', 'description=""', "description"),
    ('description="One row per order."', "description=3", "description"),
    ('owners=["team:sales", {"name": "user:jdoe", "type": "MAINTAINER"}]', "owners=[]", "owners"),
    ('tags=["pii", {"tier": "gold"}]', "tags=[]", "tags"),
    ('{"tier": "gold"}', '{"tier": 1}', "tags entry 2"),
    ('tags=["pii", {"tier": "gold"}]', 'tags={"pii": "yes"}', "tags"),
)
REFUSED_YAML = (
    ("[team:sales, ", "[42, ", "owners entry 1"),
    ("description: One row per order.", 'description: ""', "description"),
    ("owners: [team:sales, {name: user:jdoe, type: MAINTAINER}]", "owners: []", "owners"),
    ("tags: [pii, {tier: gold}]", "tags: []", "tags"),
    ("[pii, {tier: gold}]", "[{a: b, c: d}]", "tags entry 1"),
)
PARAMETER = "g01-parameter-marker-7Qx"
DECLARED = {
    "description": "One row per order.",
    "owners": [{"name": "team:sales"}, {"name": "user:jdoe", "type": "MAINTAINER"}],
    "tags": [{"key": "pii"}, {"key": "tier", "value": "gold"}],
}
SECRET = b"g01-private-value"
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
                                    env=env or self.env, code=code, error=error)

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
    # The job of a run submitted by flow name is that flow (R32-G01).
    jobs = {r["id"]: r["job"] for r in export.collection("runs")}
    require(jobs == {case.runs[0]: "etl.orders", case.runs[1]: "etl.refunds"}, f"jobs: {jobs}")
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
    # The stopped step's 2 s lease ends at a fixed instant.
    wait_past(lambda: (lease := case.job()["lease"]) is None or lease["expired"],
              "the stopped step's lease to end", 60)
    resumed = case.worker("--role", "catalog")
    [step] = steps(resumed)
    require(not step["refused"] and step["items"] == leftover, f"restaged: {resumed} {leftover}")
    for name in ("site", "mirror"):
        require(served(case.root / name).generation == leftover[0], f"{name} after the restage")
    job = case.job()
    require(job["state"] == "idle" and job["last_success_at_ms"] is not None
            and job["last_items_removed"] == 1 and job["last_error"] is None
            and job["cursor"] == leftover[0], f"status after the restage: {job}")


def bodies(directory, generation):
    """Every exported byte of one generation, decompressed."""
    out = [(directory / "catalog-v1.json").read_bytes()]
    root = directory / "generations" / generation
    for path in sorted(root.rglob("*")):
        if path.is_file():
            data = path.read_bytes()
            out.append(gzip.decompress(data) if path.name.endswith(".gz") else data)
    return b"\n".join(out)


# The documented keyed version ID of a value with content `digest`, and of an
# acceptance with outcome digest `digest`.
def version_id(key, digest, tag=b"rustflow/value-version/v1"):
    message = tag + b"\0" + bytes.fromhex(digest.removeprefix("sha256:"))
    return hmac.new(bytes.fromhex(key), message, hashlib.sha256).hexdigest()[:32]


def outcome_id(key, digest):
    return version_id(key, digest, b"rustflow/outcome-version/v1")


def facts(case):
    # 9. R32-G01: the facts the store already holds, and nothing else.
    work = case.root / "facts"
    work.mkdir()
    source = work / "tasks.py"
    source.write_text(FACTS, encoding="utf-8")
    db = work / "facts.sqlite"
    report = json.loads(case.command("rflow run facts", "run", source, "--db", db, cwd=work))
    require(report["route"] == "engine" and report["state"] == "succeeded", f"rflow run: {report}")
    # The export reads the plan's stored bundle, not the checkout.
    source.rename(work / "moved.py")
    stored = {}
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        for commit, slot, size, digest in conn.execute(
                "SELECT commit_id, slot, size, digest FROM output ORDER BY commit_id, slot"):
            stored[commit] = (slot, size, digest)
        [(key,)] = conn.execute("SELECT key FROM version_key")
        accepted = dict(conn.execute("SELECT commit_id, outcome FROM acceptance"))
    outcomes = list(accepted.values())
    catalog, twin = case.root / "facts-site", case.root / "facts-twin"
    catalog.mkdir(mode=0o700)
    twin.mkdir(mode=0o700)
    args = ["catalog", "export-engine"]
    first = json.loads(case.command("export facts", *args, catalog, "--db", db))
    second = json.loads(case.command("export facts again", *args, twin, "--db", db))
    require(first["generation"] == second["generation"] and first["cut"] == second["cut"],
            f"two exports of one store: {first} {second}")
    packs = lambda d: sorted(p.name for p in (d / "generations" / first["generation"] / "packs").iterdir())
    require(packs(catalog) == packs(twin), "two exports of one store differ in their packs")
    again = json.loads(case.command("export facts unchanged", *args, catalog, "--db", db))
    require(again["unchanged"] is True and again["generation"] == first["generation"],
            f"unchanged evidence, another generation: {again}")
    export = served(catalog)
    require(export.data["format"]["version"] == "2.3", f"format: {export.data['format']}")
    lines = FACTS.splitlines()
    tasks = {t["id"]: t for t in export.collection("tasks")}
    require(sorted(tasks) == ["clean", "extract", "report"], f"tasks: {sorted(tasks)}")
    for name, task in tasks.items():
        code = task["code"]
        require(code["kind"] == "python-bundle/1" and code["function"] == name
                and code["file"] == "tasks.py" and code["bundle"].startswith("sha256:"),
                f"{name} code: {code}")
        require(lines[code["line"] - 1].startswith(f"def {name}("), f"{name} line: {code}")
        require(task["outputs"] == [{"slot": "return", "required": True, "codec": "default/1"}],
                f"{name} outputs: {task['outputs']}")
    require(tasks["extract"]["description"] == "Read the order rows.\n\nOne row per order."
            and tasks["clean"]["description"] == "Drop cancelled orders."
            and tasks["report"]["description"] is None,
            f"descriptions: {[t['description'] for t in tasks.values()]}")
    require(tasks["extract"]["retry_policy"] == {"max_retries": 0}
            and tasks["clean"]["retry_policy"]["max_retries"] == 1
            and tasks["clean"]["retry_policy"]["delay_ms"] == 1000,
            f"retry: {tasks['clean']['retry_policy']}")
    require([(i["parameter"], i["task"]["id"]) for i in tasks["report"]["inputs"]] == [("rows", "clean")],
            f"inputs: {tasks['report']['inputs']}")
    invocations = export.invocations()
    require(len(invocations) == 3, f"invocations: {invocations}")
    for invocation in invocations:
        slot, size, digest = stored[invocation["commit"]]
        require(invocation["outputs"] == [{"slot": slot, "bytes": size,
                                           "version": version_id(key, digest),
                                           "codec": "default/1", "representation": "inline",
                                           "format": "value/1", "schema": None}],
                f"{invocation['task']} values: {invocation['outputs']}")
        # R32-G06-5: the outcome is published as its keyed ID.
        require(invocation["outcome_digest"] == outcome_id(key, accepted[invocation["commit"]]),
                f"{invocation['task']} outcome: {invocation['outcome_digest']}")
    [run] = export.collection("runs")
    require(run["job"] == "tasks", f"job of a plain run: {run['job']}")
    exported = bodies(catalog, first["generation"])
    digests = [digest.removeprefix("sha256:").encode()
               for digest in [d for _, _, d in stored.values()] + outcomes]
    for needle in (SECRET, SECRET.upper(), b"never-exported-source-text",
                   str(case.root).encode(), str(work).encode(), key.encode(), *digests):
        require(needle not in exported, f"exported {needle!r}")


def described(case):
    # 10. R32-G07: declared description, owners and tags; absent when omitted.
    work = case.root / "described"
    work.mkdir()
    (work / "dag.py").write_text(DESCRIBED, encoding="utf-8")
    (work / "tasks.py").write_text(DESCRIBED_TASKS, encoding="utf-8")
    (work / "dag.yaml").write_text(DESCRIBED_YAML, encoding="utf-8")
    python = json.loads(case.command("plan described", "plan", "dag.py", cwd=work))
    yaml = json.loads(case.command("plan described yaml", "plan", "tasks.py", "--yaml", "dag.yaml",
                                   "--json", cwd=work))
    # R32-G07-4: the assets file form, beside a manifest without them.
    require(DESCRIBED_ASSETS in DESCRIBED_YAML, "the manifest's assets section")
    (work / "assets.yaml").write_text("schema_version: 1\n" + DESCRIBED_ASSETS, encoding="utf-8")
    (work / "producers.yaml").write_text(DESCRIBED_YAML.replace(DESCRIBED_ASSETS, ""),
                                         encoding="utf-8")
    assets_file = json.loads(case.command(
        "plan described assets file", "plan", "tasks.py", "--yaml", "producers.yaml",
        "--assets", "assets.yaml", "--json", cwd=work))
    require(python["assets"] == yaml["assets"] == assets_file["assets"]
            and python["assets"]["dw:orders"] == {"roles": {"key": ["order_id"]}, **DECLARED}
            and python["assets"]["dw:plain"] == {"roles": {"key": ["id"]}},
            f"plans: {python['assets']} {yaml['assets']} {assets_file['assets']}")
    # R32-G07-2 and 3: an empty or wrong-shaped field is refused before any
    # store exists, at the declaring Python line or YAML asset location.
    for n, (old, new, words) in enumerate(REFUSED_PYTHON):
        require(old in DESCRIBED, f"refusal case {n}: {old}")
        (work / "bad.py").write_text(DESCRIBED.replace(old, new), encoding="utf-8")
        case.command(f"run refused {words}", "run", "bad.py", "--db", "bad.sqlite", cwd=work,
                     code=2, error=f"line 3: INVALID_ASSET_METADATA: asset dw:orders: {words}")
        require(not (work / "bad.sqlite").exists(), f"a refused plan opened a store: {new}")
    for n, (old, new, words) in enumerate(REFUSED_YAML):
        require(old in DESCRIBED_YAML, f"YAML refusal case {n}: {old}")
        (work / "bad.yaml").write_text(DESCRIBED_YAML.replace(old, new), encoding="utf-8")
        case.command(f"run refused YAML {words}", "run", "tasks.py", "--yaml", "bad.yaml",
                     "--db", "bad.sqlite", cwd=work, code=2,
                     error=f"YAML line 4, column 3: INVALID_ASSET_METADATA: asset dw:orders: {words}")
        require(not (work / "bad.sqlite").exists(), f"a refused manifest opened a store: {new}")
    db = work / "described.sqlite"
    report = json.loads(case.command("rflow run described", "run", "dag.py", "--db", db, cwd=work))
    require(report["route"] == "engine" and report["state"] == "succeeded", f"rflow run: {report}")
    catalog = case.root / "described-site"
    catalog.mkdir(mode=0o700)
    case.command("export described", "catalog", "export-engine", catalog, "--db", db)
    export = served(catalog)
    orders = export.get("assets", {"type": "asset", "id": "dw:orders"})
    declared = orders["declared"]
    require(declared["origin"] == "declared"
            and {k: declared[k] for k in DECLARED} == DECLARED
            and orders["owners"] == ["team:sales", "user:jdoe"]
            and orders["tags"] == ["pii", "tier:gold"]
            and orders["description"] == DECLARED["description"], f"described asset: {orders}")
    plain = export.get("assets", {"type": "asset", "id": "dw:plain"})
    require("declared" not in plain and plain["owners"] is None and plain["tags"] is None
            and plain["description"] is None, f"undescribed asset: {plain}")


def parameters(case):
    # 11. R32-G01-4: a run parameter is stored with the run, never exported.
    run_id = f"orders-{len(case.runs) + 1}"
    case.runs.append(run_id)
    case.command(f"submit {run_id}", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                 run_id, "--param", f"secret={PARAMETER}", "--profile", case.profile)
    exited = case.worker()
    require(exited["succeeded"] == 2, f"worker for {run_id}: {exited}")
    inspected = json.loads(case.command("deploy inspect", "deploy", "inspect", "--run-id", run_id,
                                        "--profile", case.profile))
    require(inspected["context"] == {"params": {"secret": PARAMETER}},
            f"the stored context: {inspected.get('context')}")
    catalog = case.root / "parameters"
    reply = case.export(catalog)
    export = served(catalog)
    require(run_id in {run["id"] for run in export.collection("runs")}, f"{run_id} is not exported")
    exported = bodies(catalog, reply["generation"])
    for needle in (PARAMETER.encode(), json.dumps(PARAMETER).encode()):
        require(needle not in exported, f"exported the parameter value {needle!r}")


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
    facts(case)
    described(case)
    parameters(case)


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
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed catalog export: {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed catalog export: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
