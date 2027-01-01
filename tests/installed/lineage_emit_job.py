"""Durable OpenLineage emission: ``rflow lineage emit`` and the ``lineage.emit`` job, from an exact installed wheel.

    python3 -B tests/installed/lineage_emit_job.py WHEEL [--postgres] [--s3]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, and
with the lineage destination a local directory or (``--s3``) a prefix of a
bucket on a disposable MinIO (``s3://``, the access key pair from two named
environment variables), a
project with one two-task flow (``etl.orders``) is planned and applied with
``rflow project plan/apply``, runs are submitted by flow name and run by
``rflow worker``. The journey checks that:

1. (R32-G06-2) without a lineage destination ``rflow project show`` resolves
   ``generate.lineage.emit`` to false with the default event families, and
   the ``lineage.emit`` job is listed, implemented, never due and never
   claimed: a default worker runs its tasks and takes no lineage step, and
   nothing is written;
2. (R32-G06-3) with a lineage destination applied the job is due. A
   tasks-only worker runs its tasks and never claims it; a worker whose
   profile's destinations omit it never claims it; a ``lineage``-role worker
   whose profile lists it acknowledges batches into an owner-private
   directory it creates: each a segment of one event per line and a manifest
   naming the segment's digest, size and event count, and together exactly
   the declared and run events ``rflow catalog openlineage-engine`` exports,
   each once (a declared event once per plan revision, never again for a
   later run of it);
3. a default worker that exits after its tasks emits their events first;
   a later idle worker finds nothing to emit and writes nothing;
4. (R32-G06-1) ``rflow lineage emit`` stopped between writing a batch and
   acknowledging it (``RUSTFLOW_LINEAGE_CRASH=after-write``) leaves the
   batch open; a second stopped emission finds the same files in place; the
   next unstopped emission finds the identical files or objects in place
   and acknowledges the batch, writing none of them again (same inode and
   modification time, or ETag and LastModified). For the next run's batch,
   stopped the same way, other bytes under the segment's name are never
   replaced, and the emission fails with ``LINEAGE_SEGMENT_DIVERGED``,
   acknowledging nothing; with the files removed the next emission writes
   byte-identical files and acknowledges the batch; nothing more is
   emitted after that (R32-G06-6 with ``--s3``, with the write scope of 2);
5. (R32-G06-4) with ``retention.runs: {keep-last: 1}`` applied and
   ``auto-maintenance: false``, two runs finished by a tasks-only worker
   and not yet emitted: ``rflow retention explain`` keeps the older one
   with ``unemitted_lineage`` alone and ``rflow maintenance run --job
   retention.runs`` removes every emitted older run but not it; once
   ``rflow lineage emit`` has acknowledged its terminal event the next
   ``maintenance run`` removes it, and no ``lineage_event`` row of a removed
   run remains (read-only SQL), while every lineage batch does;
6. deferred checkpoint attempts in lineage export: a flow whose root
   defers once and then returns (two attempts, the first ending as a
   checkpoint) and a later ordinary run: the emission, stopped after
   writing its batch and then resumed, writes exactly the exported events,
   each once; the root is one OpenLineage run (one ``START``, one
   ``COMPLETE`` with its accepted output, which its dependant reads) and
   the ordinary run keeps every event; once emitted, run retention removes
   the deferring run by ``keep_last`` alone;
7. (R32-G06-2) with ``generate.lineage.emit: false`` and the destination
   still declared, the job is not due and a worker emits nothing.
"""

import argparse
import contextlib
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path
from urllib.parse import quote

from destination_fixture import Directory, Prefix
from local_preview import ROOT, require
from minio_fixture import Minio, store_config
from postgres_preview import Journey

# `rflow lineage emit --postgres` reads the engine's own schema.
SCHEMA = "flow_native_v2"
DATABASE = "lineage"
PASSWORD = "rflow-lineage-password-never-in-a-plan"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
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
# A root that ends its first attempt as a checkpoint, then returns.
POLL = """\
from rflow.local import defer, task


@task(deferral="checkpoint_v1")
def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=200, checkpoint=b"cursor")
    return 7


@task(inputs={"value": "poll"})
def report(value):
    return value + 1
"""
DESTINATIONS = """\
destinations:
  ol:
    kind: lineage
{location}
  docs:
    kind: contracts
    location: ../contracts
workers:
  profiles:
    elsewhere:
      destinations: [docs]
    emitter:
      roles: [lineage]
      destinations: [ol]
"""
# R32-G06-4: run retention on demand only; the deployment otherwise as before.
RETAIN = """\
    auto-maintenance: false
retention:
  runs: {keep-last: 1}
"""
OFF = """\
generate:
  lineage:
    emit: false
"""
BUCKET = "rf-lineage"
CRASH = "RUSTFLOW_LINEAGE_CRASH"
JOB = "lineage.emit"


class Case:
    def __init__(self, journey, postgres, minio=None):
        self.journey, self.postgres, self.minio = journey, postgres, minio
        self.root = journey.root / "lineage-job"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        (self.project / "flows" / "etl").mkdir(parents=True)
        self.empty.mkdir()
        keys = {}
        if minio is None:
            self.destination = Directory(self.root / "lineage")
            self.object_store = []
            location = "    location: ../lineage"
        else:
            self.destination = Prefix(minio, BUCKET, "sales/lineage")
            config = store_config(self.root / "s3.json", minio.endpoint, BUCKET, minio.user,
                                  minio.password)
            self.object_store = ["--object-store", config]
            location = (f"    location: {self.destination.location}\n"
                        f"    endpoint: {json.dumps(minio.endpoint)}\n"
                        "    credentials: {env: [RF_S3_KEY_ID, RF_S3_SECRET_KEY]}")
            keys = {"RF_S3_KEY_ID": minio.user, "RF_S3_SECRET_KEY": minio.password}
        self.destinations = DESTINATIONS.format(location=location)
        self.profile = self.root / "profile.json"
        self.runs, self.exits, self.plans = [], [], 0
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                       "password: {env: RFLOW_PASSWORD}}}")
            self.env = {**journey.flow_env(DATABASE), "RFLOW_PASSWORD": PASSWORD, **keys}
            self.store = ["--postgres"]
        else:
            db = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(db)}
            backend = f"{{sqlite: {json.dumps(str(db))}}}"
            self.env = {**journey.env, **keys}
            self.store = ["--db", str(db)]
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        self.base = PROJECT.format(backend=backend)
        (self.project / "flows" / "etl" / "orders.py").write_text(FLOW)

    def command(self, label, *args, cwd=None, env=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.empty,
                                    env=env or self.env, code=code, error=error)

    def apply(self, extra=""):
        (self.project / "rflow_project.yml").write_text(self.base + extra)
        self.plans += 1
        plan = self.root / f"plan-{self.plans}.json"
        self.command("project plan", "project", "plan", "--out", plan, "--json", cwd=self.project)
        if self.minio is not None:
            require(self.minio.password.encode() not in plan.read_bytes(),
                    "the plan holds the S3 secret key")
        applied = json.loads(self.command("project apply", "project", "apply", plan, "--json",
                                          cwd=self.project))
        require(applied["generation"] == self.plans, f"project apply: {applied}")

    def show(self):
        settings = json.loads(self.command("project show", "project", "show", "--json",
                                           cwd=self.project))["settings"]
        lineage = settings["generate"]["lineage"]
        return lineage["emit"], lineage["events"]

    def submit(self, flow="etl.orders"):
        run_id = f"{flow.rpartition('.')[2]}-{len(self.runs) + 1}"
        self.runs.append(run_id)
        self.command(f"submit {run_id}", "deploy", "submit", "--flow", flow, "--run-id",
                     run_id, "--profile", self.profile)
        return run_id

    def worker(self, *options, env=None):
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1",
                              *options, env=env)
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = next(e for e in events if e.get("event") == "exited")
        self.exits.append(exited)
        return exited

    def job(self):
        status = json.loads(self.command("maintenance status", "maintenance", "status",
                                         "--profile", self.profile, "--json"))
        return next(job for job in status["jobs"] if job["kind"] == JOB)

    def emit(self, env=None, code=0, error=None):
        stdout = self.command("lineage emit", "lineage", "emit", "--to",
                              self.destination.location, *self.object_store, *self.store,
                              env=env, code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def secrets(self):
        """Every content and outcome digest and the version key: never emitted."""
        query = ("SELECT digest FROM {0}output UNION ALL SELECT outcome FROM {0}acceptance"
                 " UNION ALL SELECT key FROM {0}version_key")
        if self.postgres:
            rows = self.journey.sql(DATABASE, query.format(f"{SCHEMA}.")).split()
        else:
            db = self.store[1]
            with sqlite3.connect(Path(db).as_uri() + "?mode=ro", uri=True) as conn:
                rows = [row for (row,) in conn.execute(query.format(""))]
        require(len(rows) > 1, f"no values to check: {rows}")
        return [row.removeprefix("sha256:") for row in rows]

    def query(self, statement):
        """Every row of one read-only query; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(Path(self.store[1]).as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def explain(self):
        report = json.loads(self.command("retention explain", "retention", "explain",
                                         "--profile", self.profile, "--json"))
        return {row["run"]: (row["state"], row["reasons"]) for row in report["runs"]}

    def maintain(self):
        """`rflow maintenance run --job retention.runs`: the runs it removed."""
        reply = json.loads(self.command("maintenance run", "maintenance", "run", "--profile",
                                        self.profile, "--job", "retention.runs", "--json"))
        return reply

    def exported(self):
        stdout = self.command("openlineage export", "catalog", "openlineage-engine", *self.store)
        reply = json.loads(stdout)
        require(reply["skipped"] == [], f"skipped events: {reply['skipped']}")
        return reply


def steps(exited):
    return [step for step in exited["maintenance"] if step["kind"] == JOB]


def files(destination):
    """Every file or object of `destination`, by relative name, with its bytes."""
    return destination.files()


def segments(destination):
    """Each manifest, checked against its segment: (name, manifest, events)."""
    out = []
    every = files(destination)
    for path in sorted(p for p in every if p.startswith("manifests/") and p.endswith(".json")):
        document = json.loads(every[path])
        name = path.removeprefix("manifests/").removesuffix(".json")
        data = every[f"segments/{name}.ndjson"]
        require(document["schema"] == "rustflow.lineage-segment/1"
                and document["segment"]["path"] == f"segments/{name}.ndjson"
                and document["segment"]["sha256"] == "sha256:" + hashlib.sha256(data).hexdigest()
                and document["segment"]["size"] == len(data)
                and document["dedupe"] == {"run": ["runId", "eventType", "eventTime"],
                                           "declared": ["namespace", "name", "planRevision"]}
                and "deployment" not in document
                and name.endswith(document["batch"].removeprefix("sha256:")),
                f"manifest {name}: {document}")
        lines = data.decode().splitlines()
        require(data.endswith(b"\n") and len(lines) == document["segment"]["events"],
                f"segment {name}: {len(lines)} lines")
        out.append((name, document, [json.loads(line) for line in lines]))
    return out


def emitted(destination):
    """Every emitted event, checked to occur once by its dedupe key: a run
    event by (runId, eventType, eventTime), a declared one by its namespace,
    name and plan revision."""
    events = [event for _, _, batch in segments(destination) for event in batch]
    keys = [(e["run"]["runId"], e["eventType"], e["eventTime"]) if "run" in e
            else declared_key(e) for e in events]
    require(len(keys) == len(set(keys)), "an event was emitted twice")
    return events


def declared_key(event):
    family = "job" if "job" in event else "dataset"
    facets = event[family].get("facets", {})
    revision = next(facets[f]["planRevision"] for f in ("rflow_task", "rflow_structure", "rflow_asset")
                    if f in facets)
    return family, event[family]["namespace"], event[family]["name"], revision


def everything(export):
    """The declared and run events of an OpenLineage export."""
    require(export["declared"] and export["events"], f"declared and run events: {export}")
    return export["declared"] + export["events"]


def canonical(events):
    return sorted(json.dumps(e, sort_keys=True) for e in events)


def no_destination(case):
    # 1. No lineage destination: off, no job, nothing written.
    emit, events = case.show()
    require(emit["value"] is False and emit["origin"] == "derived"
            and events["value"] == ["run", "job", "dataset"] and events["origin"] == "default",
            f"lineage settings without a destination: {emit} {events}")
    case.submit()
    exited = case.worker()
    require(exited["succeeded"] == 2 and not steps(exited), f"default worker: {exited}")
    job = case.job()
    require(job["implemented"] and not job["due"] and job["epoch"] == 0
            and job["last_success_at_ms"] is None, f"{JOB} without a destination: {job}")
    require(not case.destination.exists(), "a worker wrote lineage without a destination")


def destination(case):
    # 2. A lineage destination: only a lineage worker that may write it emits.
    case.apply(case.destinations)
    emit, _ = case.show()
    require(emit["value"] is True and emit["origin"] == "derived", f"emit: {emit}")
    require(case.job()["due"], f"{JOB} is not due with a destination: {case.job()}")
    case.submit()
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 2 and not steps(tasks), f"tasks-only worker: {tasks}")
    elsewhere = case.worker("--profile-name", "elsewhere")
    require(not steps(elsewhere), f"a worker without the destination claimed {JOB}: {elsewhere}")
    require(not case.destination.exists(), "a worker that may not write it wrote the destination")
    emitter = case.worker("--profile-name", "emitter")
    [step] = steps(emitter)
    require(emitter["claimed"] == 0 and not step["refused"] and step["items"],
            f"lineage worker: {emitter}")
    require(case.destination.private(), "the job created the destination non-private")
    written = segments(case.destination)
    require([d["batch"] for _, d, _ in written] == step["items"],
            f"batches: {step['items']} {[d['batch'] for _, d, _ in written]}")
    export = case.exported()
    events = emitted(case.destination)
    require(canonical(events) == canonical(everything(export)),
            "the segments differ from the deployment's OpenLineage export")
    require(all(d["namespace"] == export["namespace"] for _, d, _ in written), "namespace")
    job = case.job()
    require(job["cursor"] == step["items"][-1] and job["last_error"] is None, f"status: {job}")


def exits_after_tasks(case):
    # 3. A worker that exits after its tasks emits them first.
    run_id = case.submit()
    exited = case.worker()
    published = steps(exited)
    require(exited["succeeded"] == 2 and published
            and not any(step["refused"] for step in published) and published[-1]["items"],
            f"the worker did not emit its run: {exited}")
    events = emitted(case.destination)
    require(canonical(events) == canonical(everything(case.exported())),
            f"{run_id} is not fully emitted")
    before = files(case.destination)
    idle = case.worker()
    require(idle["claimed"] == 0 and not steps(idle), f"idle worker with nothing to emit: {idle}")
    require(files(case.destination) == before, "an idle worker changed the destination")


def crash(case):
    # 4. Stopped between write and acknowledgement: the same bytes again.
    case.submit()
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 2, f"tasks-only worker: {tasks}")
    before = files(case.destination)
    stopped = {**case.env, CRASH: "after-write"}
    case.emit(env=stopped, code=86)
    new = {path: data for path, data in files(case.destination).items() if path not in before}
    require(len(new) == 2 and all(path.startswith(("segments/", "manifests/")) for path in new),
            f"files of the stopped batch: {sorted(new)}")
    stamps = case.destination.stamps()
    case.emit(env=stopped, code=86)
    require(files(case.destination) == {**before, **new}, "a second stopped emission differs")
    # The next emission finds the identical objects in place and
    # acknowledges the batch, writing none of them again.
    resumed = case.emit()
    [batch] = resumed["batches"]
    require(resumed["open_batch"] is None and batch["manifest"] in new and batch["segment"] in new,
            f"resumed: {resumed}")
    require(files(case.destination) == {**before, **new}
            and case.destination.stamps() == stamps, "an object in place was written again")
    require(case.emit()["batches"] == [], "the resumed batch was emitted again")
    # The next run's batch, stopped the same way: other bytes under the
    # segment's name are never replaced.
    case.submit()
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 2, f"tasks-only worker: {tasks}")
    before = files(case.destination)
    case.emit(env=stopped, code=86)
    new = {path: data for path, data in files(case.destination).items() if path not in before}
    require(len(new) == 2, f"files of the second stopped batch: {sorted(new)}")
    [segment] = [path for path in new if path.startswith("segments/")]
    other = b'{"eventType":"OTHER"}\n'
    for path in new:
        case.destination.remove(path)
    case.destination.write(segment, other)
    case.emit(code=2, error="LINEAGE_SEGMENT_DIVERGED")
    require(files(case.destination) == {**before, segment: other},
            "a diverged segment was replaced or its manifest written")
    case.destination.remove(segment)
    replay = case.emit()
    [batch] = replay["batches"]
    require(replay["open_batch"] is None and replay["backend"]
            == ("postgres" if case.postgres else "sqlite"), f"replay: {replay}")
    after = files(case.destination)
    require({path: after[path] for path in new} == new, "the replayed batch differs")
    require(batch["manifest"] in new and batch["segment"] in new, f"replayed batch: {batch}")
    again = case.emit()
    require(again["batches"] == [] and again["open_batch"] is None
            and files(case.destination) == after, f"emitted after the replay: {again}")
    require(canonical(emitted(case.destination)) == canonical(everything(case.exported())),
            "the deployment's events are not each emitted once")
    # Version IDs only: no value's content digest and not the version key.
    written = b"".join(files(case.destination).values()).decode()
    for secret in case.secrets():
        require(secret not in written, f"emitted a content digest or the version key: {secret}")


def retained(case):
    # 5. Run retention keeps a finished run until its terminal event is
    # acknowledged, then removes it with its lineage rows.
    case.apply(RETAIN + case.destinations)
    emitted_runs = list(case.runs)
    older, newer = case.submit(), case.submit()
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 4 and not steps(tasks), f"tasks-only worker: {tasks}")
    explained = case.explain()
    require(explained[older] == ("kept", ["unemitted_lineage"])
            and explained[newer][0] == "kept"
            and all(explained[run] == ("due", ["keep_last"]) for run in emitted_runs),
            f"explain before emission: {explained}")
    lineage_rows = lambda run: case.query(f"SELECT COUNT(*) FROM @lineage_event WHERE run = '{run}'")
    require(all(lineage_rows(run) != [("0",)] for run in emitted_runs),
            "an emitted run has no lineage rows")
    batches = lambda: int(case.query("SELECT COUNT(*) FROM @lineage_batch")[0][0])
    before = batches()
    first = case.maintain()
    explained = case.explain()
    require(older in explained and newer in explained
            and all(explained.get(run, ("removed",))[0] == "removed" for run in emitted_runs),
            f"after the first maintenance run: {first} {explained}")
    require(all(lineage_rows(run) == [("0",)] for run in emitted_runs),
            "a removed run kept its lineage rows")
    require(lineage_rows(older) == [("0",)], "an unemitted run has lineage rows")
    emitted = case.emit()
    require(emitted["batches"] and emitted["open_batch"] is None, f"emit: {emitted}")
    require(lineage_rows(older) != [("0",)], f"{older}'s events were not acknowledged")
    second = case.maintain()
    explained = case.explain()
    require(explained.get(older, ("removed",))[0] == "removed"
            and explained[newer] == ("kept", ["keep_last"]),
            f"after the emission: {second} {explained}")
    require(lineage_rows(older) == [("0",)], f"{older} kept its lineage rows")
    require(lineage_rows(newer) != [("0",)], f"{newer} lost its lineage rows")
    require(batches() == before + len(emitted["batches"]), "a lineage batch was removed")


def deferred(case):
    # 6. A checkpointed root is one OpenLineage run; nothing else is lost.
    (case.project / "flows" / "etl" / "poll.py").write_text(POLL)
    case.apply(RETAIN + case.destinations)
    polled, plain, later = case.submit("etl.poll"), case.submit(), case.submit("etl.poll")
    tasks = case.worker("--role", "tasks")
    require(tasks["succeeded"] == 6 and not steps(tasks), f"tasks-only worker: {tasks}")
    explained = case.explain()
    require(explained[polled] == ("kept", ["unemitted_lineage"]),
            f"explain before the emission: {explained}")
    before = files(case.destination)
    case.emit(env={**case.env, CRASH: "after-write"}, code=86)
    resumed = case.emit()
    require(len(resumed["batches"]) == 1 and resumed["open_batch"] is None, f"resumed: {resumed}")
    require(case.emit()["batches"] == [], "the deferring runs were emitted again")
    new = [json.loads(line) for path, data in files(case.destination).items()
           if path.startswith("segments/") and path not in before
           for line in data.decode().splitlines()]
    # Every event of the deployment is emitted once; the destination also
    # holds the events of the runs retention removed, and a declared event
    # keeps the time of the first run of its revision it was emitted with.
    export, every = case.exported(), emitted(case.destination)
    run_events = set(canonical(export["events"]))
    missing = run_events - set(canonical(every))
    require(not missing and set(canonical(e for e in new if "run" in e)) <= run_events
            and {declared_key(e) for e in export["declared"]}
            <= {declared_key(e) for e in every if "run" not in e},
            f"the deployment's events are not each emitted once: {sorted(missing)[:2]}")
    dags = [(e["job"]["name"], e["run"]["runId"]) for e in new
            if e.get("eventType") == "START" and e["job"]["name"] in ("etl.poll", "etl.orders")]
    require(sorted(name for name, _ in dags) == ["etl.orders", "etl.poll", "etl.poll"],
            f"the new runs: {dags}")
    for dag, run_id in dags:
        under = [e for e in new if "run" in e and (
            e["run"]["runId"] == run_id
            or e["run"].get("facets", {}).get("parent", {}).get("run", {}).get("runId") == run_id)]
        own = [e["eventType"] for e in under if e["job"]["name"] == dag]
        require(own == ["START", "COMPLETE"], f"{dag}: {own}")
        if dag == "etl.orders":
            ordinary = sorted(e["eventType"] for e in under if e["job"]["name"] != dag)
            require(ordinary == ["COMPLETE", "COMPLETE", "START", "START"],
                    f"the ordinary run's task events: {ordinary}")
            continue
        root = [e for e in under if e["job"]["name"] == "etl.poll.poll"]
        require([e["eventType"] for e in root] == ["START", "COMPLETE"]
                and len({e["run"]["runId"] for e in root}) == 1, f"the deferring root: {root}")
        started, completed = (e["run"]["facets"]["rflow_attempt"] for e in root)
        require((started["epoch"], started["state"]) == (1, "deferred")
                and (completed["epoch"], completed["state"]) == (2, "succeeded")
                and completed["resumed"] == {"attempt": started["attempt"], "epoch": 1,
                                             "checkpoints": 1}
                and completed["outputs"]["level"] == "accepted", f"attempts: {started} {completed}")
        [output] = root[1]["outputs"]
        [read] = [e for e in under
                  if e["job"]["name"] == "etl.poll.report" and e["eventType"] == "COMPLETE"]
        require(read["inputs"][0]["name"] == output["name"]
                and read["inputs"][0]["facets"]["version"] == output["facets"]["version"],
                f"the dependant's input: {read['inputs']} {output}")
    explained = case.explain()
    require(explained[polled] == ("due", ["keep_last"]), f"explain after the emission: {explained}")
    case.maintain()
    explained = case.explain()
    require(explained.get(polled, ("removed",))[0] == "removed"
            and explained[plain][0] == explained[later][0] == "kept",
            f"after the maintenance run: {explained}")


def switched_off(case):
    # 7. Emission off with the destination kept: no job, nothing written.
    case.apply(case.destinations + OFF)
    emit, _ = case.show()
    require(emit["value"] is False and emit["origin"] == "explicit", f"emit: {emit}")
    before = files(case.destination)
    case.submit()
    exited = case.worker()
    require(exited["succeeded"] == 2 and not steps(exited), f"worker with emission off: {exited}")
    require(not case.job()["due"], f"{JOB} is due with emission off: {case.job()}")
    require(files(case.destination) == before, "a worker emitted with emission off")


def run(journey, postgres, minio=None):
    case = Case(journey, postgres, minio)
    case.command("deploy init", "deploy", "init", "--profile", case.profile)
    case.apply()
    no_destination(case)
    destination(case)
    exits_after_tasks(case)
    crash(case)
    retained(case)
    deferred(case)
    switched_off(case)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    parser.add_argument("--s3", action="store_true",
                        help="write the lineage destination to a disposable MinIO bucket")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = ("PostgreSQL" if args.postgres else "SQLite") + (", S3" if args.s3 else "")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-lineage-") as temp:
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
        print(f"FAIL installed lineage emission ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed lineage emission ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
