"""OpenLineage import on the execution engine (CAP-05), from an exact installed wheel.

    python3 -B tests/installed/engine_lineage_import.py WHEEL [--postgres] [--s3]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, a
project declaring ``lineage.imports`` (a local directory ``vendor`` and,
with ``--s3``, a prefix ``archive`` of a bucket on a disposable MinIO, the
access key pair from two named environment variables) is planned and
applied. A producer outside RustFlow writes OpenLineage 2-0-2 NDJSON
records; the installed ``rflow lineage imports step``, ``rflow worker``
(the ``lineage.import`` maintenance job) and ``rflow lineage imports
list|show`` read them. The journey checks that:

1. (R32-G) every family is imported, run, job and dataset events, from local
   storage (and with ``--s3`` from S3), each record as one occurrence named
   by where it was read (import, object, byte position) with its exact raw
   bytes: a duplicate is a second occurrence with the same digest; an
   invalid or unsupported record is kept with its reason
   (``LINEAGE_IMPORT_INVALID_EVENT``, ``LINEAGE_IMPORT_UNSUPPORTED_EVENT``);
   standard facets (SQL, schema) are normalized and a custom facet is kept
   as ``UNKNOWN``; an unterminated tail of a directory object waits for its
   newline and is read once completed, while the last record of an S3
   object is whole; producers, jobs and datasets differing only by case or
   separator stay distinct; an imported ``COMPLETE`` is an observation only
   (``native_authority: false``) and nothing imported writes a run, an
   attempt or a materialization: no import triggers a run;
2. (R32-S20) delayed and out-of-order events (a late ``OTHER`` and a
   ``RUNNING`` arriving after ``COMPLETE``) never replace the terminal state;
   a facet's newest arrival replaces it and names what it superseded; two
   ``show`` readings of the same occurrences give identical claims;
3. (R32-S21) a job whose explicit lineage facet names two independent
   input/output paths claims those two edges (``basis: explicit``), while
   the same inputs and outputs without it claim all four combinations
   (``basis: inputs_outputs``);
4. (R32-S23) a step stopped after it acknowledged raw records and before it
   projected them (``RUSTFLOW_LINEAGE_IMPORT_CRASH=after-raw``, exit 86)
   leaves them ``raw``; with the producer's location gone, the next step
   projects every acknowledged record from its stored bytes alone, reports
   the location unavailable (exit 1), and records no task state; a step
   with the location back finds nothing new;
5. (R32-P20) events for an older date, written after newer ones were
   read, are imported like any other (progress is bytes consumed, never an
   event-time cursor) and appear in the run claims;
6. an object whose consumed bytes changed is ``diverged`` (exit 1), and
   nothing of it is acknowledged; malformed command forms are usage errors
   (exit 2) and an unknown import is ``LINEAGE_IMPORT_UNKNOWN``, all
   writing nothing.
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

from destination_fixture import Prefix
from local_preview import ROOT, require
from minio_fixture import Minio
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "lineage_import",
    "interpreters": "3.14",
    "summary": (
        "OpenLineage records written by an outside producer are imported by the installed "
        "`rflow lineage imports step` and the `lineage.import` job of `rflow worker`: every "
        "family, duplicates, invalid records, partial tails, late and out-of-order events, "
        "explicit lineage paths, and a step stopped after its raw acknowledgement replayed "
        "from stored bytes with the producer offline, on SQLite and PostgreSQL and from S3, "
        "never writing task state."
    ),
    "lanes": {
        "engine_lineage_import": (),
        "postgres-engine_lineage_import": ("--postgres",),
        "s3-engine_lineage_import": ("--s3",),
    },
}

SCHEMA = "flow_native_v2"
DATABASE = "lineage_import"
BUCKET = "rf-import"
CRASH = "RUSTFLOW_LINEAGE_IMPORT_CRASH"
JOB = "lineage.import"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
lineage:
  imports:
    vendor:
      location: ../inbox
{s3}"""
S3_IMPORT = """\
    archive:
      location: s3://{bucket}/ol
      endpoint: {endpoint}
      credentials: {{env: [RF_S3_KEY_ID, RF_S3_SECRET_KEY]}}
"""
FLOW = """\
from rflow.local import task


@task
def extract():
    return [1, 2, 3]
"""
SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
PRODUCER = "https://producer.example/airflow"
# Differs from PRODUCER only by a separator.
SIMILAR = "https://producer.example/air-flow"
SQL = "https://openlineage.io/spec/facets/1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet"
LINEAGE = ("https://openlineage.io/spec/facets/1-0-0/LineageFacet.json"
           "#/$defs/LineageJobFacet")
RUN_1 = "01900000-0000-7000-8000-000000000001"
RUN_0 = "01900000-0000-7000-8000-000000000000"
RUN_2 = "01900000-0000-7000-8000-000000000002"


def line(event):
    return json.dumps(event, separators=(",", ":"))


def dataset(name, facets=None):
    out = {"namespace": "warehouse", "name": name}
    if facets:
        out["facets"] = facets
    return out


def sql(query, producer=PRODUCER):
    return {"sql": {"_producer": producer, "_schemaURL": SQL, "query": query}}


def custom(score):
    return {"acme_quality": {"_producer": PRODUCER,
                             "_schemaURL": "https://acme.example/facets/QualityFacet.json",
                             "score": score}}


def run_event(kind, time, run, job, *, inputs=(), outputs=(), producer=PRODUCER,
              job_facets=None, run_facets=None):
    event = {"eventType": kind, "eventTime": time,
             "run": {"runId": run, **({"facets": run_facets} if run_facets else {})},
             "job": {"namespace": "warehouse", "name": job,
                     **({"facets": job_facets} if job_facets else {})},
             "inputs": list(inputs), "outputs": list(outputs),
             "producer": producer, "schemaURL": SPEC}
    return line(event)


def job_event(time, job, facets):
    return line({"eventTime": time, "job": {"namespace": "warehouse", "name": job,
                                            "facets": facets},
                 "inputs": [dataset("raw.orders")], "outputs": [dataset("mart.orders")],
                 "producer": PRODUCER, "schemaURL": f"{SPEC}#/$defs/JobEvent"})


def dataset_event(time, name):
    return line({"eventTime": time, "dataset": dataset(name), "producer": PRODUCER,
                 "schemaURL": f"{SPEC}#/$defs/DatasetEvent"})


def digest(text):
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


class Case:
    def __init__(self, journey, postgres, minio=None):
        self.journey, self.postgres, self.minio = journey, postgres, minio
        self.root = journey.root / "lineage-import"
        self.project = self.root / "project"
        self.inbox = self.root / "inbox"
        (self.project / "flows" / "etl").mkdir(parents=True)
        self.inbox.mkdir()
        (self.project / "flows" / "etl" / "orders.py").write_text(FLOW)
        keys, s3 = {}, ""
        if minio is not None:
            self.archive = Prefix(minio, BUCKET, "ol")
            s3 = S3_IMPORT.format(bucket=BUCKET, endpoint=json.dumps(minio.endpoint))
            keys = {"RF_S3_KEY_ID": minio.user, "RF_S3_SECRET_KEY": minio.password}
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
            self.env = {**journey.flow_env(DATABASE), **keys}
        else:
            self.db = self.root / "deployment.db"
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
            self.env = {**journey.env, **keys}
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend, s3=s3))

    def command(self, label, *args, env=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=self.project, env=env or self.env, code=code,
                                    error=error)

    def json(self, label, *args, code=0):
        return json.loads(self.command(label, *args, "--target", "dev", code=code))

    def step(self, code=0, env=None):
        out = self.command("lineage imports step", "lineage", "imports", "step", "--target",
                           "dev", env=env, code=code)
        return json.loads(out) if out.strip() else None

    def show(self, name="vendor", *extra):
        return self.json(f"show {name}", "lineage", "imports", "show", name, "--limit", "1000",
                         *extra)

    def listed(self):
        return {entry["name"]: entry
                for entry in self.json("imports list", "lineage", "imports", "list")["imports"]}

    def query(self, statement):
        """Every row of one read-only query; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def no_task_state(self):
        for table in ("run", "attempt", "materialization"):
            rows = self.query(f"SELECT count(*) FROM @{table}")
            require(rows == [("0",)], f"an import wrote {table} rows: {rows}")

    def apply(self):
        self.command("deploy init", "deploy", "init", "--target", "dev")
        plan = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", plan, "--json")
        if self.minio is not None:
            require(self.minio.password.encode() not in plan.read_bytes(),
                    "the plan holds the S3 secret key")
        self.command("project apply", "project", "apply", plan, "--json")

    def write(self, name, text):
        (self.inbox / name).write_text(text)

    def append(self, name, text):
        with (self.inbox / name).open("a") as out:
            out.write(text)


def by_id(view):
    return {o["id"]: o for o in view["occurrences"]}


def applied(case):
    case.apply()
    listed = case.listed()
    names = ["archive", "vendor"] if case.minio else ["vendor"]
    require(sorted(listed) == names, f"imports list: {listed}")
    vendor = listed["vendor"]
    require((vendor["applied"], vendor["location"], vendor["occurrences"], vendor["read_location"])
            == (True, str(case.inbox), 0, None), f"vendor before any step: {vendor}")
    status = case.json("maintenance status", "maintenance", "status", "--json")
    [job] = [job for job in status["jobs"] if job["kind"] == JOB]
    require(job["implemented"], f"lineage.import job: {job}")
    case.no_task_state()


FIRST = [
    run_event("START", "2026-12-01T10:00:00Z", RUN_1, "orders_daily",
              inputs=[dataset("raw.orders")], outputs=[dataset("mart.orders")],
              job_facets={**sql("select 1"), **custom(0.5)}),
    job_event("2026-12-01T10:00:01Z", "orders_daily", sql("select 1")),
    dataset_event("2026-12-01T10:00:02Z", "raw.orders"),
]
INVALID = '{"eventType":"START","eventTime":"2026-12-01T10:00:03Z"'
UNSUPPORTED = run_event("START", "2026-12-01T10:00:04Z", RUN_1, "orders_daily").replace(
    "2-0-2/OpenLineage.json", "9-9-9/OpenLineage.json")
COMPLETE = run_event("COMPLETE", "2026-12-01T11:00:00Z", RUN_1, "orders_daily",
                     inputs=[dataset("raw.orders")], outputs=[dataset("mart.orders")],
                     job_facets=sql("select 2"))
# Arrives after COMPLETE with a later event time: not terminal.
RUNNING = run_event("RUNNING", "2026-12-01T12:00:00Z", RUN_1, "orders_daily")
LATE_OTHER = run_event("OTHER", "2026-12-01T09:00:00Z", RUN_1, "orders_daily")
# R32-P20: a run of an older date, written after newer events were read.
OLDER = run_event("COMPLETE", "2026-11-01T08:00:00Z", RUN_0, "orders_daily")
# Similar names: another producer and a job differing only by case.
SIMILAR_JOB = run_event("COMPLETE", "2026-12-01T11:30:00Z", RUN_1, "Orders_daily",
                        producer=SIMILAR)


def first_read(case):
    # A duplicate, an invalid and an unsupported record, a blank line and an
    # unterminated tail.
    lines = [*FIRST, FIRST[0], INVALID, UNSUPPORTED, "", COMPLETE]
    tail = RUNNING[:40]
    case.write("a.ndjson", "\n".join(lines) + "\n" + tail)
    report = case.step()
    [vendor] = [entry for entry in report["imports"] if entry["import"] == "vendor"]
    [obj] = vendor["objects"]
    require((obj["object"], obj["status"], obj["records"], obj["invalid"], obj["waiting_bytes"])
            == ("a.ndjson", "waiting", 7, 2, len(tail)), f"first step: {obj}")
    require(report["native_authority"] is False and report["projected"] == 7,
            f"first step report: {report}")
    view = case.show("vendor", "--raw")
    occurrences = view["occurrences"]
    require([o["kind"] for o in occurrences]
            == ["run", "job", "dataset", "run", "invalid", "invalid", "run"],
            f"kinds: {occurrences}")
    records = [text for text in lines if text]
    require([o["raw"] for o in occurrences] == records, "raw bytes are not kept exactly")
    require([o["sha256"] for o in occurrences] == [digest(text) for text in records],
            "record digests")
    position, ids = 0, []
    for text in lines:
        if text:
            ids.append(f"vendor/a.ndjson@{position}")
        position += len(text) + 1
    require([o["id"] for o in occurrences] == ids, f"occurrence ids: {occurrences}")
    require(occurrences[0]["sha256"] == occurrences[3]["sha256"]
            and occurrences[0]["id"] != occurrences[3]["id"], "a duplicate is its own occurrence")
    require([o["error"] for o in occurrences[4:6]]
            == ["LINEAGE_IMPORT_INVALID_EVENT", "LINEAGE_IMPORT_UNSUPPORTED_EVENT"],
            f"invalid reasons: {occurrences[4:6]}")
    require(all(o["state"] == "projected" for o in occurrences), "not all projected")
    claims = view["claims"]
    require(claims["native_authority"] is False, f"claims: {claims}")
    [run] = claims["runs"]
    require((run["run"], run["state"], run["state_occurrence"]) == (RUN_1, "COMPLETE", ids[6]),
            f"run claim: {run}")
    # A facet's context is ["openlineage", ROLE, ENTITY].
    support = {(f["context"][1], f["name"]): f["support"] for f in claims["facets"]}
    require(support.get(("job", "acme_quality")) == "UNKNOWN"
            and support.get(("job", "sql")) == "NORMALIZED",
            f"facet support: {claims['facets']}")
    sql_facet = next(f for f in claims["facets"] if f["name"] == "sql")
    require(sql_facet["occurrences"] == [ids[6]] and ids[0] in sql_facet["superseded"],
            f"the newest facet replaces it: {sql_facet}")
    require(view["objects"][0]["consumed_bytes"] == position,
            f"the tail is not consumed: {view['objects']}")
    case.no_task_state()
    return tail


def late_and_out_of_order(case, tail):
    before = case.show()["claims"]
    case.append("a.ndjson", RUNNING[len(tail):] + "\n" + LATE_OTHER + "\n" + OLDER + "\n"
                + SIMILAR_JOB + "\n")
    # The lineage.import job of a default worker reads them.
    stdout = case.command("worker", "worker", "--target", "dev", "--idle-exit", "1")
    events = [json.loads(text) for text in stdout.splitlines() if text.startswith("{")]
    exited = next(event for event in events if event.get("event") == "exited")
    steps = [step for step in exited["maintenance"] if step["kind"] == JOB]
    require(steps and steps[0]["items"] == ["vendor:a.ndjson"] and not steps[0]["refused"],
            f"worker lineage.import steps: {exited['maintenance']}")
    view = case.show()
    runs = {(r["producer"], r["job"]["name"], r["run"]): r for r in view["claims"]["runs"]}
    main = runs[(PRODUCER, "orders_daily", RUN_1)]
    require(main["state"] == "COMPLETE" and len(main["occurrences"]) == 5,
            f"late events replaced the terminal state: {main}")
    older = runs[(PRODUCER, "orders_daily", RUN_0)]
    require((older["state"], older["event_time"]) == ("COMPLETE", "2026-11-01T08:00:00Z"),
            f"the older date's run: {older}")
    require((SIMILAR, "Orders_daily", RUN_1) in runs and len(runs) == 3, f"runs: {sorted(runs)}")
    jobs = {(j["producer"], j["job"]["name"]) for j in view["claims"]["jobs"]}
    require({(PRODUCER, "orders_daily"), (SIMILAR, "Orders_daily")} <= jobs, f"jobs: {jobs}")
    require(view["claims"] == case.show()["claims"], "two readings differ")
    require(before != view["claims"], "nothing new was claimed")
    require(view["objects"][0]["consumed_bytes"] == (case.inbox / "a.ndjson").stat().st_size,
            f"progress: {view['objects']}")
    case.no_task_state()


def explicit_paths(case):
    lineage = {"lineage": {"_producer": PRODUCER, "_schemaURL": LINEAGE, "entries": [
        {"type": "DATASET", "namespace": "warehouse", "name": "out_a",
         "inputs": [{"type": "DATASET", "namespace": "warehouse", "name": "in_a"}]},
        {"type": "DATASET", "namespace": "warehouse", "name": "out_b",
         "inputs": [{"type": "DATASET", "namespace": "warehouse", "name": "in_b"}]},
    ]}}
    ins = [dataset("in_a"), dataset("in_b")]
    outs = [dataset("out_a"), dataset("out_b")]
    case.write("b.ndjson", run_event("COMPLETE", "2026-12-02T00:00:00Z", RUN_2, "split",
                                     inputs=ins, outputs=outs, job_facets=lineage) + "\n"
               + run_event("COMPLETE", "2026-12-02T00:00:00Z", RUN_2, "cross",
                           inputs=ins, outputs=outs) + "\n")
    case.step()
    edges = case.show()["claims"]["edges"]
    split = {(e["input"]["name"], e["output"]["name"], e["basis"])
             for e in edges if e["job"]["name"] == "split"}
    require(split == {("in_a", "out_a", "explicit"), ("in_b", "out_b", "explicit")},
            f"explicit paths: {split}")
    cross = {(e["input"]["name"], e["output"]["name"])
             for e in edges if e["job"]["name"] == "cross"}
    require(len(cross) == 4 and all(e["basis"] == "inputs_outputs"
                                    for e in edges if e["job"]["name"] == "cross"),
            f"inferred paths: {cross}")


def crash_replay(case):
    records = [run_event(kind, f"2026-12-03T0{n}:00:00Z", RUN_2, "replayed")
               for n, kind in enumerate(("START", "RUNNING", "COMPLETE"))]
    case.write("c.ndjson", "\n".join(records) + "\n")
    before = case.show()["occurrences"]
    case.command("step stopped after raw", "lineage", "imports", "step", "--target", "dev",
                 env={**case.env, CRASH: "after-raw"}, code=86)
    listed = case.listed()["vendor"]
    require(listed["raw"] == 3 and listed["occurrences"] == len(before) + 3,
            f"raw after the stop: {listed}")
    raw = [o for o in case.show()["occurrences"] if o["state"] == "raw"]
    require([o["id"].split("@")[0] for o in raw] == ["vendor/c.ndjson"] * 3, f"raw: {raw}")
    # The producer's location is gone: the next step projects from the
    # stored bytes alone.
    offline = case.root / "inbox.offline"
    case.inbox.rename(offline)
    try:
        report = case.step(code=1)
    finally:
        offline.rename(case.inbox)
    require(report["recovered_projections"] == 3, f"replay: {report}")
    [vendor] = [entry for entry in report["imports"] if entry["import"] == "vendor"]
    require(vendor["status"] == "unavailable", f"offline import: {vendor}")
    view = case.show("vendor", "--raw")
    replayed = [o for o in view["occurrences"] if o["id"].startswith("vendor/c.ndjson@")]
    require([o["state"] for o in replayed] == ["projected"] * 3
            and [o["raw"] for o in replayed] == records, f"replayed: {replayed}")
    runs = {r["job"]["name"]: r for r in view["claims"]["runs"]}
    require(runs["replayed"]["state"] == "COMPLETE", f"replayed run: {runs['replayed']}")
    case.no_task_state()
    again = case.step()
    require(all(not entry.get("objects") for entry in again["imports"])
            and again["projected"] == 0 and again["recovered_projections"] == 0,
            f"a step with nothing new: {again}")


def diverged(case):
    path = case.inbox / "b.ndjson"
    original = path.read_bytes()
    count = len(case.show()["occurrences"])
    path.write_bytes(original.replace(b"split", b"SPLIT", 1) + b"\n" + FIRST[2].encode() + b"\n")
    report = case.step(code=1)
    [vendor] = [entry for entry in report["imports"] if entry["import"] == "vendor"]
    [obj] = vendor["objects"]
    require((obj["object"], obj["status"]) == ("b.ndjson", "diverged"), f"diverged: {obj}")
    require(len(case.show()["occurrences"]) == count, "a diverged object was acknowledged")
    path.write_bytes(original)
    require(case.step()["projected"] == 0, "the restored object was read again")


def from_s3(case):
    # An S3 object is whole: its last record needs no newline.
    first = "\n".join([FIRST[0], FIRST[0], INVALID, COMPLETE])
    case.archive.write("2026/12/01.ndjson", first.encode())
    report = case.step()
    [archive] = [entry for entry in report["imports"] if entry["import"] == "archive"]
    [obj] = archive["objects"]
    require((archive["location"], obj["object"], obj["status"], obj["records"], obj["invalid"])
            == (f"s3://{BUCKET}/ol", "2026/12/01.ndjson", "advanced", 4, 1), f"s3 step: {archive}")
    view = case.show("archive", "--raw")
    require([o["raw"] for o in view["occurrences"]] == first.split("\n"), "s3 raw bytes")
    require(view["occurrences"][0]["id"] == "archive/2026/12/01.ndjson@0", "s3 occurrence id")
    [run] = view["claims"]["runs"]
    require(run["state"] == "COMPLETE", f"s3 run claim: {run}")
    case.archive.write("2026/12/02.ndjson", (OLDER + "\n").encode())
    report = case.step()
    [archive] = [entry for entry in report["imports"] if entry["import"] == "archive"]
    require([o["object"] for o in archive["objects"]] == ["2026/12/02.ndjson"],
            f"only the new object is read: {archive}")
    require(case.listed()["archive"]["read_location"] == f"s3://{BUCKET}/ol", "s3 location")


def usage(case):
    before = case.show()["occurrences"]
    case.command("show unknown", "lineage", "imports", "show", "ghost", "--target", "dev",
                 code=2, error="LINEAGE_IMPORT_UNKNOWN")
    for label, args in (
        ("show no limit", ("show", "vendor", "--limit", "0")),
        ("show no name", ("show",)),
        ("list extra", ("list", "vendor")),
        ("step extra", ("step", "vendor")),
        ("no verb", ()),
    ):
        case.command(label, "lineage", "imports", *args, "--target", "dev", code=2)
    require(case.show()["occurrences"] == before, "a usage error wrote")


def run(journey, postgres, minio=None):
    case = Case(journey, postgres, minio)
    applied(case)
    tail = first_read(case)
    late_and_out_of_order(case, tail)
    explicit_paths(case)
    crash_replay(case)
    diverged(case)
    if minio is not None:
        from_s3(case)
    usage(case)
    case.no_task_state()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    parser.add_argument("--s3", action="store_true",
                        help="also import from a prefix of a disposable MinIO bucket")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = ("PostgreSQL" if args.postgres else "SQLite") + (", S3" if args.s3 else "")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-import-") as temp:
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
    except (AssertionError, KeyError, OSError, ValueError, StopIteration, IndexError) as error:
        print(f"FAIL installed lineage import ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed lineage import ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
