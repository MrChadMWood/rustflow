"""Readers of capture and imported lineage (CAP-06), from an exact installed wheel.

    python3 -B tests/installed/engine_capture_readers.py WHEEL [--postgres]

A fresh venv installs only the wheel. One project, target ``dev`` on a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment, declares flow ``extract`` (task ``poll`` captures from the
source ``orders`` into ``raw:orders``), flow ``load`` (task ``apply`` reads
``landing.unconsumed(versions="all")`` and writes ``dest:orders``) and the
lineage import ``vendor`` (a local directory an outside producer writes
OpenLineage NDJSON to). Through the installed ``rflow``:

1. Three polls: a batch of two rows (schema ``reported/1`` with ``id``
   int64 and ``amount`` int64), an empty poll reporting another schema
   (``amount`` double), and a batch of one row. ``load`` confirms both
   batches in one operation; a fourth batch is skipped with
   ``rflow consumers skip``.
2. The producer writes a START and a COMPLETE of ``orders_mart`` with an SQL
   job facet, a column-lineage output facet with a DIRECT value derivation
   and an INDIRECT filter influence, and an opaque custom ``acme_branch``
   facet; ``rflow lineage imports step`` imports them.
3. ``rflow catalog export-workspace`` (SQLite) or
   ``export-workspace-postgres`` (a SELECT-only login) seals one
   rustflow.read/2 generation: ``sources`` holds ``orders`` with its four
   polls newest first and both reported schemas with their fields;
   ``consumers`` holds ``load.apply.batches`` with three applications
   (two confirmed by one operation with its changed-row count, one
   skipped); each landed materialization of ``raw:orders`` lists the
   consumer; ``lineage_imports`` holds ``vendor`` with both occurrences'
   exact text and digests and the claims: the run's COMPLETE state, the
   ``sql`` query, the column lineage with DIRECT and INDIRECT kept apart and
   the custom facet kept raw (``UNKNOWN``), never native authority. Two
   exports give the same capture rows.
4. ``rflow history export-engine`` writes each capturing run's polls and
   the consuming run's decided applications (with their materialization);
   ``rflow catalog openlineage-engine`` gives the load attempt's
   ``raw:orders`` input the ``rflow_consumed`` facet naming both confirmed
   versions, and every event validates against the pinned schemas.
5. (SQLite) ``rflow restore deactivate``, ``copy`` and ``validate``: the
   copy's sources, polls and applications name what they reference (no
   problem); with one applied materialization deleted from a second copy,
   validation reports it missing.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey
from workspace_export import export_postgres, export_sqlite

sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402
from engine_lineage_export import Schemas, validate  # noqa: E402

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "capture-readers",
    "interpreters": "3.14",
    "summary": (
        "sources with their polls and reported schemas, consumers with their applications, "
        "and imported OpenLineage occurrences with their claims are read back from the "
        "static catalog, the history export and the OpenLineage export of the installed "
        "`rflow`, and restore validation checks what they name, on SQLite and PostgreSQL."
    ),
    "lanes": {
        "engine_capture_readers": (),
        "postgres-engine_capture_readers": ("--postgres",),
    },
}

SCHEMA = "flow_native_v2"
DATABASE = "capture_readers"
CONSUMER = "load.apply.batches"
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
      location: ../ol
"""
EXTRACT = """\
import json
from pathlib import Path

from rflow.local import source, task

INBOX = Path({inbox!r})


@task(assets=["raw:orders"], record_assets=True)
def poll(src=source("orders")):
    after = int(src.cursor or 0)
    rows = [json.loads(line) for line in INBOX.read_text().splitlines() if line]
    schema = json.loads(INBOX.with_suffix(".schema").read_text())
    new = [row for row in rows if row["id"] > after]
    if not new:
        return src.empty(range={{"after": after}}, schema=schema)
    last = new[-1]["id"]
    return src.batch(new, cursor=str(last), range={{"after": after, "to": last}}, schema=schema)
"""
LOAD = """\
import json
from pathlib import Path

from rflow.local import asset, task

landing = asset("raw:orders")
DEST = Path({dest!r})


@task(assets=["dest:orders"], record_assets=True)
def apply(batches=landing.unconsumed(versions="all")):
    rows = [row for batch in batches for row in batch.value]
    with DEST.open("a") as dest:
        dest.write(json.dumps([batches.operation_id, rows]) + "\\n")
    batches.confirm(changed_rows=len(rows))
    return rows
"""
FIRST_SCHEMA = {"id": "int64", "amount": "int64"}
SECOND_SCHEMA = {"id": "int64", "amount": "double"}

SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
PRODUCER = "https://producer.example/warehouse"
SQL = "https://openlineage.io/spec/facets/1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet"
COLUMNS = ("https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json"
           "#/$defs/ColumnLineageDatasetFacet")
RUN = "01900000-0000-7000-8000-0000000000c6"
QUERY = "INSERT INTO mart.orders SELECT id, amount * 2 FROM raw.orders WHERE amount > 0"


def event(kind, when, *, facets=False):
    run = {"runId": RUN}
    job = {"namespace": "warehouse", "name": "orders_mart"}
    outputs = [{"namespace": "warehouse", "name": "mart.orders"}]
    if facets:
        job["facets"] = {
            "sql": {"_producer": PRODUCER, "_schemaURL": SQL, "query": QUERY},
            "acme_branch": {"_producer": PRODUCER,
                            "_schemaURL": "https://acme.example/facets/BranchFacet.json",
                            "branch": "write", "order": ["write", "retain"]},
        }
        source = {"namespace": "warehouse", "name": "raw.orders"}
        outputs[0]["facets"] = {"columnLineage": {
            "_producer": PRODUCER, "_schemaURL": COLUMNS,
            "fields": {"amount": {"inputFields": [dict(source, field="amount", transformations=[
                {"type": "DIRECT", "subtype": "TRANSFORMATION", "description": "amount * 2"}])]}},
            "dataset": [dict(source, field="amount", transformations=[
                {"type": "INDIRECT", "subtype": "FILTER", "description": "amount > 0"}])],
        }}
    return json.dumps({"eventType": kind, "eventTime": when, "run": run, "job": job,
                       "inputs": [{"namespace": "warehouse", "name": "raw.orders"}],
                       "outputs": outputs, "producer": PRODUCER, "schemaURL": SPEC},
                      separators=(",", ":"))


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "capture-readers"
        self.project = self.root / "project"
        self.inbox = self.root / "orders.jsonl"
        self.ol = self.root / "ol"
        self.dest = self.root / "dest.jsonl"
        (self.project / "flows").mkdir(parents=True)
        self.ol.mkdir()
        flows = self.project / "flows"
        (flows / "extract.py").write_text(EXTRACT.format(inbox=str(self.inbox)))
        (flows / "load.py").write_text(LOAD.format(dest=str(self.dest)))
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
            self.env = journey.flow_env(DATABASE)
            self.store = ["--postgres"]
        else:
            self.db = self.root / "deployment.db"
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
            self.env = dict(journey.env)
            self.store = ["--db", str(self.db)]
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
        self.runs, self.exports = 0, 0

    def command(self, label, *args, code=0, error=None, cwd=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=cwd or self.project, env=self.env, code=code,
                                    error=error)

    def json(self, label, *args, code=0):
        return json.loads(self.command(label, *args, "--target", "dev", code=code))

    def apply(self):
        self.command("deploy init", "deploy", "init", "--target", "dev")
        plan = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", plan, "--json")
        self.command("project apply", "project", "apply", plan, "--json")

    def run(self, flow):
        self.runs += 1
        run_id = f"{flow}-{self.runs}"
        self.command(f"run {run_id}", "run", flow, "--run-id", run_id, "--target", "dev")
        report = self.json(f"inspect {run_id}", "deploy", "inspect", "--run-id", run_id)
        require(report["state"] == "succeeded", f"{run_id}: {report}")
        return run_id

    def poll(self, rows, schema):
        with self.inbox.open("a") as inbox:
            inbox.writelines(json.dumps(row) + "\n" for row in rows)
        self.inbox.with_suffix(".schema").write_text(json.dumps(schema))
        return self.run("extract")

    def catalog(self):
        self.exports += 1
        destination = self.root / f"catalog-{self.exports}"
        if self.postgres:
            export_postgres(self.journey, DATABASE, self.root, destination)
        else:
            export_sqlite(self.journey.flow, self.root, self.env, destination, self.db)
        return Export(destination)


def captured(case):
    """Steps 1 and 2: polls, a consuming load, a skip and an import."""
    case.apply()
    first = case.poll([{"id": 1, "amount": 5}, {"id": 2, "amount": 7}], FIRST_SCHEMA)
    empty = case.poll([], SECOND_SCHEMA)
    second = case.poll([{"id": 3, "amount": 2.5}], SECOND_SCHEMA)
    load = case.run("load")
    [line] = case.dest.read_text().splitlines()
    operation, rows = json.loads(line)
    require([row["id"] for row in rows] == [1, 2, 3], f"load rows: {rows}")
    third = case.poll([{"id": 4, "amount": 1.0}], SECOND_SCHEMA)
    gap = case.json("consumers skip", "consumers", "skip", CONSUMER)
    require([a["state"] for a in gap["skipped"]] == ["skipped"], f"skip: {gap}")
    (case.ol / "a.ndjson").write_text(
        event("START", "2026-12-31T01:00:00Z") + "\n"
        + event("COMPLETE", "2026-12-31T01:05:00Z", facets=True) + "\n")
    stepped = case.command("lineage imports step", "lineage", "imports", "step",
                           "--target", "dev")
    require(stepped.strip(), "the import step read nothing")
    return {"polls": [first, empty, second, third], "load": load, "operation": operation}


def catalog(case, story):
    """Step 3: the static catalog's capture collections."""
    ex = case.catalog()
    [source] = ex.collection("sources")
    require((source["id"], source["revision"], source["cursor"], source["flow"],
             source["task"]) == ("orders", 4, "4", "extract", "poll"), f"source: {source}")
    require(source["counts"] == {"polls": 4, "batch": 3, "empty": 1, "reset": 0, "landed": 3},
            f"source counts: {source['counts']}")
    polls = ex.related(source, "polls")
    require([(p["revision"], p["coverage"], p["run"]["id"], p["schema_changed"])
             for p in polls]
            == [(4, "batch", story["polls"][3], False), (3, "batch", story["polls"][2], False),
                (2, "empty", story["polls"][1], True), (1, "batch", story["polls"][0], True)],
            f"polls: {polls}")
    require(polls[-1]["range"] == {"after": 0, "to": 2} and polls[2]["range"] == {"after": 2},
            f"poll ranges: {polls}")
    history = source["schema_history"]
    require([h["revision"] for h in history] == [1, 2]
            and [h["schema"] for h in history] == [polls[3]["schema"], polls[2]["schema"]],
            f"schema history: {history}")
    fields = [{f["name"]: f["type"] for f in h["fields"]} for h in history]
    require(fields == [FIRST_SCHEMA, SECOND_SCHEMA], f"schema fields: {history}")

    [consumer] = ex.collection("consumers")
    require((consumer["id"], consumer["asset"]["id"], consumer["task"], consumer["generation"])
            == (CONSUMER, "raw:orders", "load.apply", 1), f"consumer: {consumer}")
    require(consumer["counts"] == {"pending": 0, "admitted": 0, "confirmed": 2, "skipped": 1},
            f"consumer counts: {consumer['counts']}")
    applications = ex.related(consumer, "applications")
    states = [(a["state"], a["run"]["id"] if a["run"] else None) for a in applications]
    require(states == [("skipped", None), ("confirmed", story["load"]),
                       ("confirmed", story["load"])], f"applications: {applications}")
    confirmed = applications[1:]
    require({a["operation"] for a in confirmed} == {story["operation"]}
            and {a["changed_rows"] for a in confirmed} == {3}, f"confirmed: {confirmed}")
    require(applications[0]["reason"] == "operator", f"skip reason: {applications[0]}")

    [asset] = [a for a in ex.collection("assets") if a["key"] == "raw:orders"]
    landed = ex.related(asset, "materializations")
    require(len(landed) == 3, f"landed: {landed}")
    by_id = {m["id"]: m for m in landed}
    for application in applications:
        given = by_id[application["materialization"]["id"]]["consumers"]
        require([(c["consumer"]["id"], c["state"], c["current"]) for c in given]
                == [(CONSUMER, application["state"], True)], f"materialization consumers: {given}")

    [imported] = ex.collection("lineage_imports")
    require((imported["id"], imported["location_kind"], imported["occurrences"],
             imported["invalid"], imported["native_authority"])
            == ("vendor", "directory", 2, 0, False), f"import: {imported}")
    require("location" not in imported, "the import location is exported")
    raw = (case.ol / "a.ndjson").read_text().splitlines()
    occurrences = ex.related(imported, "occurrences")
    require([(o["event_type"], o["text"], o["sha256"]) for o in occurrences]
            == [(kind, text, "sha256:" + hashlib.sha256(text.encode()).hexdigest())
                for kind, text in zip(("START", "COMPLETE"), raw)],
            f"occurrences: {occurrences}")
    claims = ex.related(imported, "claims")
    [run] = [c for c in claims if c["kind"] == "run"]
    require((run["run"], run["state"]) == (RUN, "COMPLETE"), f"run claim: {run}")
    facets = {c["name"]: c for c in claims if c["kind"] == "facet"}
    require(facets["sql"]["support"] == "NORMALIZED" and QUERY in json.dumps(facets["sql"]),
            f"sql facet: {facets.get('sql')}")
    # An opaque facet is kept raw: no normalized form, its bytes are the
    # occurrence's text.
    branch = facets["acme_branch"]
    require((branch["support"], branch["normalized"]) == ("UNKNOWN", None)
            and branch["occurrences"] == [occurrences[1]["id"]]
            and '"order":["write","retain"]' in occurrences[1]["text"],
            f"custom facet: {branch}")
    columns = json.dumps(facets["columnLineage"])
    require('"DIRECT"' in columns and '"INDIRECT"' in columns and "FILTER" in columns,
            f"column lineage: {facets}")
    require(all(c["type"] == "lineage_claim" for c in claims), "claim rows")
    again = case.catalog()
    for name in ("sources", "consumers", "lineage_imports"):
        require(again.collection(name) == ex.collection(name), f"{name} differ between exports")
    require(again.related(imported, "claims") == claims, "claims differ between exports")
    return ex


def exported(case, story):
    """Step 4: history manifests and the OpenLineage export."""
    archive = case.root / "history"
    case.command("history export-engine", "history", "export-engine", archive, "--target", "dev")
    manifests = {entry["run"]: entry for path in sorted(archive.glob("runs-*.json"))
                 for entry in json.loads(path.read_text())["runs"]}
    for revision, run in enumerate(story["polls"], 1):
        [poll] = manifests[run]["polls"]
        require((poll["source"], poll["revision"], poll["task"])
                == ("orders", revision, "poll"), f"{run} polls: {poll}")
        require("applications" not in manifests[run], f"{run} applications")
    applied = manifests[story["load"]]["applications"]
    require([(a["consumer"], a["state"], a["operation"], a["changed_rows"]) for a in applied]
            == [(CONSUMER, "confirmed", story["operation"], 3)] * 2, f"applications: {applied}")
    require(all(a["materialization"] for a in applied) and "polls" not in manifests[story["load"]],
            f"load manifest: {manifests[story['load']]}")

    export = case.json("openlineage-engine", "catalog", "openlineage-engine")
    require(export["skipped"] == [], f"skipped: {export['skipped']}")
    events = export["events"]
    validate(Schemas(), events)
    [complete] = [e for e in events if e.get("eventType") == "COMPLETE"
                  and e["job"]["name"].endswith("load.apply")
                  and e["run"]["facets"].get("parent")]
    [given] = [d for d in complete["inputs"] if d["name"] == "raw:orders"]
    facet = given["facets"]["rflow_consumed"]
    require((facet["level"], facet["consumer"], facet["generation"], facet["count"])
            == ("pinned", CONSUMER, 1, 2), f"rflow_consumed: {facet}")
    require({v["state"] for v in facet["versions"]} == {"confirmed"}
            and {v["materialization"] for v in facet["versions"]}
            == {a["materialization"] for a in applied}, f"consumed versions: {facet}")


def restored(case, ex):
    """Step 5 (SQLite): restore validation of what capture rows name."""
    status = json.loads(case.command("restore status", "restore", "status", *case.store))
    incarnation = status["incarnation"]
    case.command("restore deactivate", "restore", "deactivate", *case.store,
                 "--expect-incarnation", incarnation)
    reports = []
    for name in ("copy.db", "damaged.db"):
        copy = case.root / name
        case.command(f"restore copy {name}", "restore", "copy", *case.store, "--target-db", copy,
                     "--expect-incarnation", incarnation)
        if name == "damaged.db":
            [consumer] = ex.collection("consumers")
            given = ex.related(consumer, "applications")[1]
            with closing(sqlite3.connect(copy)) as db, db:
                # Damage the copy: the schema refuses a delete, so drop its
                # guards on this one table first.
                for (trigger,) in db.execute("SELECT name FROM sqlite_master WHERE type = "
                                             "'trigger' AND tbl_name = 'materialization'"):
                    db.execute(f'DROP TRIGGER "{trigger}"')
                deleted = db.execute("DELETE FROM materialization WHERE commit_id = ? AND asset = ?",
                                     (given["commit"], "raw:orders")).rowcount
            require(deleted == 1, f"deleted {deleted} materializations")
        # A copy with a problem exits 1 with the report.
        reports.append(json.loads(case.command(
            f"restore validate {name}", "restore", "validate", "--db", copy,
            "--expect-incarnation", incarnation, code=int(name == "damaged.db"))))
    intact, damaged = reports
    require(intact["problems"] == [] and intact["active"] is False, f"validate: {intact}")
    require(len(damaged["problems"]) == 1
            and damaged["problems"][0].endswith("its materialization is missing")
            and CONSUMER in damaged["problems"][0], f"damaged: {damaged}")


def run(case):
    story = captured(case)
    ex = catalog(case, story)
    exported(case, story)
    if not case.postgres:
        restored(case, ex)
    return ex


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
        with tempfile.TemporaryDirectory(prefix="rf-capture-readers-") as temp:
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
                run(Case(journey, args.postgres))
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"FAIL installed engine capture readers ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine capture readers ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
