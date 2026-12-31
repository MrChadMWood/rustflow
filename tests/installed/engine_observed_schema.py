"""Observed schemas, with no inference and no cell value, from an exact installed wheel.

    python3 -B tests/installed/engine_observed_schema.py WHEEL [--postgres]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, a
project flow ``sales.orders`` is planned and applied with ``rflow project
plan/apply``; runs are submitted by flow name and run by ``rflow worker``.
Its task ``load`` (``record_assets=True``) materializes ``sales:orders``
from a ``polars.DataFrame``: the flow's own stand-in class writes an Arrow
IPC stream that Polars 2.2.0 recorded (``order_id`` int64, ``region``
string_view, ``amount`` int64 in the first run and double in the second;
three rows; every string cell starts with ``cell-``), so the gate needs no
Polars. ``notes`` returns a JSON value. A second flow ``sales.matrix``
returns a ``numpy.ndarray`` the same way: its stand-in class and stand-in
``numpy.lib.format.write_array`` write an npy file NumPy 2.5.2 recorded
(``<i8``, shape ``(2, 3)``), so the gate needs no NumPy either. The journey
checks that:

1. (R32-G05-1) the default ``observed-schema`` is true with origin
   ``default``; each accepted ``load`` links its output to one stored
   schema, with the field names, types and nullability and three rows,
   and the stored schema body holds no cell value; ``notes`` (``value/1``)
   links none;
2. (R32-G05-2) the type change gives a second digest: the store holds the
   two schemas, each once;
3. (R32-G05-3) ``rflow catalog openlineage-engine`` gives each ``load``
   COMPLETE output the standard ``schema`` facet (SchemaDatasetFacet 1-2-0)
   with the observed fields and types, ``outputStatistics.rowCount`` 3 and
   ``rflow_schema`` (level ``observed``, the digest); the ``notes`` output
   has neither; every event and facet validates against the pinned schemas;
4. (R32-G05-4) the workspace read model gives each ``load`` invocation
   output the same schema, ``notes`` outputs ``schema: null``, the asset
   two ``schema_history`` observations (newest first, linked to their
   materializations, whose ``metadata.rows`` is 3) and the root coverage
   ``schemas: observed_only``;
5. (R32-G05-5) no cell value is in the lineage events or in any file of the
   read-model export;
6. (R32-G05-2) a fourth run of the first stream links the first digest
   and stores no schema again;
7. (R32-G05-1) the accepted ``sales.matrix`` output (``npy/1``) links one
   stored schema ``{format: npy/1, dtype: <i8}`` with shape ``[2,3]`` and
   no row count;
8. (R32-G05-6) with the override ``"sales.*": {observed-schema: false}``
   (no ``GENERATION_NOT_APPLIED`` warning) a further run links no schema and
   the earlier schemas stay; then with the deployment value
   ``generate.observed-schema: false`` and no override (project show:
   false, origin ``explicit``, no ``GENERATION_NOT_APPLIED``), a run of each
   flow links no schema and every earlier schema and link stays.
"""

import argparse
import gzip
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey
from workspace_export import export_postgres, export_sqlite

sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402
from engine_lineage_export import Schemas, validate  # noqa: E402

SCHEMA = "flow_native_v2"
DATABASE = "observed"
PASSWORD = "rflow-observed-password-never-in-a-plan"
FIXTURES = ROOT / "crates" / "flow-engine" / "src" / "observed" / "fixtures"
ORDERS = "sales:orders"
CELL = b"cell-"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
"""
OFF = """\
generate:
  overrides:
    "sales.*": {observed-schema: false}
"""
DEPLOYMENT_OFF = """\
generate:
  observed-schema: false
"""
FLOW = """\
from pathlib import Path

from rflow.local import AssetResult, task


class DataFrame:
    \"\"\"Stands in for polars.DataFrame: writes a stream Polars recorded.\"\"\"

    __module__ = "polars"

    def __init__(self, stream):
        self.stream = stream

    def write_ipc_stream(self, sink):
        sink.write(self.stream)


@task(assets=["sales:orders"], record_assets=True)
def load():
    return AssetResult({{"sales:orders": DataFrame(Path({table!r}).read_bytes())}})


@task
def notes():
    return {{"note": "-".join(("cell", "json", "Z4q"))}}
"""
# R32-G05-1: the default codec writes a numpy.ndarray with
# numpy.lib.format.write_array; the stand-ins write the file NumPy recorded.
MATRIX = """\
import sys
import types
from pathlib import Path

from rflow.local import task


class ndarray:
    \"\"\"Stands in for numpy.ndarray of a plain (non-object) dtype.\"\"\"

    __module__ = "numpy"

    class dtype:
        hasobject = False


def write_array(sink, array, allow_pickle):
    sink.write(Path({npy!r}).read_bytes())


@task
def matrix():
    numpy = types.ModuleType("numpy")
    numpy.lib = types.SimpleNamespace(format=types.SimpleNamespace(write_array=write_array))
    sys.modules["numpy"] = numpy
    return ndarray()
"""
NPY = ("npy/1", {"format": "npy/1", "dtype": "<i8"}, "", "[2,3]")


def fields(amount):
    return [{"name": "order_id", "type": "int64", "nullable": True},
            {"name": "region", "type": "string_view", "nullable": True},
            {"name": "amount", "type": amount, "nullable": True}]


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "observed"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        self.empty.mkdir(parents=True)
        self.table = self.root / "table.arrows"
        self.npy = self.root / "matrix.npy"
        self.npy.write_bytes((FIXTURES / "matrix.npy").read_bytes())
        self.profile = self.root / "profile.json"
        self.runs, self.plans, self.exports = 0, 0, 0
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                       "password: {env: RFLOW_PASSWORD}}}")
            self.env = {**journey.flow_env(DATABASE), "RFLOW_PASSWORD": PASSWORD}
            self.store = ["--postgres"]
        else:
            self.db = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.db)}
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
            self.env = dict(journey.env)
            self.store = ["--db", str(self.db)]
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        self.base = PROJECT.format(backend=backend)

    def command(self, label, *args, cwd=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=cwd or self.empty, env=self.env, code=code, error=error)

    def rows(self, statement):
        """Every row of one query on the engine's tables; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def apply(self, extra=""):
        path = self.project / "flows" / "sales" / "orders.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(FLOW.format(table=str(self.table)))
        path.with_name("matrix.py").write_text(MATRIX.format(npy=str(self.npy)))
        (self.project / "rflow_project.yml").write_text(self.base + extra)
        self.plans += 1
        out = self.root / f"plan-{self.plans}.json"
        self.command("project plan", "project", "plan", "--out", out, "--json", cwd=self.project)
        self.command("project apply", "project", "apply", out, "--json", cwd=self.project)
        return json.loads(self.command("project show", "project", "show", "--json",
                                       cwd=self.project))

    def run(self, fixture=None, flow="sales.orders", tasks=2):
        if fixture is not None:
            self.table.write_bytes((FIXTURES / fixture).read_bytes())
        self.runs += 1
        run_id = f"observed-{self.runs}"
        self.command(f"submit {run_id}", "deploy", "submit", "--flow", flow,
                     "--run-id", run_id, "--profile", self.profile)
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1")
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = next(e for e in events if e.get("event") == "exited")
        require(exited["succeeded"] == tasks and exited["failed"] == 0, f"{run_id}: {exited}")
        return run_id

    def linked(self, run_id):
        """`{task: (format, body, rows, shape)}` of the schemas linked to `run_id`'s outputs."""
        out = {}
        for task, fmt, body, rows, shape in self.rows(
                "SELECT o.task, s.format, s.body, o.row_count, o.shape FROM @output_schema o"
                " JOIN @observed_schema s ON s.digest = o.schema_digest"
                f" WHERE o.run = '{run_id}' ORDER BY o.task"):
            out[task] = (fmt, json.loads(body), rows, shape)
        return out

    def lineage(self):
        export = json.loads(self.command("openlineage export", "catalog", "openlineage-engine",
                                         *self.store))
        require(export["skipped"] == [], f"skipped: {export['skipped']}")
        return export

    def catalog(self):
        self.exports += 1
        destination = self.root / f"catalog-{self.exports}"
        if self.postgres:
            export_postgres(self.journey, DATABASE, self.root, destination)
        else:
            export_sqlite(self.journey.flow, self.root, self.env, destination, self.db)
        return destination, Export(destination)


def written(directory):
    """Every byte of the export under `directory`, packs decompressed."""
    out = b""
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            raw = path.read_bytes()
            out += gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    return out


def steps(case, schemas):
    require(CELL in (FIXTURES / "orders_v1.arrows").read_bytes(), "the fixture's cells")
    shown = case.apply()
    leaf = shown["settings"]["generate"]["observed-schema"]
    require(leaf["value"] is True and leaf["origin"] == "default", f"observed-schema: {leaf}")

    # 1 and 2: one schema per run, two digests in all.
    first, second = case.run("orders_v1.arrows"), case.run("orders_v2.arrows")
    for run_id, amount in ((first, "int64"), (second, "double")):
        linked = case.linked(run_id)
        require(list(linked) == ["load"], f"{run_id}: linked {linked}")
        fmt, body, rows, shape = linked["load"]
        require(fmt == "arrow/1" and body == {"format": "arrow/1", "fields": fields(amount)}
                and rows == "3" and shape == "", f"{run_id}: {linked['load']}")
    stored = case.rows("SELECT digest, body FROM @observed_schema ORDER BY digest")
    require(len(stored) == 2, f"stored schemas: {stored}")
    require(not any(CELL.decode() in body for _, body in stored), "a cell value is in a schema")
    digests = {run_id: case.rows(f"SELECT schema_digest FROM @output_schema WHERE run = '{run_id}'")
               [0][0] for run_id in (first, second)}
    require(digests[first] != digests[second], f"one digest for two schemas: {digests}")

    # 3: lineage.
    export = case.lineage()
    events = export["events"]
    validate(schemas, events + export["declared"])
    completes = [e for e in events if e["eventType"] == "COMPLETE"
                 and e["job"]["name"].endswith((".load", ".notes"))]
    require(len(completes) == 4, f"COMPLETE events: {[e['job']['name'] for e in completes]}")
    for event in completes:
        [output] = event["outputs"]
        if event["job"]["name"].endswith(".notes"):
            require("schema" not in output["facets"] and "rflow_schema" not in output["facets"]
                    and "rowCount" not in output.get("outputFacets", {}).get(
                        "outputStatistics", {}), f"a JSON value has a schema: {output}")
            continue
        require(output["name"] == ORDERS, f"load output {output['name']}")
        got = [(f["name"], f["type"]) for f in output["facets"]["schema"]["fields"]]
        require(got in ([(f["name"], f["type"]) for f in fields(a)] for a in ("int64", "double")),
                f"schema facet: {got}")
        require(output["outputFacets"]["outputStatistics"]["rowCount"] == 3, f"rowCount: {output}")
        observed = output["facets"]["rflow_schema"]
        require(observed["level"] == "observed" and observed["digest"] in digests.values(),
                f"rflow_schema: {observed}")

    # 4: the read model.
    directory, ex = case.catalog()
    require(ex.data["coverage"]["schemas"] == "observed_only", f"coverage {ex.data['coverage']}")
    for invocation in ex.invocations():
        [output] = invocation["outputs"]
        if invocation["task"] == "notes":
            require(output["schema"] is None, f"notes schema: {output}")
            continue
        schema = output["schema"]
        require(schema["format"] == "arrow/1" and schema["rows"] == 3
                and schema["digest"] in digests.values()
                and schema["fields"] in (fields("int64"), fields("double")), f"load: {schema}")
    [asset] = [a for a in ex.collection("assets") if a["key"] == ORDERS]
    history = ex.related(asset, "schema_history")
    require([h["digest"] for h in history] == [digests[second], digests[first]],
            f"schema history {[h['digest'] for h in history]}")
    require(history[0]["fields"] == fields("double") and history[1]["fields"] == fields("int64"),
            f"history fields {history}")
    materializations = ex.related(asset, "materializations")
    require([h["materialization"]["id"] for h in history] == [m["id"] for m in materializations],
            "history and materializations")
    require(all(m["metadata"]["rows"] == 3 for m in materializations), "materialization rows")

    # 5: no cell value in any export.
    lineage = json.dumps(export).encode()
    require(CELL not in lineage, "a cell value is in the lineage events")
    require(CELL not in written(directory), "a cell value is in the read-model export")

    # 6 (R32-G05-2): an equal schema is stored once; its link names the
    # first digest.
    repeat = case.run("orders_v1.arrows")
    require(case.rows(f"SELECT schema_digest FROM @output_schema WHERE run = '{repeat}'")
            == [(digests[first],)], f"{repeat}: {case.linked(repeat)}")
    require(case.rows("SELECT digest, body FROM @observed_schema ORDER BY digest") == stored,
            "an equal schema was stored again")

    # 7 (R32-G05-1): an npy/1 value links its dtype and shape.
    matrix = case.run(flow="sales.matrix", tasks=1)
    require(case.linked(matrix) == {"matrix": NPY}, f"{matrix}: {case.linked(matrix)}")
    require(len(case.rows("SELECT digest FROM @observed_schema")) == 3, "the npy schema")

    # 8 (R32-G05-6): the override records none and keeps the earlier schemas.
    def unchanged(what):
        require(len(case.rows("SELECT digest FROM @observed_schema")) == 3,
                f"the stored schemas {what}")
        require(len(case.rows("SELECT slot FROM @output_schema")) == 4, f"the earlier links {what}")

    def applied(shown, value, origin):
        require(not [w for w in shown["warnings"] if w["code"] == "GENERATION_NOT_APPLIED"],
                f"warnings: {shown['warnings']}")
        leaf = shown["settings"]["generate"]["observed-schema"]
        require((leaf["value"], leaf["origin"]) == (value, origin), f"observed-schema: {leaf}")

    applied(case.apply(OFF), True, "default")
    third = case.run("orders_v1.arrows")
    require(case.linked(third) == {}, f"{third}: {case.linked(third)}")
    unchanged("after the override")
    # The deployment value alone, without the override.
    applied(case.apply(DEPLOYMENT_OFF), False, "explicit")
    for run_id in (case.run("orders_v2.arrows"), case.run(flow="sales.matrix", tasks=1)):
        require(case.linked(run_id) == {}, f"{run_id}: {case.linked(run_id)}")
    unchanged("after the deployment value")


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
        schemas = Schemas()
        with tempfile.TemporaryDirectory(prefix="rf-observed-") as temp:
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
                case = Case(journey, args.postgres)
                case.command("deploy init", "deploy", "init", "--profile", case.profile)
                steps(case, schemas)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed observed schemas ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed observed schemas ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
