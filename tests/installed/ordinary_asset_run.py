"""Exercise ordinary `rflow run` asset outputs beside object passing with an exact wheel.

A fresh venv installs only the wheel. One ordinary DAG passes a managed JSON
object between tasks and also runs two tasks that record declared assets: a
required two-key producer that consumes the object and reports one named check
(a second declared check is left unreported), and a subsettable root that
produces one of its two keys. A scalar task follows both with control-only
edges. The same graph is declared once in Python and once in YAML over plain
functions; both lower to the same plan and record the same coverage.

Checks, on SQLite or (with --postgres) disposable socket-only PostgreSQL 16:

- object tasks report their object and record no asset coverage; the asset
  tasks report exact materializations, artifacts and check verdicts (an
  unreported check is `not_run`, a failed check does not fail the task);
- every declared slot is a declared write; the stored bytes are exact;
- a required producer that omits a key, an empty subset, an unknown check and
  a check over an unproduced key all fail without recording coverage;
- `record_assets` without an artifact root, or with a data consumer, is
  refused before any store change; resume after success reports the same;
- the workspace export (`rflow catalog export-workspace` on SQLite,
  `export-workspace-postgres` through a SELECT-only login on PostgreSQL)
  carries exactly the recorded materializations with their bytes and the
  reported and unreported check results, and names the DATA inputs.
"""

import argparse
import gzip
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, command, require
from workspace_export import export_postgres, export_sqlite, projection

PYTHON = '''\
from rflow.local import AssetResult, task


@task(output_codec="json")
def load():
    return {"rows": [3, 4, 5], "label": "daily"}


@task(inputs={"table": "load"})
def count(table):
    return len(table["rows"])


@task(
    inputs={"table": "load"},
    assets=["sales:daily/summary", "sales:daily/totals"],
    record_assets=True,
    checks={
        "positive": "sales:daily/totals",
        "labelled": {"asset": "sales:daily/summary", "severity": "warn"},
    },
)
def publish(table):
    total = sum(table["rows"])
    return AssetResult(
        {
            "sales:daily/totals": f"total={total}\\n".encode(),
            "sales:daily/summary": table["label"].encode(),
        },
        checks={"positive": total < 0},
    )


@task(assets=["sales:region/east", "sales:region/west"], record_assets=True, subsettable=True)
def regions():
    return {"sales:region/east": b"east=7\\n"}


@task(after=["publish", "regions", "count"])
def done():
    return True
'''

TASKS = '''\
from rflow.local import AssetResult


def load():
    return {"rows": [3, 4, 5], "label": "daily"}


def count(table):
    return len(table["rows"])


def publish(table):
    total = sum(table["rows"])
    return AssetResult(
        {
            "sales:daily/totals": f"total={total}\\n".encode(),
            "sales:daily/summary": table["label"].encode(),
        },
        checks={"positive": total < 0},
    )


def regions():
    return {"sales:region/east": b"east=7\\n"}


def done():
    return True
'''

YAML = '''\
schema_version: 1
dag_id: ordinary_assets
producers:
  load:
    callable: tasks.load
    output_codec: json
  count:
    callable: tasks.count
    inputs:
      table: {task: load, output: result}
  publish:
    callable: tasks.publish
    inputs:
      table: {task: load, output: result}
    record_assets: ["sales:daily/totals", "sales:daily/summary"]
    checks:
      positive: "sales:daily/totals"
      labelled: {asset: "sales:daily/summary", severity: warn}
  regions:
    callable: tasks.regions
    record_assets: ["sales:region/west", "sales:region/east"]
    subsettable: true
  done:
    callable: tasks.done
    after: [publish, regions, count]
'''

EXPECTED_BYTES = {
    "sales:daily/totals": b"total=12\n",
    "sales:daily/summary": b"daily",
    "sales:region/east": b"east=7\n",
}
EXPECTED_CHECKS = {
    "sales:daily/totals": {"positive": {"severity": "error", "verdict": "fail"}},
    "sales:daily/summary": {"labelled": {"severity": "warn", "verdict": "not_run"}},
}

# Each failing body replaces the publish or regions body; an extra decorator
# argument may declare a check.
FAILURES = {
    "missing required key": ("publish", '{"sales:daily/totals": b"x"}', None),
    "empty subset": ("regions", "{}", None),
    "unknown check": ("publish", 'AssetResult({"sales:daily/totals": b"x", '
                      '"sales:daily/summary": b"y"}, checks={"other": True})', None),
    "check over unproduced key": ("regions", 'AssetResult({"sales:region/east": b"x"}, '
                                  'checks={"absent": True})',
                                  'checks={"absent": "sales:region/west"}'),
}


def failing_source(task, body, declaration):
    """Replace one task body (up to the next top-level definition)."""
    head = f"def {task}("
    start = PYTHON.index(head)
    suite = PYTHON.index("\n", start) + 1
    end = PYTHON.find("\n\n\n", suite)
    source = PYTHON[:suite] + f"    return {body}\n" + PYTHON[end:]
    if declaration is not None:
        source = source.replace("subsettable=True)", f"subsettable=True, {declaration})")
    require(source != PYTHON and source.count("subsettable=True") == 1,
            f"{task}: fixture substitution failed")
    return source


def artifact_path(cas, artifact):
    digest = artifact["blob_digest"].removeprefix("sha256:")
    matches = list(cas.rglob(f"blob-{digest}"))
    require(len(matches) == 1, f"artifact {digest} is not stored exactly once")
    return matches[0]


def check_report(report, cas):
    tasks = report["tasks"]
    require(tasks.keys() == {"load", "count", "publish", "regions", "done"},
            f"unexpected tasks: {sorted(tasks)}")
    require(all(info["status"] == "succeeded" for info in tasks.values()),
            f"not all tasks succeeded: {tasks}")
    require("object" in tasks["load"] and "assets" not in tasks["load"],
            "the object producer recorded asset coverage")
    require(tasks["count"].get("value") == 3 and "assets" not in tasks["count"],
            "the object consumer did not decode its input or recorded coverage")
    require(tasks["done"].get("value") is True, "the follower did not run")
    produced = {**tasks["publish"]["assets"], **tasks["regions"]["assets"]}
    require(produced.keys() == EXPECTED_BYTES.keys(),
            f"wrong recorded keys (subset must leave west unfilled): {sorted(produced)}")
    ids = set()
    for key, record in produced.items():
        require(record["materialization"].startswith("materialization:sha256:"),
                f"{key}: missing materialization identity")
        ids.add(record["materialization"])
        require(artifact_path(cas, record["artifact"]).read_bytes() == EXPECTED_BYTES[key],
                f"{key}: stored bytes differ")
        require(int(record["artifact"]["byte_count"]) == len(EXPECTED_BYTES[key]),
                f"{key}: wrong byte count")
        require(record.get("checks", {}) == EXPECTED_CHECKS.get(key, {}),
                f"{key}: wrong check results {record.get('checks')}")
    require(len(ids) == 3, "materialization identities are not distinct")
    return ids


def normalized(report):
    """Drop per-attempt identities; keep keys, bytes, checks and values."""
    def strip(info):
        info = {key: value for key, value in info.items() if key != "worker"}
        if "assets" in info:
            info["assets"] = {
                key: {k: v for k, v in record.items() if k != "materialization"}
                for key, record in info["assets"].items()
            }
        return info
    return {name: strip(info) for name, info in report["tasks"].items()}


class Sqlite:
    def __init__(self, root, flow, env):
        self.root, self.flow, self.env = root, flow, env
        self.label = "SQLite"

    def store(self, name):
        return ["--db", self.root / name / "store.sqlite"]

    def fresh(self, name):
        return not (self.root / name / "store.sqlite").exists()

    def invoke(self, label, argv, name, *, code=0, error=None):
        return command(label, argv, self.root / name, self.env, code=code, error=error)

    def export(self, name, directory):
        return export_sqlite(self.flow, self.root / name, self.env, directory,
                             self.root / name / "store.sqlite")

    def declared_writes(self, name):
        db = self.root / name / "store.sqlite"
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
            return con.execute("SELECT count(*) FROM declared_write").fetchone()[0]


class Postgres:
    def __init__(self, root, journey):
        self.root, self.journey, self.flow = root, journey, journey.flow
        self.created = set()
        self.label = "PostgreSQL"

    def store(self, name):
        if name not in self.created:
            self.journey.sql("postgres", f"CREATE DATABASE r_{name}")
            self.created.add(name)
        return ["--postgres"]

    def fresh(self, name):
        tables = self.journey.sql(
            f"r_{name}",
            "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'flow_native_v1'",
        )
        return int(tables) == 0

    def invoke(self, label, argv, name, *, code=0, error=None):
        return self.journey.command(
            label, argv, cwd=self.root / name, env=self.journey.flow_env(f"r_{name}"),
            code=code, error=error,
        )

    def export(self, name, directory):
        return export_postgres(self.journey, f"r_{name}", self.root / name, directory)

    def declared_writes(self, name):
        return int(self.journey.sql(
            f"r_{name}", "SELECT count(*) FROM flow_native_v1.declared_write"
        ))


def workspace(backend, name, files):
    directory = backend.root / name
    directory.mkdir()
    for file, text in files.items():
        (directory / file).write_text(text, encoding="utf-8")
    cas = directory / "cas"
    cas.mkdir(mode=0o700)
    return directory, cas


def check_story(backend):
    flow = backend.flow

    # Python and YAML declarations lower to one plan.
    _, _ = workspace(backend, "plan", {"dag.py": PYTHON, "tasks.py": TASKS, "dag.yaml": YAML})
    python_plan = json.loads(backend.invoke(
        "python plan", [flow, "plan", "dag.py"], "plan"))
    yaml_plan = json.loads(backend.invoke(
        "yaml plan", [flow, "plan", "tasks.py", "--yaml", "dag.yaml", "--json"], "plan"))
    require(python_plan["tasks"] == yaml_plan["tasks"],
            f"Python and YAML lower differently:\n{python_plan['tasks']}\n{yaml_plan['tasks']}")

    reports = {}
    for name, source, extra in (
        ("python", {"dag.py": PYTHON}, ["dag.py"]),
        ("yaml", {"tasks.py": TASKS, "dag.yaml": YAML}, ["tasks.py", "--yaml", "dag.yaml"]),
    ):
        _, cas = workspace(backend, name, source)
        store = backend.store(name)
        report = json.loads(backend.invoke(
            f"{name} run", [flow, "run", *extra, *store, "--artifact-root", cas,
                            "--workers", "2"], name))
        ids = check_report(report, cas)
        require(backend.declared_writes(name) == 4,
                "every declared asset slot (and nothing else) is a declared write")
        resumed = json.loads(backend.invoke(
            f"{name} resume", [flow, "resume", *extra, *store, "--artifact-root", cas], name))
        require(resumed == report, "resume after success reports differently")
        inspected = json.loads(backend.invoke(f"{name} inspect", [flow, "inspect", *store], name))
        require(inspected == report, "source-free inspection differs from the run report")
        reports[name] = report
        check_export(backend, name, ids)
    require(normalized(reports["python"]) == normalized(reports["yaml"]),
            "Python and YAML record different coverage")

    # Wrong outcomes fail the task and record nothing for it.
    for label, (task, body, declaration) in FAILURES.items():
        name = "fail_" + label.replace(" ", "_")
        source = failing_source(task, body, declaration)
        _, cas = workspace(backend, name, {"dag.py": source})
        report = json.loads(backend.invoke(
            label, [flow, "run", "dag.py", *backend.store(name), "--artifact-root", cas],
            name, code=1))
        tasks = report["tasks"]
        require(tasks[task]["status"] == "failed" and "assets" not in tasks[task],
                f"{label}: expected a failed task without coverage, got {tasks[task]}")
        require(tasks["done"]["status"] == "blocked", f"{label}: follower was not blocked")
        other = "regions" if task == "publish" else "publish"
        require(tasks[other]["status"] == "succeeded", f"{label}: independent task did not finish")

    # Refusals before any store change.
    _, cas = workspace(backend, "refused", {
        "dag.py": PYTHON,
        "consumer.py": PYTHON + '\n\n@task(inputs={"value": "regions"})\ndef sink(value):\n'
                                '    return value\n',
    })
    store = backend.store("refused")
    backend.invoke("record_assets without an artifact root",
                   [flow, "run", "dag.py", *store], "refused", code=2)
    backend.invoke("data input from a recording task",
                   [flow, "run", "consumer.py", *store, "--artifact-root", cas],
                   "refused", code=2)
    require(backend.fresh("refused"), "a refused declaration changed the store")
    require(not list(cas.iterdir()), "a refused declaration initialized the artifact store")


def check_export(backend, name, ids):
    directory = backend.root / name / "catalog"
    backend.export(name, directory)
    # rustflow.read/2 keeps bodies in gzip packs beside the plain root.
    text = "\n".join(
        [path.read_text(encoding="utf-8") for path in directory.rglob("*.json")]
        + [gzip.decompress(path.read_bytes()).decode("utf-8")
           for path in directory.rglob("*.json.gz")])
    exported = {
        token.rstrip('"') for token in text.split('"')
        if token.startswith("materialization:sha256:")
    }
    require(exported == ids, f"export materializations {sorted(exported)} != {sorted(ids)}")
    for verdict in ('"verdict":"fail"', '"verdict":"not_run"'):
        require(verdict in text.replace(" ", ""), f"export lacks check result {verdict}")
    view = projection(directory)
    require(view["input_route"] == "ordinary_inputs", f"input route {view['input_route']}")
    [run] = view["runs"].values()
    tasks = run["tasks"]
    data = lambda task: [edge[:2] for edge in tasks[task]["inputs"]]  # noqa: E731
    require(data("count") == data("publish") == [("load", "execution")],
            f"DATA inputs are not exported: {tasks}")
    require(tasks["done"]["inputs"] == [] and tasks["done"]["predecessors"]
            == ["count", "publish", "regions"], "control-only edges are not DATA inputs")
    produced = {
        (task, version.removeprefix("sha256:"), size)
        for asset in view["assets"].values()
        for task, _, version, size in asset["materializations"]
    }
    expected = {
        ("publish" if key.startswith("sales:daily") else "regions",
         hashlib.sha256(data_bytes).hexdigest(), len(data_bytes))
        for key, data_bytes in EXPECTED_BYTES.items()
    }
    require(produced == expected, f"exported coverage {sorted(produced)} != {sorted(expected)}")
    require(tasks["publish"]["materializations"] == 2 and tasks["regions"]["materializations"] == 1
            and tasks["load"]["materializations"] == 0, "object passing exported coverage")
    verdicts = sorted(json.loads(c)["verdict"] for asset in view["assets"].values()
                      for c in asset["check_results"])
    require(verdicts == ["fail", "not_run"], f"exported check results {verdicts}")


def install(root, wheel, env):
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))
    command("install wheel", [
        venv / "bin/python", "-I", "-m", "pip", "--isolated",
        "--disable-pip-version-check", "install", "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]",
    ], root, env)
    return venv / "bin/rflow"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use PostgreSQL 16")
    parser.add_argument("--image", default="postgres:16.4", help="cached Docker image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    label = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-assets-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            work = root / "work"
            work.mkdir()
            if args.postgres:
                from postgres_preview import Journey

                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                journey = Journey(root, Path(docker).resolve())
                install(root, wheel, journey.env)
                with journey.server(args.image) as version:
                    label = f"PostgreSQL {version}"
                    check_story(Postgres(work, journey))
            else:
                env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root),
                       "LANG": "C.UTF-8"}
                check_story(Sqlite(work, install(root, wheel, env), env))
    except (
        AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"FAIL installed ordinary asset run ({label}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary asset run ({label}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
