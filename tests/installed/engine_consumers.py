"""Consumers on the execution engine (CAP-02), from an exact installed wheel.

    python3 -B tests/installed/engine_consumers.py WHEEL [--postgres]

A fresh venv installs only the wheel. One project, target ``shared`` on a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment, has two flows. ``landing`` records the partitioned asset
``raw:orders`` (static batches ``p1``, ``p2``, ``p3``) from a source
directory, one batch per run (``--partition``). ``load`` reads it through a
consumer port, ``batches=landing.unconsumed(versions="all")``, and merges
each batch into a destination SQLite database in one transaction that also
records the operation identity; nothing else is declared. Everything goes
through the installed ``rflow``:

1. ``rflow project apply`` registers the consumer ``load.apply.batches``
   before any run (``rflow consumers list``: nothing pending).
2. (W05) Batches ``p1`` and ``p3`` land and ``p2`` never does: the consumer's
   pending versions are exactly those two, by identity, and each landing run
   is kept by retention for reason ``unconsumed``.
3. (W09) With the destination failing, ``rflow run load`` fails with
   nothing applied: both batches stay pending (their applications ``void``,
   reason ``failed``) and retained, and a further landing run (a corrected
   ``p1``, W12) still lands and is pending too, in arrival order.
4. Repaired, ``rflow run load`` merges all three versions in one
   operation: ``rflow consumers show`` reports them ``confirmed`` with the
   changed-row count and the destination's own operation row carries the
   operation identity the applications record. Retention no longer keeps
   the landing runs for ``unconsumed``. A further ``rflow run load`` is
   skipped (``nothing_pending``) without running its body.
5. (W11, P26) A new version of ``p3`` with the rows the destination
   already holds: the load confirms it with ``changed_rows`` 0 and returns
   ``UNCHANGED``, so ``dest:orders`` gets no new materialization while the
   consumer's progress advances.
6. (W12, W26) ``rflow consumers skip`` records a newly landed ``p2``
   ``skipped`` (the gap) so it is no longer pending or kept;
   ``rflow consumers reprocess`` starts generation 2, in which every
   retained version is pending again, and the next load rebuilds the
   destination from them; unknown consumers are refused with
   ``CONSUMER_NOT_FOUND``.
"""

import argparse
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

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "consumers",
    "interpreters": "3.14",
    "summary": (
        "a consumer port (`ASSET.unconsumed()`) selects the pending versions of an asset by "
        "identity, keeps them pending through a failed load, confirms them with the load's "
        "success (including a no-op `UNCHANGED` load), and `rflow consumers skip` and "
        "`reprocess` record a gap and start a new generation, natively on SQLite and "
        "PostgreSQL through the installed `rflow`."
    ),
    "lanes": {
        "engine_consumers": (),
        "postgres-engine_consumers": ("--postgres",),
    },
}

SCHEMA = "rf_consumers"
DATABASE = "consumers"
CONSUMER = "load.apply.batches"
PROJECT = """\
version: 1
name: consumers
default-target: shared
targets:
  shared:
    backend: {backend}
"""
DECLARATION = 'landing = asset("raw:orders", partitions=static(["p1", "p2", "p3"], name="batches"))'
LANDING = f"""\
import json
from pathlib import Path

from rflow.local import asset, partition_keys, static, task

{DECLARATION}
SOURCE = Path({{source!r}})


@task(assets=["raw:orders"], record_assets=True)
def land():
    return {{{{"raw:orders": {{{{
        key: json.loads((SOURCE / f"{{{{key}}}}.json").read_text()) for key in partition_keys(landing)
    }}}}}}}}
"""
LOAD = f"""\
import sqlite3
from contextlib import closing
from pathlib import Path

from rflow.local import UNCHANGED, asset, static, task

{DECLARATION}
DEST = Path({{dest!r}})
FAIL = Path({{fail!r}})
RAN = Path({{ran!r}})


@task(assets=["dest:orders"], record_assets=True)
def apply(batches=landing.unconsumed(versions="all")):
    with RAN.open("a") as ran:
        ran.write(f"{{{{len(batches)}}}}\\n")
    with closing(sqlite3.connect(DEST)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, amount INTEGER)")
        db.execute("CREATE TABLE IF NOT EXISTS operations "
                   "(operation TEXT PRIMARY KEY, batches INTEGER, changed INTEGER)")
        changed = 0
        for batch in batches:
            for row in batch.value:
                changed += db.execute(
                    "INSERT INTO orders VALUES (?, ?) ON CONFLICT(id) DO UPDATE "
                    "SET amount = excluded.amount WHERE amount != excluded.amount",
                    (row["id"], row["amount"])).rowcount
        if FAIL.exists():
            raise RuntimeError("the destination refused the merge")
        db.execute("INSERT INTO operations VALUES (?, ?, ?)",
                   (batches.operation_id, len(batches), changed))
        rows = db.execute("SELECT id, amount FROM orders ORDER BY id").fetchall()
    batches.confirm(changed_rows=changed)
    return UNCHANGED if changed == 0 else [list(row) for row in rows]
"""

# The YAML form of the consumer port lowers to the same plan port.
YAML_DAG = """\
schema_version: 1
dag_id: load
assets:
  raw:orders: {partitions: {static: [p1, p2, p3]}}
producers:
  apply:
    callable: tasks.apply
    record_assets: [dest:orders]
    inputs:
      batches: {asset: raw:orders, unconsumed: true, versions: all}
"""
YAML_TASKS = "def apply(batches):\n    return 1\n"
PLAN_PORTS = """\
import json, sys
from rflow.local import plan
planned = plan(sys.argv[1], yaml=sys.argv[2] if len(sys.argv) > 2 else None)
print(json.dumps(planned["partitions"]["ports"]))
"""


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "consumers"
        self.project = self.root / "project"
        self.source = self.root / "source"
        self.dest = self.root / "dest.db"
        self.fail = self.root / "fail"
        self.ran = self.root / "ran"
        for path in (self.project / "flows", self.source):
            path.mkdir(parents=True)
        flows = self.project / "flows"
        (flows / "landing.py").write_text(LANDING.format(source=str(self.source)))
        (flows / "load.py").write_text(
            LOAD.format(dest=str(self.dest), fail=str(self.fail), ran=str(self.ran)))
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            backend = f"{{sqlite: {json.dumps(str(self.database))}}}"
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
        self.runs = 0

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def json(self, label, *args, code=0):
        return json.loads(self.command(label, *args, "--target", "shared", code=code))

    def apply(self):
        plan = self.root / "plan.json"
        self.command("plan", "project", "plan", "--out", plan, "--json")
        self.command("apply", "project", "apply", plan, "--json")

    def run(self, flow, *args, code=0):
        self.runs += 1
        run_id = f"{flow}-{self.runs}"
        self.command(f"run {run_id}", "run", flow, "--run-id", run_id, *args, "--target",
                     "shared", code=code)
        return run_id, self.json(f"inspect {run_id}", "deploy", "inspect", "--run-id", run_id)

    def land(self, key, rows):
        (self.source / f"{key}.json").write_text(json.dumps(rows))
        run_id, report = self.run("landing", "--partition", key)
        require(report["state"] == "succeeded", f"land: {report}")
        return run_id

    def load(self, code=0):
        return self.run("load", code=code)[1]

    def consumers(self, *args, code=0, error=None):
        stdout = self.command(f"consumers {' '.join(args)}", "consumers", *args, "--target",
                              "shared", code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def pending(self):
        return [(v["partition"], v["run"]) for v in self.consumers("pending", CONSUMER)["pending"]]

    def shown(self):
        return self.consumers("show", CONSUMER, "--limit", "100")

    def kept_unconsumed(self, run):
        report = self.json(f"retention {run}", "retention", "explain", run)
        text = json.dumps(report["runs"])
        return "unconsumed" in text

    def destination(self):
        with closing(sqlite3.connect(self.dest.as_uri() + "?mode=ro", uri=True)) as db:
            tables = {name for (name,) in db.execute("SELECT name FROM sqlite_master")}
            if not {"orders", "operations"} <= tables:
                return [], []
            return (db.execute("SELECT id, amount FROM orders ORDER BY id").fetchall(),
                    db.execute("SELECT operation, batches, changed FROM operations "
                               "ORDER BY rowid").fetchall())

    def bodies(self):
        return self.ran.read_text().split() if self.ran.exists() else []

    def materializations(self, asset):
        query = f"SELECT count(*) FROM materialization WHERE asset = '{asset}'"
        if self.postgres:
            out = self.journey.sql(DATABASE, f"SET search_path TO {SCHEMA}; {query}")
            return int(out.strip().splitlines()[-1])
        with closing(sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(query).fetchone()[0]


def run(case):
    # 1. The apply registers the consumer before any run.
    case.command("deploy init", "deploy", "init", "--target", "shared")
    case.apply()
    listed = case.consumers("list")["consumers"]
    require([(c["name"], c["asset"], c["task"], c["versions"], c["order"], c["limit"],
              c["generation"], c["pending"]) for c in listed]
            == [(CONSUMER, "raw:orders", "load.apply", "all", "arrival", 32, 1, 0)],
            f"list: {listed}")

    # The same port written in YAML plans the same consumer port.
    yaml_dir = case.root / "yaml"
    yaml_dir.mkdir()
    (yaml_dir / "dag.yaml").write_text(YAML_DAG)
    (yaml_dir / "tasks.py").write_text(YAML_TASKS)
    python = case.journey.flow.with_name("python")

    def ports(*args):
        return json.loads(case.journey.command("plan ports", [python, "-c", PLAN_PORTS, *args],
                                               cwd=yaml_dir))
    expected = {"apply": {"consumes": [
        {"parameter": "batches", "asset": "raw:orders", "versions": "all"}]}}
    require(ports(case.project / "flows/load.py") == expected,
            f"python port: {ports(case.project / 'flows/load.py')}")
    require(ports("tasks.py", "dag.yaml") == expected, f"yaml port: {ports('tasks.py', 'dag.yaml')}")

    # 2. W05: sparse batches p1 and p3, no p2.
    p1 = case.land("p1", [{"id": "a", "amount": 1}, {"id": "b", "amount": 2}])
    p3 = case.land("p3", [{"id": "c", "amount": 3}])
    require(case.pending() == [("p1", p1), ("p3", p3)], f"pending: {case.pending()}")
    require(case.kept_unconsumed(p1) and case.kept_unconsumed(p3), "landings not kept")

    # 3. W09: a failed load applies nothing and leaves both pending; a
    # corrected p1 still lands (W12) and is pending after them.
    case.fail.write_text("")
    failed = case.load(code=1)
    require(failed["tasks"]["apply"]["state"] == "failed", f"failed load: {failed}")
    require(not case.dest.exists() or case.destination() == ([], []), "a failed load applied")
    shown = case.shown()
    require(sorted((a["partition"], a["state"], a["reason"]) for a in shown["applications"])
            == [("p1", "void", "failed"), ("p3", "void", "failed")], f"void: {shown}")
    require(case.kept_unconsumed(p1), "a failed load released its batch")
    p1b = case.land("p1", [{"id": "a", "amount": 10}, {"id": "b", "amount": 2}])
    require(case.pending() == [("p1", p1), ("p3", p3), ("p1", p1b)],
            f"pending after correction: {case.pending()}")

    # 4. Repaired: one operation merges all three; then nothing is pending.
    case.fail.unlink()
    loaded = case.load()
    require(loaded["state"] == "succeeded", f"load: {loaded}")
    rows, operations = case.destination()
    require(rows == [("a", 10), ("b", 2), ("c", 3)], f"destination: {rows}")
    require(len(operations) == 1 and operations[0][1:] == (3, 4), f"operations: {operations}")
    shown = case.shown()
    confirmed = [a for a in shown["applications"] if a["state"] == "confirmed"]
    require(len(confirmed) == 3 and {a["operation"] for a in confirmed} == {operations[0][0]}
            and {a["changed_rows"] for a in confirmed} == {4}, f"confirmed: {shown}")
    require(case.pending() == [] and shown["consumer"]["confirmed"] == 3, f"show: {shown}")
    require(not case.kept_unconsumed(p1) and not case.kept_unconsumed(p1b),
            "a consumed landing is still kept for unconsumed")
    before = case.bodies()
    skipped = case.load()
    task = skipped["tasks"]["apply"]
    require(task["state"] == "skipped" and "nothing_pending" in json.dumps(task),
            f"nothing pending: {skipped}")
    require(case.bodies() == before, "a load with nothing pending ran its body")

    # 5. W11, P26: a no-op load confirms with zero changed rows and no new
    # target materialization.
    targets = case.materializations("dest:orders")
    p3b = case.land("p3", [{"id": "c", "amount": 3}])
    noop = case.load()
    require(noop["state"] == "succeeded", f"no-op load: {noop}")
    require(case.materializations("dest:orders") == targets, "a no-op load materialized")
    rows, operations = case.destination()
    require(rows == [("a", 10), ("b", 2), ("c", 3)] and operations[-1][1:] == (1, 0),
            f"no-op destination: {rows} {operations}")
    shown = case.shown()
    latest = [a for a in shown["applications"] if a["run"] and a["commit"]
              and a["state"] == "confirmed" and a["changed_rows"] == 0]
    require(len(latest) == 1 and latest[0]["partition"] == "p3", f"no-op confirmed: {shown}")
    require(case.pending() == [] and not case.kept_unconsumed(p3b), "no-op left it pending")

    # 6. Skip records a gap; reprocess starts generation 2 and rebuilds.
    p2 = case.land("p2", [{"id": "d", "amount": 4}])
    require(case.pending() == [("p2", p2)] and case.kept_unconsumed(p2), "p2 not pending")
    gap = case.consumers("skip", CONSUMER)
    require([(a["partition"], a["state"], a["reason"]) for a in gap["skipped"]]
            == [("p2", "skipped", "operator")] and gap["pending"] == 0, f"skip: {gap}")
    require(case.pending() == [] and not case.kept_unconsumed(p2), "a skipped version stays")
    again = case.consumers("reprocess", CONSUMER)
    require(again["consumer"]["generation"] == 2, f"reprocess: {again}")
    require(case.pending() == [("p1", p1), ("p3", p3), ("p1", p1b), ("p3", p3b), ("p2", p2)],
            f"generation 2: {case.pending()}")
    case.dest.unlink()
    rebuilt = case.load()
    require(rebuilt["state"] == "succeeded", f"rebuild: {rebuilt}")
    rows, operations = case.destination()
    require(rows == [("a", 10), ("b", 2), ("c", 3), ("d", 4)] and operations[0][1] == 5,
            f"rebuilt: {rows} {operations}")
    require(case.consumers("show", CONSUMER)["consumer"]["confirmed"] == 5, "generation 2")
    for verb in ("show", "pending", "reprocess", "skip"):
        case.consumers(verb, "absent.task.port", code=2, error="CONSUMER_NOT_FOUND")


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
        with tempfile.TemporaryDirectory(prefix="rf-consumers-") as temp:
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
        print(f"FAIL installed engine consumers ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine consumers ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
