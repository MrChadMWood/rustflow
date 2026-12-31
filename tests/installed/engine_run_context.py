"""The run context, read in a task body, from an exact installed wheel.

    python3 -B tests/installed/engine_run_context.py WHEEL [--postgres]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, a
project flow ``sales.orders`` is planned and applied with ``rflow project
plan/apply``. Its task ``report`` returns what ``rflow.local.run_context()``
gives it; ``plain`` never calls it and declares nothing more. The journey
checks that:

1. ``rflow deploy submit --flow sales.orders --run-id manual-1 --param
   day=2026-12-25 --param region=eu=west`` stores the run's context
   ``{"params": {...}}`` (canonical JSON in ``run.context``), and the
   submit reply, ``deploy inspect`` and ``rflow runs list`` show it; a run
   submitted without ``--param`` shows ``context: null``;
2. the same run id with the same parameters replays; with other parameters
   or none it is refused (``DEPLOY_RUN_CONFLICT``), and an oversized
   parameter is refused with ``RUN_CONTEXT_TOO_LARGE``, the run rows
   unchanged in both cases;
3. after ``rflow worker`` the body of ``report`` read exactly the stored
   context in the run with one (its ``params``, an absent field as
   ``None``) and an empty one in the run without, each beside its run id,
   flow ``sales.orders``, task and attempt ``1``; ``plain`` succeeded in
   both;
4. ``rflow run --target dev sales.orders --run-id target-1 --param
   day=2026-12-26`` starts the run with that context and its body reads it;
5. on the project target (``--target dev``, from the project directory or
   with ``--project DIR``): ``rflow runs list --newest`` lists the runs newest
   first by creation time, each with its state, ``--state`` and ``--flow``
   compose with it and its pages follow ``next``; ``rflow deploy submit
   --target dev`` submits a run that lists as ``active``; ``rflow
   inspect-materialization`` reads the target's deployment; ``rflow inspect
   --run-id`` (also with ``--attempts``), ``rflow explain``, ``rflow catalog
   openlineage-engine`` and ``export-engine``, ``rflow history
   export-engine`` and ``rflow lineage emit`` read it, ``rflow inspect``
   without ``--run-id`` names its several runs (``ENGINE_RUN_REQUIRED``),
   and ``rflow cancel`` cancels one task of ``target-2`` and then the whole
   run; and ``--target`` together with ``--db``, ``--postgres``,
   ``--backend`` or ``--profile``, or ``--project`` without ``--target``,
   is a usage error (exit 2) that writes nothing.
"""

import argparse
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

SCHEMA = "flow_native_v2"
DATABASE = "context"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
"""
FLOW = """\
from rflow.local import run_context, task


@task
def report():
    context = run_context()
    return {"context": context.as_dict(),
            "day": None if context.params is None else context.params["day"],
            "automation": context.automation,
            "identity": [context.run, context.flow, context.task, context.attempt]}


@task
def plain():
    return 7
"""
MANUAL = {"params": {"day": "2026-12-25", "region": "eu=west"}}


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "context"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        self.empty.mkdir(parents=True)
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
            self.env = journey.flow_env(DATABASE)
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

    def runs(self):
        return self.rows("SELECT run, parameters, context FROM @run ORDER BY run")

    def apply(self):
        path = self.project / "flows" / "sales" / "orders.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(FLOW)
        (self.project / "rflow_project.yml").write_text(self.base)
        out = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", out, "--json", cwd=self.project)
        self.command("project apply", "project", "apply", out, "--json", cwd=self.project)

    def submit(self, run_id, *params, code=0, error=None):
        args = [arg for param in params for arg in ("--param", param)]
        out = self.command(f"submit {run_id}", "deploy", "submit", "--flow", "sales.orders",
                           "--run-id", run_id, *args, "--profile", self.profile,
                           code=code, error=error)
        return json.loads(out) if code == 0 else None

    def inspect(self, run_id):
        return json.loads(self.command(f"inspect {run_id}", "deploy", "inspect", "--run-id",
                                       run_id, "--profile", self.profile))


def steps(case):
    case.apply()

    # 1: the context is stored and shown.
    submitted = case.submit("manual-1", "day=2026-12-25", "region=eu=west")
    require(submitted["context"] == MANUAL, f"submit reply: {submitted}")
    plain = case.submit("plain-1")
    require(plain["context"] is None, f"plain reply: {plain}")
    stored = dict((run, (parameters, context)) for run, parameters, context in case.runs())
    require(stored["manual-1"][1] == json.dumps(MANUAL, sort_keys=True, separators=(",", ":")),
            f"stored context: {stored}")
    require(stored["plain-1"][1] == "", f"a context for a plain run: {stored}")
    require(stored["manual-1"][0] != stored["plain-1"][0], "one parameters digest for both")
    require(case.inspect("manual-1")["context"] == MANUAL, "inspect context")
    listed = json.loads(case.command("runs list", "runs", "list", *case.store))
    require({row["run"]: row["context"] for row in listed["runs"]}
            == {"manual-1": MANUAL, "plain-1": None}, f"runs list: {listed}")

    # 2: replay, conflict and the size bound, the rows unchanged.
    before = case.runs()
    case.submit("manual-1", "region=eu=west", "day=2026-12-25")
    case.submit("manual-1", "day=2026-12-26", code=2, error="DEPLOY_RUN_CONFLICT")
    case.submit("manual-1", code=2, error="DEPLOY_RUN_CONFLICT")
    case.submit("big-1", "day=" + "x" * 4096, code=2, error="RUN_CONTEXT_TOO_LARGE")
    require(case.runs() == before, f"a refused submission wrote: {case.runs()}")

    # 3: the bodies read the context.
    out = case.command("worker", "worker", "--profile", case.profile, "--idle-exit", "1")
    events = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    exited = next(e for e in events if e.get("event") == "exited")
    require(exited["succeeded"] == 4 and exited["failed"] == 0, f"worker: {exited}")
    manual = case.inspect("manual-1")
    require(manual["state"] == "succeeded", f"manual-1: {manual['state']}")
    require(manual["tasks"]["report"]["value"]
            == {"context": MANUAL, "day": "2026-12-25", "automation": None,
                "identity": ["manual-1", "sales.orders", "report", 1]},
            f"manual-1 body: {manual['tasks']['report']}")
    require(manual["tasks"]["plain"]["value"] == 7, f"plain task: {manual['tasks']['plain']}")
    bare = case.inspect("plain-1")
    # A run without a context still knows its run, flow, task and attempt.
    require(bare["tasks"]["report"]["value"]
            == {"context": {}, "day": None, "automation": None,
                "identity": ["plain-1", "sales.orders", "report", 1]},
            f"plain-1 body: {bare['tasks']['report']}")

    # 4: the single scheduled-job command passes parameters too.
    case.command("run --target", "run", "--target", "dev", "sales.orders", "--run-id",
                 "target-1", "--param", "day=2026-12-26", cwd=case.project)
    target = case.inspect("target-1")
    want = {"params": {"day": "2026-12-26"}}
    require(target["context"] == want and target["state"] == "succeeded", f"target-1: {target}")
    require(target["tasks"]["report"]["value"]
            == {"context": want, "day": "2026-12-26", "automation": None,
                "identity": ["target-1", "sales.orders", "report", 1]},
            f"target-1 body: {target['tasks']['report']}")

    # 5: the listing and read commands on the project target.
    on_target = ("--target", "dev", "--project", case.project)

    def listed(*args, cwd=None):
        out = json.loads(case.command("runs list on the target", "runs", "list", *args,
                                      cwd=cwd))
        return [(row["run"], row["state"], row["flow"]) for row in out["runs"]], out["next"]

    newest, _ = listed("--target", "dev", "--newest", cwd=case.project)
    require(newest == [("target-1", "succeeded", "sales.orders"),
                       ("plain-1", "succeeded", "sales.orders"),
                       ("manual-1", "succeeded", "sales.orders")],
            f"runs list --newest: {newest}")
    keyed, _ = listed(*on_target)
    require([run for run, _, _ in keyed] == ["manual-1", "plain-1", "target-1"],
            f"runs list in key order: {keyed}")
    pages, after = [], []
    while True:
        page, following = listed(*on_target, "--newest", "--state", "succeeded",
                                 "--flow", "sales.orders", "--limit", "2", *after)
        pages.append([run for run, _, _ in page])
        if following is None:
            break
        after = ["--after", following]
    require(pages == [["target-1", "plain-1"], ["manual-1"]], f"newest pages: {pages}")
    case.command("deploy submit --target", "deploy", "submit", "--flow", "sales.orders",
                 "--run-id", "target-2", *on_target)
    active, _ = listed(*on_target, "--state", "active", "--newest")
    require(active == [("target-2", "active", "sales.orders")], f"--state active: {active}")
    require(listed(*on_target, "--state", "failed")[0] == [], "no failed run")
    shown = case.command("inspect-materialization on the target", "inspect-materialization",
                         "sales:none", *on_target, code=1)
    require(json.loads(shown) == {"version": 1, "route": "engine", "asset": "sales:none",
                                  "materialization": None}, f"materialization: {shown}")
    backend = "postgres" if case.postgres else "sqlite"
    shown = json.loads(case.command("inspect --run-id --target", "inspect", "--run-id",
                                    "target-1", "--target", "dev", cwd=case.project))
    require((shown["run"], shown["state"]) == ("target-1", "succeeded"), f"inspect: {shown}")
    history = json.loads(case.command("inspect --attempts --target", "inspect", "--run-id",
                                      "target-1", "--attempts", *on_target))
    require((history["schema"], history["backend"], history["run"]["id"])
            == ("rustflow.engine-inspect/1", backend, "target-1"), f"attempts: {history}")
    require(all(i["attempts"] for i in history["invocations"]), f"attempts: {history}")
    case.command("inspect --target with several runs", "inspect", *on_target, code=2,
                 error="ENGINE_RUN_REQUIRED")
    explained = json.loads(case.command("explain --target", "explain", "--run-id", "target-2",
                                        "--task", "report", *on_target))
    require((explained["run"], explained["task"], explained["state"])
            == ("target-2", "report", "ready"), f"explain: {explained}")
    lineage = json.loads(case.command("openlineage-engine --target", "catalog",
                                      "openlineage-engine", "--run-id", "target-1", *on_target))
    require(lineage["schema"] == "rustflow.openlineage-export/1" and lineage["events"],
            f"openlineage-engine: {lineage}")
    published = case.root / "catalog"
    published.mkdir(mode=0o700)
    case.command("catalog export-engine --target", "catalog", "export-engine", published,
                 *on_target)
    require((published / "catalog-v1.json").is_file(), f"catalog: {list(published.iterdir())}")
    archive = case.root / "archive"
    exported = json.loads(case.command("history export-engine --target", "history",
                                       "export-engine", archive, *on_target))
    require(exported["schema"] == "rustflow.engine-history-export/1", f"history: {exported}")
    emitted = case.root / "lineage"
    case.command("lineage emit --target", "lineage", "emit", "--to", emitted, *on_target)
    require(any(emitted.iterdir()), "lineage emit wrote nothing")
    cancelled = json.loads(case.command("cancel TASK --target", "cancel", "report", "--run-id",
                                        "target-2", *on_target))
    require((cancelled["run"], cancelled["found"]) == ("target-2", True), f"cancel: {cancelled}")
    cancelled = json.loads(case.command("cancel --run-id --target", "cancel", "--run-id",
                                        "target-2", "--target", "dev", cwd=case.project))
    require((cancelled["run"], cancelled["found"]) == ("target-2", True), f"cancel: {cancelled}")
    shown = json.loads(case.command("inspect cancelled", "inspect", "--run-id", "target-2",
                                    *on_target))
    require(shown["state"] == "cancelled", f"target-2 after cancel: {shown['state']}")
    before = case.runs()
    project = ("--project", case.project)
    for label, args in (
        ("inspect --target --db", ("inspect", "--run-id", "target-1", *on_target, *case.store)),
        ("inspect --attempts --project", ("inspect", "--run-id", "target-1", "--attempts",
                                          *case.store, *project)),
        ("explain --target --db", ("explain", "--run-id", "target-2", "--task", "report",
                                   *on_target, *case.store)),
        ("openlineage-engine --target --db", ("catalog", "openlineage-engine", *on_target,
                                              *case.store)),
        ("export-engine --project", ("catalog", "export-engine", published, *case.store,
                                     *project)),
        ("history export-engine --target --db", ("history", "export-engine", archive,
                                                 *on_target, *case.store)),
        ("lineage emit --project", ("lineage", "emit", "--to", emitted, *case.store, *project)),
        ("cancel --target --profile", ("cancel", "--run-id", "target-1", *on_target,
                                       "--profile", case.profile)),
        ("cancel --target --backend", ("cancel", "report", "--run-id", "target-1",
                                       *on_target, "--backend", "sales")),
        ("cancel --run --project", ("cancel", "--run", *case.store, *project)),
        ("runs list --target --db", ("runs", "list", *on_target, *case.store)),
        ("inspect-materialization --target --db",
         ("inspect-materialization", "sales:none", *on_target, *case.store)),
        ("deploy submit --target --profile",
         ("deploy", "submit", "--flow", "sales.orders", "--run-id", "target-3", *on_target,
          "--profile", case.profile)),
    ):
        case.command(label, *args, code=2)
    require(case.runs() == before, f"a refused command wrote: {case.runs()}")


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
        with tempfile.TemporaryDirectory(prefix="rf-context-") as temp:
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
                steps(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed run context ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed run context ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
