"""Verify linked engine reruns using an exact installed SQLite wheel."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import (
    FIXTURES,
    NO_VALUE,
    ROOT,
    command,
    db_snapshot,
    require,
)
from ordinary_resume import lose_runner

TRANSITIVE = b"""


@task(inputs={"c": "C"})
def E(c):
    record("E")
    return c + 1
"""

BRANCHES = b"""


@task(inputs={"b": "B"})
def Extra(b):
    record("Extra")
    return b + 3


@task(inputs={"c": "C", "d": "D"}, after=["Extra"])
def E(c, d):
    record("E")
    return c + d


@task(after=["B"])
def Sibling():
    record("Sibling")
    return 45


@task(after=["E"])
def Tail():
    record("Tail")
    return 46


@task(after=["Gate"])
def Kept():
    record("Kept")
    return 47
"""

SUCCESSFUL_CHAIN = b'''\
"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task
def A():
    record("A")
    return int(Path("a-value").read_text())


@task(inputs={"a": "A"})
def B(a):
    record("B")
    return a + int(Path("b-offset").read_text())


@task(inputs={"b": "B"})
def C(b):
    record("C")
    return b + 1


@task
def D():
    record("D")
    return -9
'''

IMPORT_PROBE = """\
import sys


def observe(event, args):
    if event == "exec" and SENTINEL in args[0].co_consts:
        with open("source-imports", "ab") as imports:
            imports.write(b"imported\\n")


SENTINEL = "Installed selected-rerun fixture: import probe 86d71120."
sys.addaudithook(observe)
"""

YAML_PYTHON = b'''\
"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path
from time import monotonic, sleep


def record(name):
    with Path(f"{name}.effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


def A():
    record("A")
    return 99 if Path("ready").exists() else False


def B(a):
    record("B")
    assert a is False
    if not Path("ready").exists():
        raise ValueError("deliberate fixture failure")
    return 41


def C(b):
    record("C")
    assert type(b) is int and b == 41
    if Path("lose-c").exists():
        Path("yaml_runner_gate.effect").write_bytes(b"once\\n")
        deadline = monotonic() + 20
        while not Path("release").exists():
            if monotonic() >= deadline:
                raise RuntimeError("linked runner-loss barrier timed out")
            sleep(0.01)
        Path("late_return.effect").write_bytes(b"once\\n")
    return b + 1


def D(b):
    record("D")
    assert type(b) is int and b == 41
    return b + 2'''.replace(b"\n", b"\r\n")

YAML_DAG = b"""\
schema_version: 1
dag_id: linked
producers:
  A:
    callable: tasks.A
  B:
    callable: tasks.B
    inputs:
      a: {task: A, output: result}
  C:
    callable: tasks.C
    inputs:
      b: {task: B, output: result}
  D:
    callable: tasks.D
    inputs:
      b: {task: B, output: result}
""".replace(b"\n", b"\r\n")

def install(root, wheel, env):
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    bin_dir = venv / "bin"
    env["PATH"] = os.pathsep.join((str(bin_dir), os.defpath))
    python = bin_dir / "python"
    command(
        "install wheel",
        [
            python,
            "-I",
            "-m",
            "pip",
            "--isolated",
            "--disable-pip-version-check",
            "install",
            "--no-index",
            wheel,
        ],
        root,
        env,
    )
    # Ordinary DAGs admit no arbitrary module-level expressions. Observe their
    # actual module execution, not compilation, even in env-cleared workers.
    site = Path(
        command(
            "locate private site-packages",
            [
                python,
                "-I",
                "-c",
                "import sysconfig; print(sysconfig.get_path('purelib'))",
            ],
            root,
            env,
        ).strip()
    )
    require(site.is_relative_to(venv), "probe must stay within the private venv")
    (site / "_rerun_import_probe.py").write_text(IMPORT_PROBE, encoding="utf-8")
    (site / "_rerun_import_probe.pth").write_text(
        "import _rerun_import_probe\n", encoding="utf-8"
    )
    return bin_dir / "flow", python


def facts(db):
    # Public original inspect omits native identities. Read the exact persisted
    # parent receipts as an oracle; never manufacture claims or other records.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        namespace, incarnation = con.execute(
            "SELECT namespace, incarnation FROM deployment"
        ).fetchone()
        [(run, revision)] = con.execute("SELECT DISTINCT run, revision FROM invocation")
        receipts = {
            name: {"commit": commit, "outcome": outcome}
            for name, commit, outcome in con.execute(
                "SELECT task, commit_id, digest FROM accepted WHERE succeeded = 1"
            )
        }
    return {"namespace": namespace, "incarnation": incarnation}, run, revision, receipts


def check_effects(cwd, expected):
    actual = {path.stem: path.read_text() for path in cwd.glob("*.effect")}
    require(
        actual == {name: (name + "\n") * n for name, n in expected.items()},
        f"unexpected task effects: {actual}",
    )


def check_plan(dry, identity, revision, selected, reused):
    require(
        dry.keys() == {"version", "rerun"}
        and type(dry["version"]) is int
        and dry["version"] == 1,
        "wrong dry-run envelope",
    )
    lineage = dry["rerun"]
    require(
        isinstance(lineage.get("revision"), str)
        and lineage["revision"]
        and lineage["revision"] != revision,
        "dry-run did not propose a new revision",
    )
    require(
        lineage
        == {
            "parent": identity,
            "parent_revision": revision,
            "revision": lineage["revision"],
            "selected": selected,
            "reused": reused,
        },
        f"unexpected selection or exact receipt set: {lineage}",
    )
    return lineage




# Execution-engine linked reruns. A plain plan runs on the execution engine;
# `flow rerun SOURCE --parent RUN` reruns selected tasks of a run as a new
# linked run in the same deployment: the selection and its closures
# re-execute, every other unchanged task whose parent outcome is a retained
# success is bound to that exact receipt, the rest is skipped.

ENGINE_SDK = """\
import json
import sys

from flow_sdk import local

source, parent, destination, backend, *selection = sys.argv[1:]
options = {"postgres": True} if backend == "--postgres" else {"db": backend}
if destination == "--dry-run":
    options["dry_run"] = True
else:
    options["run_id"] = destination
for flag, keyword in (("--downstream", "include_downstream"), ("--upstream", "include_upstream")):
    if flag in selection:
        options[keyword] = True
for item in selection:
    if item.startswith("--yaml="):
        options["yaml"] = item.removeprefix("--yaml=")
tasks = [item for item in selection if not item.startswith("--")]
try:
    report = local.rerun(source, tasks=tasks, parent=parent, workers=2, **options)
except local.LocalRunIncomplete as error:
    print(json.dumps(error.report))
    sys.exit(1)
except local.LocalCommandError as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""

PARENT = "parent"


class EngineStore:
    """One execution-engine deployment: a SQLite file or a PostgreSQL database."""

    def __init__(self, cwd, env, *, postgres=None, name=None, path=None, create=True):
        self.cwd = cwd
        self.postgres = postgres
        if postgres:
            self.db = name
            if create:
                postgres.sql("postgres", f"CREATE DATABASE {name}")
            self.env = postgres.flow_env(name)
            self.storage = ["--postgres"]
        else:
            self.db = path or cwd / "engine.sqlite"
            self.env = env
            self.storage = ["--db", self.db]

    def invoke(self, label, argv, *, code=0, error=None, cwd=None):
        if self.postgres:
            return self.postgres.command(
                label, argv, cwd=cwd or self.cwd, env=self.env, code=code, error=error
            )
        return command(label, argv, cwd or self.cwd, self.env, code=code, error=error)

    def snapshot(self):
        if self.postgres:
            return self.postgres.snapshot(self.db)
        if not self.db.exists():
            return tuple(self.cwd.glob(f"{self.db.name}*"))
        return db_snapshot(self.db, ignore_empty_wal=True)

    def rows(self, columns, table, where="", *args):
        """Rows of one engine table, read without writing."""
        if self.postgres:
            for arg in args:
                where = where.replace("?", "'" + arg.replace("'", "''") + "'", 1)
            query = (
                f"SELECT json_build_array({columns}) FROM flow_native_v2.{table}"
                + (f" WHERE {where}" if where else "")
            )
            return [tuple(json.loads(line)) for line in self.postgres.sql(self.db, query).splitlines()]
        query = f"SELECT {columns} FROM {table}" + (f" WHERE {where}" if where else "")
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as con:
            return con.execute(query, args).fetchall()

    def facts(self, run):
        """The deployment identity, the run's revision, its accepted
        successes and its bindings, read from the engine's own rows."""
        [(namespace, incarnation)] = self.rows("namespace, incarnation", "deployment")
        [(revision,)] = self.rows("revision", "run", "run = ?", run)
        receipts = {
            task: {"commit": commit, "outcome": outcome}
            for task, commit, outcome in self.rows(
                "task, commit_id, outcome", "acceptance",
                "run = ? AND status = 'succeeded'", run,
            )
        }
        bindings = {
            task: {"source_run": source, "commit": commit}
            for task, source, commit in self.rows(
                "task, source_run, commit_id", "binding", "run = ?", run
            )
        }
        identity = {"namespace": namespace, "incarnation": incarnation}
        return identity, revision, receipts, bindings


def engine_rerun(flow, source, store, *seeds, flags=(), parent=PARENT, yaml=None):
    return [
        flow, "rerun", source, *(["--yaml", yaml] if yaml else []), *store.storage,
        "--parent", parent, *(part for seed in seeds for part in ("--from", seed)), *flags,
    ]


def engine_sdk(python, source, store, destination, *seeds, flags=(), parent=PARENT,
               yaml=None):
    backend = "--postgres" if store.postgres else str(store.db)
    return [
        python, "-I", "-c", ENGINE_SDK, source, parent, destination, backend, *seeds,
        *flags, *([f"--yaml={yaml}"] if yaml else []),
    ]


def check_decision(reply, revision, receipts, actions, *, parent=PARENT, dry_run=True):
    """The engine's decision for each task: `actions` maps a task to its
    (action, reason); every bound task names the parent's exact receipt."""
    require(
        reply.get("version") == 1 and reply.get("route") == "engine"
        and reply.get("dry_run") is dry_run,
        "wrong linked rerun envelope",
    )
    decision = reply["decision"]
    require(
        decision["parent"] == parent and decision["parent_revision"] == revision,
        "decision names another parent",
    )
    actual = {row["task"]: (row["action"], row["reason"]) for row in decision["tasks"]}
    require(actual == actions, f"unexpected linked decision: {actual}")
    for row in decision["tasks"]:
        if row["action"] == "bind":
            require(
                row.get("source_run") == parent
                and row.get("commit") == receipts[row["task"]]["commit"],
                f"{row['task']}: not bound to the parent's exact receipt",
            )
        else:
            require(row.keys() == {"task", "action", "reason"}, "unbound task names a receipt")
    counts = {action: 0 for action in ("run", "bind", "skip")}
    for action, _ in actual.values():
        counts[action] += 1
    require(decision["counts"] == counts, "decision counts disagree with its tasks")
    return decision


def check_engine_run(report, expected):
    """Exact engine states and values; `expected` maps a task to an engine
    state and an accepted value or NO_VALUE."""
    require(
        report.get("route") == "engine" and report["tasks"].keys() == expected.keys(),
        "unexpected engine report tasks",
    )
    for name, (state, value) in expected.items():
        row = report["tasks"][name]
        require(row["state"] == state, f"{name}: expected {state}, got {row}")
        if value is NO_VALUE:
            require("value" not in row, f"{name}: unexpected value")
        else:
            require(
                type(row.get("value")) is type(value) and row["value"] == value,
                f"{name}: wrong value or scalar type",
            )
    return report


def check_linked_facts(store, run, identity, revision, receipts, ran, bound, *, parent=PARENT):
    """The linked run is in the parent's deployment: it accepted exactly the
    re-executed tasks and bound exactly the reused receipts."""
    linked_identity, linked_revision, accepted, bindings = store.facts(run)
    require(linked_identity == identity, "linked run changed the deployment identity")
    require(accepted.keys() == set(ran), f"linked run accepted {sorted(accepted)}")
    require(
        bindings == {
            task: {"source_run": parent, "commit": receipts[task]["commit"]} for task in bound
        },
        f"linked run bound {bindings}",
    )
    return linked_revision, accepted


def check_engine_selection(root, flow, python, env, name, value, *, sdk=False,
                           transitive=False, postgres=None):
    cwd = root / f"engine-{name}"
    cwd.mkdir()
    store = EngineStore(cwd, env, postgres=postgres, name=f"engine_{name}")
    source = cwd / "dag.py"
    exact = (FIXTURES / "rerun.py").read_bytes() + (TRANSITIVE if transitive else b"")
    source.write_bytes(exact)
    (cwd / "value.json").write_text(json.dumps(value), encoding="utf-8")
    imports = cwd / "source-imports"
    selected = ["B", "C", "E"] if transitive else ["B", "C"]
    bound = ["A", "D", "Gate"]

    original = store.invoke(
        "original failure",
        [flow, "run", source, *store.storage, "--workers", "2", "--run-id", PARENT],
        code=1,
    )
    parent_report = check_engine_run(
        json.loads(original),
        {
            "A": ("succeeded", value),
            "B": ("failed", NO_VALUE),
            "D": ("succeeded", -9),
            "Gate": ("succeeded", 17),
            **dict.fromkeys(selected[1:], ("upstream_failed", NO_VALUE)),
        },
    )
    initial_effects = dict.fromkeys(("A", "B", "D", "Gate"), 1)
    check_effects(cwd, initial_effects)
    initial_imports = imports.read_bytes()
    require(initial_imports, "module import probe did not observe original execution")
    retained = store.snapshot()
    identity, revision, receipts, bindings = store.facts(PARENT)
    require(receipts.keys() == set(bound) and not bindings, "expected three accepted successes")
    (cwd / "ready").touch()

    def cli(*seeds, flags=()):
        return engine_rerun(flow, source, store, *seeds, flags=flags)

    # Run every refusal with the fixture repaired: accidental dispatch is observable.
    store.invoke(
        "omitted failed prerequisite", [*cli(*selected[1:]), "--run-id", "rerun"],
        code=2, error="RERUN_MISSING_PREREQUISITE",
    )
    store.invoke(
        "unknown task", [*cli("Nope"), "--dry-run"], code=2, error="RERUN_UNKNOWN_TASK"
    )
    store.invoke(
        "unknown parent",
        [*engine_rerun(flow, source, store, "B", parent="missing"), "--dry-run"],
        code=2, error="RERUN_UNKNOWN_PARENT",
    )
    store.invoke("parent is not a new run", [*cli(*selected), "--run-id", PARENT], code=2)
    # A module byte outside every task function is shared by all tasks: the
    # edited source re-executes every task, so nothing is bound.
    source.write_bytes(exact + b"\n# same declarations, different bytes\n")
    drift = json.loads(store.invoke("module edit dry-run", [*cli(*selected), "--dry-run"]))
    check_decision(drift, revision, receipts, {
        **{task: ("run", "selected") for task in selected},
        **{task: ("run", "changed") for task in bound},
    })
    source.write_bytes(exact)

    dry = json.loads(store.invoke("CLI dry-run", [*cli(*selected), "--dry-run"]))
    check_decision(dry, revision, receipts, {
        **{task: ("run", "selected") for task in selected},
        **{task: ("bind", "reused") for task in bound},
    })
    require(
        json.loads(store.invoke(
            "SDK dry-run", engine_sdk(python, source, store, "--dry-run", *selected)
        )) == dry,
        "CLI and SDK dry-run disagree",
    )
    require(
        imports.read_bytes() == initial_imports, "refusal or dry-run imported source"
    )
    require(store.snapshot() == retained, "refusal or dry-run wrote to the deployment")
    check_effects(cwd, initial_effects)

    argv = (
        engine_sdk(python, source, store, "rerun", *selected)
        if sdk
        else [*cli(*selected), "--run-id", "rerun", "--slots", "1"]
    )
    executed = json.loads(store.invoke("selected execution", argv))
    require(
        executed["decision"] == dry["decision"] and executed["replayed"] is False,
        "execution disagreed with the dry-run decision",
    )
    linked = check_engine_run(executed["report"], {
        **{task: ("succeeded", 41 + i) for i, task in enumerate(selected)},
        **{task: ("succeeded", parent_report["tasks"][task]["value"]) for task in bound},
    })
    require(
        all(linked["tasks"][task]["attempts"] == 0 for task in bound),
        "a bound task was dispatched",
    )
    expected_effects = {**initial_effects, **dict.fromkeys(selected, 1), "B": 2}
    check_effects(cwd, expected_effects)
    linked_revision, _ = check_linked_facts(
        store, "rerun", identity, revision, receipts, selected, bound
    )
    require(linked_revision == revision, "the same source changed the plan revision")
    durable = store.snapshot()

    executed_imports = imports.read_bytes()
    # The same run id replays the recorded linked run; the settled linked
    # run has nothing to resume. Neither executes or writes.
    replay = json.loads(store.invoke(
        "linked replay", [*cli(*selected), "--run-id", "rerun", "--slots", "1"]
    ))
    require(
        replay["replayed"] is True and replay["decision"] == executed["decision"]
        and replay["report"] == executed["report"],
        "linked replay differs from the execution",
    )
    resumed = json.loads(store.invoke(
        "linked continuation has no work",
        [flow, "resume", source, *store.storage, "--run-id", "rerun"],
    ))
    require(resumed == executed["report"], "settled linked resume changed the report")
    # A linked run is a parent like any other run: its own and its bound
    # receipts are reused by a further rerun.
    chained = json.loads(store.invoke(
        "chained dry-run",
        [*engine_rerun(flow, source, store, selected[-1], parent="rerun"), "--dry-run"],
    ))
    require(
        {row["task"]: row["action"] for row in chained["decision"]["tasks"]}
        == {**dict.fromkeys(bound + selected[:-1], "bind"), selected[-1]: "run"},
        "chained rerun did not reuse the linked run",
    )
    require(store.snapshot() == durable, "replay, resume or chained dry-run wrote state")
    require(
        imports.read_bytes() == executed_imports,
        "settled linked commands imported source",
    )

    source.unlink()
    if postgres:
        # Enforce read-only mode on new connections, as in postgres_preview.
        postgres.sql(
            "postgres", f"ALTER DATABASE {store.db} SET default_transaction_read_only = on"
        )
        require(
            postgres.sql(store.db, "SHOW transaction_read_only").strip() == "on",
            "read-only inspection precondition not met",
        )
    for run, expected in ((PARENT, parent_report), ("rerun", executed["report"])):
        actual = store.invoke(
            "source-free inspect",
            [flow, "inspect", *store.storage, "--run-id", run],
            cwd=root,
        )
        require(
            json.loads(actual) == expected,
            f"source-free inspect changed the report for {run}",
        )
    require(store.snapshot() == durable, "inspect wrote to the deployment")
    check_effects(cwd, expected_effects)


def check_engine_accepted_success(root, flow, env):
    cwd = root / "engine-accepted-success"
    cwd.mkdir()
    store = EngineStore(cwd, env)
    source = cwd / "dag.py"
    source.write_bytes((FIXTURES / "rerun.py").read_bytes())
    (cwd / "value.json").write_text("false", encoding="utf-8")
    store.invoke(
        "seed original", [flow, "run", source, *store.storage, "--run-id", PARENT], code=1
    )
    identity, revision, receipts, _ = store.facts(PARENT)
    (cwd / "ready").touch()
    reran = json.loads(store.invoke(
        "rerun accepted A without implicit descendants",
        [*engine_rerun(flow, source, store, "A"), "--run-id", "rerun"],
    ))
    # B failed in the parent and is not selected: it is skipped, not rerun.
    check_decision(reran, revision, receipts, {
        "A": ("run", "selected"),
        "B": ("skip", "not_selected"),
        "C": ("skip", "not_selected"),
        "D": ("bind", "reused"),
        "Gate": ("bind", "reused"),
    }, dry_run=False)
    check_engine_run(reran["report"], {
        "A": ("succeeded", -11),
        "B": ("skipped", NO_VALUE),
        "C": ("skipped", NO_VALUE),
        "D": ("succeeded", -9),
        "Gate": ("succeeded", 17),
    })
    check_effects(cwd, {"A": 2, "B": 1, "D": 1, "Gate": 1})
    _, accepted = check_linked_facts(
        store, "rerun", identity, revision, receipts, ["A"], ["D", "Gate"]
    )
    require(accepted["A"]["commit"] != receipts["A"]["commit"], "A reused its old receipt")
    require(store.facts(PARENT)[2] == receipts, "A rerun changed the parent's receipts")


def check_engine_successful_downstream(root, flow, env, *, postgres=None):
    cwd = root / "engine-successful-downstream"
    cwd.mkdir()
    store = EngineStore(cwd, env, postgres=postgres, name="engine_downstream")
    source = cwd / "dag.py"
    source.write_bytes(SUCCESSFUL_CHAIN)
    a_value, b_offset = cwd / "a-value", cwd / "b-offset"
    a_value.write_text("10", encoding="utf-8")
    b_offset.write_text("1", encoding="utf-8")

    original = json.loads(store.invoke(
        "successful parent", [flow, "run", source, *store.storage, "--run-id", PARENT]
    ))
    check_engine_run(original, {
        "A": ("succeeded", 10),
        "B": ("succeeded", 11),
        "C": ("succeeded", 12),
        "D": ("succeeded", -9),
    })
    initial_effects = dict.fromkeys("ABCD", 1)
    check_effects(cwd, initial_effects)
    retained = store.snapshot()
    identity, revision, receipts, _ = store.facts(PARENT)
    require(receipts.keys() == initial_effects.keys(), "expected four parent receipts")
    imports = cwd / "source-imports"
    initial_imports = imports.read_bytes()
    require(initial_imports, "import probe missed the successful parent")

    # A would now return 100, but only B and C should execute. Changing the
    # offset independently distinguishes their new results from the old ones.
    a_value.write_text("100", encoding="utf-8")
    b_offset.write_text("5", encoding="utf-8")
    cli = engine_rerun(flow, source, store, "B", flags=["--downstream"])
    dry = json.loads(store.invoke("successful B downstream dry-run", [*cli, "--dry-run"]))
    actions = {
        "A": ("bind", "reused"), "B": ("run", "selected"),
        "C": ("run", "downstream"), "D": ("bind", "reused"),
    }
    check_decision(dry, revision, receipts, actions)
    require(imports.read_bytes() == initial_imports, "planning imported source")
    require(store.snapshot() == retained, "planning wrote to the deployment")
    check_effects(cwd, initial_effects)

    execute = [*cli, "--run-id", "rerun"]
    executed = json.loads(store.invoke("rerun successful B downstream", execute))
    require(executed["decision"] == dry["decision"], "execution changed the decision")
    check_engine_run(executed["report"], {
        "A": ("succeeded", 10), "B": ("succeeded", 15),
        "C": ("succeeded", 16), "D": ("succeeded", -9),
    })
    expected_effects = {**initial_effects, "B": 2, "C": 2}
    check_effects(cwd, expected_effects)
    _, accepted = check_linked_facts(
        store, "rerun", identity, revision, receipts, ["B", "C"], ["A", "D"]
    )
    require(
        all(
            accepted[name][field] != receipts[name][field]
            for name in ("B", "C")
            for field in ("commit", "outcome")
        ),
        "the linked run did not accept new receipts for exactly B and C",
    )
    durable = store.snapshot()
    executed_imports = imports.read_bytes()
    replay = json.loads(store.invoke("accepted linked run replays", execute))
    require(
        replay["replayed"] is True and replay["report"] == executed["report"],
        "an accepted linked run was replaced",
    )
    require(imports.read_bytes() == executed_imports, "replay imported source")

    source.unlink()
    for run, expected in ((PARENT, original), ("rerun", executed["report"])):
        actual = json.loads(store.invoke(
            "source-free inspect", [flow, "inspect", *store.storage, "--run-id", run]
        ))
        require(actual == expected, f"source-free inspect changed the report for {run}")
    require(store.snapshot() == durable, "replay or inspect changed accepted history")
    check_effects(cwd, expected_effects)


def check_engine_code_fix(root, flow, python, env, *, postgres=None):
    """An edit to one task function re-executes that task and its
    dependants; every other task keeps its definition and its receipt."""
    cwd = root / "engine-code-fix"
    cwd.mkdir()
    store = EngineStore(cwd, env, postgres=postgres, name="engine_code_fix")
    source = cwd / "dag.py"
    exact = (FIXTURES / "rerun.py").read_bytes()
    source.write_bytes(exact)
    (cwd / "value.json").write_text("7", encoding="utf-8")
    store.invoke(
        "failing parent",
        [flow, "run", source, *store.storage, "--workers", "2", "--run-id", PARENT],
        code=1,
    )
    identity, revision, receipts, _ = store.facts(PARENT)
    retained = store.snapshot()
    # The fix replaces only B's failing statement; `ready` stays absent.
    marker = b'raise ValueError("ordinary fixture failure before external marker")'
    require(exact.count(marker) == 1, "fixture lost its failing statement")
    fixed = exact.replace(marker, b"return 41")
    source.write_bytes(fixed)
    cli = engine_rerun(flow, source, store, "B")
    dry = json.loads(store.invoke("code fix dry-run", [*cli, "--dry-run"]))
    actions = {
        "A": ("bind", "reused"), "B": ("run", "selected"), "C": ("run", "depends_on_changed"),
        "D": ("bind", "reused"), "Gate": ("bind", "reused"),
    }
    check_decision(dry, revision, receipts, actions)
    require(
        json.loads(store.invoke(
            "SDK code fix dry-run", engine_sdk(python, source, store, "--dry-run", "B")
        )) == dry,
        "CLI and SDK code fix decisions disagree",
    )
    require(store.snapshot() == retained, "code fix dry-run wrote state")
    executed = json.loads(store.invoke("code fix", [*cli, "--run-id", "fixed"]))
    require(executed["decision"] == dry["decision"], "code fix changed its decision")
    check_engine_run(executed["report"], {
        "A": ("succeeded", 7), "B": ("succeeded", 41), "C": ("succeeded", 42),
        "D": ("succeeded", -9), "Gate": ("succeeded", 17),
    })
    check_effects(cwd, {"A": 1, "B": 2, "C": 1, "D": 1, "Gate": 1})
    fixed_revision, _ = check_linked_facts(
        store, "fixed", identity, revision, receipts, ["B", "C"], ["A", "D", "Gate"]
    )
    require(fixed_revision != revision, "the edited source kept the parent's revision")
    durable = store.snapshot()
    # The fixed source resumes its own linked run; the original source does not.
    resume = [flow, "resume", source, *store.storage, "--run-id", "fixed"]
    require(
        json.loads(store.invoke("resume fixed run", resume)) == executed["report"],
        "resume of the settled fixed run changed it",
    )
    source.write_bytes(exact)
    store.invoke(
        "original source does not resume the fixed run", resume, code=2,
        error="ENGINE_RESUME_MISMATCH",
    )
    # An edit to a helper every task can call is shared by all of them.
    source.write_bytes(fixed.replace(b'effect.write(name + "\\n")', b'effect.write(f"{name}\\n")'))
    shared = json.loads(store.invoke("helper edit dry-run", [*cli, "--dry-run"]))
    check_decision(shared, revision, receipts, {
        **{task: ("run", "changed") for task in ("A", "C", "D", "Gate")},
        "B": ("run", "selected"),
    })
    require(store.snapshot() == durable, "refusal or dry-run wrote state")
    check_effects(cwd, {"A": 1, "B": 2, "C": 1, "D": 1, "Gate": 1})


def check_engine_closure(root, flow, python, env):
    cwd = root / "engine-closure"
    cwd.mkdir()
    store = EngineStore(cwd, env)
    source = cwd / "dag.py"
    source.write_bytes((FIXTURES / "rerun.py").read_bytes() + BRANCHES)
    (cwd / "value.json").write_text("null", encoding="utf-8")
    blocked = ("C", "E", "Extra", "Sibling", "Tail")
    original = json.loads(store.invoke(
        "original branching failure",
        [flow, "run", source, *store.storage, "--workers", "2", "--run-id", PARENT],
        code=1,
    ))
    check_engine_run(original, {
        "A": ("succeeded", None),
        "B": ("failed", NO_VALUE),
        "D": ("succeeded", -9),
        "Gate": ("succeeded", 17),
        "Kept": ("succeeded", 47),
        **dict.fromkeys(blocked, ("upstream_failed", NO_VALUE)),
    })
    effects = dict.fromkeys(("A", "B", "D", "Gate", "Kept"), 1)
    check_effects(cwd, effects)
    retained = store.snapshot()
    identity, revision, receipts, _ = store.facts(PARENT)
    require(receipts.keys() == {"A", "D", "Gate", "Kept"}, "wrong original successes")
    (cwd / "ready").touch()
    imports = cwd / "source-imports"
    values = {
        "A": None, "B": 41, "C": 42, "D": -9, "E": 33, "Extra": 44, "Gate": 17,
        "Kept": 47, "Sibling": 45, "Tail": 46,
    }
    reports = {PARENT: original}
    down, up = "--downstream", "--upstream"
    for mode, seed, flags, upstream, downstream in (
        # C reaches E and Tail first; Extra is needed only by that expanded set.
        # B arrives upstream of C, but B's other dependent Sibling must not run.
        ("combined", "C", [down, up], ["B", "Extra"], ["E", "Tail"]),
        # Gate reaches both already successful Kept and the branching B subtree.
        (
            "downstream",
            "Gate",
            [down],
            [],
            ["Kept", "B", "C", "Extra", "Sibling", "E", "Tail"],
        ),
        # E needs missing C (data), Extra (control), and their common ancestor B.
        ("upstream", "E", [up], ["B", "C", "Extra"], []),
    ):
        selected = [seed, *upstream, *downstream]
        before = imports.read_bytes()
        require(before, "import probe missed the original branching DAG")
        cli = engine_rerun(flow, source, store, seed, flags=flags)
        if mode == "combined":
            store.invoke(
                "downstream cannot add missing prerequisites",
                [*engine_rerun(flow, source, store, seed, flags=[down]), "--run-id", mode],
                code=2, error="RERUN_MISSING_PREREQUISITE",
            )
        dry = json.loads(store.invoke(f"CLI {mode} dry-run", [*cli, "--dry-run"]))
        actions = {}
        for task in values:
            if task == seed:
                actions[task] = ("run", "selected")
            elif task in upstream:
                actions[task] = ("run", "upstream")
            elif task in downstream:
                actions[task] = ("run", "downstream")
            elif task in receipts:
                actions[task] = ("bind", "reused")
            else:
                actions[task] = ("skip", "not_selected")
        check_decision(dry, revision, receipts, actions)
        require(
            json.loads(store.invoke(
                f"SDK {mode} dry-run",
                engine_sdk(python, source, store, "--dry-run", seed, flags=flags),
            )) == dry,
            f"CLI and SDK {mode} plans disagree",
        )
        require(imports.read_bytes() == before, f"{mode} planning imported source")
        require(store.snapshot() == retained, f"{mode} planning wrote state")
        check_effects(cwd, effects)

        argv = (
            engine_sdk(python, source, store, mode, seed, flags=flags)
            if mode == "upstream"
            else [*cli, "--run-id", mode, "--slots", "2"]
        )
        executed = json.loads(store.invoke(f"{mode} execution", argv))
        require(executed["decision"] == dry["decision"], f"{mode} execution changed its plan")
        reports[mode] = check_engine_run(executed["report"], {
            task: ("skipped", NO_VALUE) if action == "skip" else ("succeeded", values[task])
            for task, (action, _) in actions.items()
        })
        for name in selected:
            effects[name] = effects.get(name, 0) + 1
        check_effects(cwd, effects)
        check_linked_facts(
            store, mode, identity, revision, receipts, selected,
            [task for task, (action, _) in actions.items() if action == "bind"],
        )
        retained = store.snapshot()

    source.unlink()
    for run, expected in reports.items():
        actual = json.loads(store.invoke(
            "source-free closure inspect", [flow, "inspect", *store.storage, "--run-id", run]
        ))
        require(actual == expected, f"closure inspect changed the report for {run}")
    require(store.snapshot() == retained, "closure inspect wrote state")
    check_effects(cwd, effects)


HELD_B = (
    b'    if Path("lose-b").exists():\n        os._exit(23)\n',
    b'    if Path("lose-b").exists():\n'
    b'        while not Path("release").exists():\n'
    b'            __import__("time").sleep(0.01)\n'
    b'        os._exit(23)\n',
)


def check_engine_held(root, flow, python, env, *, postgres=None):
    """A parent whose B was cancelled while its body ran is held: its
    outcome is undecided, so no rerun that needs it, or any rerun of a run
    that is not settled, is admitted."""
    from concurrent.futures import ThreadPoolExecutor
    from time import monotonic, sleep

    cwd = root / "engine-held"
    cwd.mkdir()
    store = EngineStore(cwd, env, postgres=postgres, name="engine_held")
    source = cwd / "dag.py"
    exact = (FIXTURES / "rerun.py").read_bytes()
    require(exact.count(HELD_B[0]) == 1, "fixture lost its loss branch")
    source.write_bytes(exact.replace(*HELD_B))
    (cwd / "value.json").write_text("false", encoding="utf-8")
    (cwd / "lose-b").touch()
    run = [flow, "run", source, *store.storage, "--workers", "2", "--run-id", PARENT]
    with ThreadPoolExecutor(max_workers=1) as executor:
        live = executor.submit(store.invoke, "hold B after its effect", run, code=1)
        try:
            deadline = monotonic() + 20
            while not (cwd / "B.effect").exists():
                require(monotonic() < deadline and not live.done(), "B never started")
                sleep(0.02)
            ack = json.loads(store.invoke(
                "cancel live B", [flow, "cancel", "B", *store.storage, "--run-id", PARENT]
            ))
            require(ack["outcome"] == "held_for_recovery", f"B was not held: {ack}")
        finally:
            (cwd / "release").touch()
        report = json.loads(live.result())
    require(
        report["tasks"]["B"]["state"] == "held"
        and report["tasks"]["C"]["state"] == "waiting"
        and report["state"] == "blocked",
        "fixture did not retain a hold and its waiting descendant",
    )
    retained = store.snapshot()
    effects = {p.stem: p.read_text().count("\n") for p in cwd.glob("*.effect")}
    require(
        effects.get("B") == 1 and "C" not in effects,
        "loss fixture did not run B exactly once",
    )
    imports = (cwd / "source-imports").read_bytes()
    (cwd / "lose-b").unlink()
    (cwd / "ready").touch()
    for seeds, flags in (
        (["B", "C"], []), (["C"], []), (["A"], ["--downstream"]),
        (["A"], ["--downstream", "--upstream"]),
    ):
        for mode in (["--dry-run"], ["--run-id", "rerun"]):
            require(
                not store.invoke(
                    "held or waiting selection refused",
                    [*engine_rerun(flow, source, store, *seeds, flags=flags), *mode],
                    code=2, error="RERUN_UNCERTAIN",
                ),
                "held selection returned a report",
            )
    for destination in ("--dry-run", "rerun"):
        require(
            not store.invoke(
                "SDK held combined expansion refused",
                engine_sdk(python, source, store, destination, "A",
                           flags=["--downstream", "--upstream"]),
                code=2,
            ),
            "held combined expansion returned a report",
        )
    # A alone needs neither B nor C: the held parent still reuses D and Gate.
    _, revision, receipts, _ = store.facts(PARENT)
    plain = json.loads(store.invoke(
        "eligible seed", [*engine_rerun(flow, source, store, "A"), "--dry-run"]
    ))
    check_decision(plain, revision, receipts, {
        "A": ("run", "selected"), "B": ("skip", "not_selected"),
        "C": ("skip", "not_selected"), "D": ("bind", "reused"), "Gate": ("bind", "reused"),
    })
    require(store.snapshot() == retained, "held refusal wrote to the deployment")
    require(
        (cwd / "source-imports").read_bytes() == imports, "held refusal imported source"
    )
    check_effects(cwd, effects)



ENGINE_YAML_RESUME = """\
import json
import sys

from flow_sdk import local

source, yaml, backend, run_id = sys.argv[1:]
options = {"postgres": True} if backend == "--postgres" else {"db": backend}
try:
    report = local.resume(source, yaml=yaml, run_id=run_id, **options)
except local.LocalRunIncomplete as error:
    print(json.dumps(error.report))
    sys.exit(1)
except local.LocalCommandError as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""


def check_engine_yaml(root, flow, python, env, *, postgres=None):
    """YAML authoring on the execution engine: a linked rerun, an
    interrupted linked run and its continuation, on either store."""
    cwd = root / "engine-yaml"
    cwd.mkdir()
    store = EngineStore(cwd, env, postgres=postgres, name="engine_yaml")
    source, manifest = cwd / "tasks.py", cwd / "dag.yaml"
    source.write_bytes(YAML_PYTHON)
    manifest.write_bytes(YAML_DAG)
    imports = cwd / "source-imports"
    authoring = [source, "--yaml", manifest]

    original = json.loads(store.invoke(
        "YAML original", [flow, "run", *authoring, *store.storage, "--run-id", PARENT],
        code=1,
    ))
    check_engine_run(original, {
        "A": ("succeeded", False), "B": ("failed", NO_VALUE),
        "C": ("upstream_failed", NO_VALUE), "D": ("upstream_failed", NO_VALUE),
    })
    effects = {"A": 1, "B": 1}
    check_effects(cwd, effects)
    imported = imports.read_bytes()
    retained = store.snapshot()
    identity, revision, receipts, _ = store.facts(PARENT)
    require(receipts.keys() == {"A"}, "unexpected YAML parent successes")
    (cwd / "ready").touch()

    def select(*seeds, flags=()):
        return engine_rerun(flow, source, store, *seeds, flags=flags, yaml=manifest)

    downstream = select("B", flags=["--downstream"])
    every = {
        "A": ("run", "changed"), "B": ("run", "selected"),
        "C": ("run", "downstream"), "D": ("run", "downstream"),
    }
    # A module byte outside every task function changes every task:
    # nothing is bound.
    source.write_bytes(YAML_PYTHON + b"\r\n# Python bytes changed")
    try:
        check_decision(
            json.loads(store.invoke("edited tasks.py", [*downstream, "--dry-run"])),
            revision, receipts, every,
        )
    finally:
        source.write_bytes(YAML_PYTHON)
    # A manifest byte reaches a task only through its own entry: a comment
    # changes no task, and an edit of D's entry changes D alone.
    entry = b"  D:\r\n    callable: tasks.D\r\n"
    require(YAML_DAG.count(entry) == 1, "YAML fixture lost D's entry")
    for label, edit, seeds, actions in (
        ("comment", YAML_DAG + b"# YAML bytes changed\r\n", downstream,
         {**every, "A": ("bind", "reused")}),
        ("D's entry", YAML_DAG.replace(entry, entry + b"    after: [A]\r\n"), select("B"), {
            "A": ("bind", "reused"), "B": ("run", "selected"),
            "C": ("skip", "not_selected"), "D": ("run", "changed"),
        }),
    ):
        manifest.write_bytes(edit)
        try:
            check_decision(
                json.loads(store.invoke(f"edited dag.yaml {label}", [*seeds, "--dry-run"])),
                revision, receipts, actions,
            )
        finally:
            manifest.write_bytes(YAML_DAG)
    # An edit inside B's function changes B and its dependants only.
    failure = b'raise ValueError("deliberate fixture failure")'
    require(YAML_PYTHON.count(failure) == 1, "YAML fixture lost its failure")
    source.write_bytes(YAML_PYTHON.replace(failure, failure.replace(b"fixture", b"YAML")))
    try:
        check_decision(
            json.loads(store.invoke("edited B", [*select("C"), "--dry-run"])),
            revision, receipts, {
                "A": ("bind", "reused"), "B": ("run", "changed"),
                "C": ("run", "selected"), "D": ("run", "depends_on_changed"),
            },
        )
    finally:
        source.write_bytes(YAML_PYTHON)

    artifacts = cwd / "artifacts"
    artifacts.mkdir(mode=0o700)
    for flags in (
        ["--asset", "sales:daily"],
        ["--repair-source", source, "--repair-task", "B"],
        ["--deferral"],
    ):
        require(
            not store.invoke(
                f"YAML linked rerun excludes {flags[0]}",
                [*downstream, "--run-id", "linked", *flags], code=2,
            ),
            "unsupported YAML combination returned a rerun report",
        )

    dry = json.loads(store.invoke("YAML CLI dry-run", [*downstream, "--dry-run"]))
    check_decision(dry, revision, receipts, {**every, "A": ("bind", "reused")})
    # An engine rerun verifies bound values in the given store (opening it,
    # as `run` does); these values are inline, so the decision is the same.
    stored = json.loads(store.invoke(
        "YAML CLI dry-run with an artifact root",
        [*downstream, "--dry-run", "--artifact-root", cwd / "rerun-artifacts"],
    ))
    check_decision(stored, revision, receipts, {**every, "A": ("bind", "reused")})
    sdk = engine_sdk(python, source, store, "--dry-run", "C", "D", flags=["--upstream"],
                     yaml=manifest)
    upstream = json.loads(store.invoke("YAML SDK upstream dry-run", sdk))
    check_decision(upstream, revision, receipts, {
        "A": ("bind", "reused"), "B": ("run", "upstream"),
        "C": ("run", "selected"), "D": ("run", "selected"),
    })
    require(not list(artifacts.iterdir()), "refusal initialized an artifact root")
    require(imports.read_bytes() == imported, "YAML refusal or dry-run imported Python")
    require(store.snapshot() == retained, "YAML refusal or dry-run wrote state")
    check_effects(cwd, effects)

    complete = {
        "A": ("succeeded", False), "B": ("succeeded", 41),
        "C": ("succeeded", 42), "D": ("succeeded", 43),
    }
    executed = json.loads(store.invoke(
        "YAML SDK execute",
        engine_sdk(python, source, store, "linked", "C", "D", flags=["--upstream"],
                   yaml=manifest),
    ))
    require(executed["decision"] == upstream["decision"], "YAML execution changed its plan")
    check_engine_run(executed["report"], complete)
    completed = check_linked_facts(
        store, "linked", identity, revision, receipts, ["B", "C", "D"], ["A"]
    )
    check_effects(cwd, {"A": 1, "B": 2, "C": 1, "D": 1})

    # One worker starts C before D, after their shared B input is durable.
    # Hold C at a live barrier and lose the coordinator while D is still queued.
    def hold():
        ack = json.loads(store.invoke(
            "fence linked C",
            [flow, "cancel", "C", *store.storage, "--run-id", "interrupted"],
        ))
        require(ack["outcome"] == "held_for_recovery", "expected a confirmed linked hold")

    lose_c = cwd / "lose-c"
    lose_c.touch()
    lose_runner(
        [*downstream, "--run-id", "interrupted", "--slots", "1"],
        cwd, store.env, flow, hold, held_task="yaml_runner_gate",
    )
    lose_c.unlink()
    (cwd / "yaml_runner_gate.effect").unlink()
    (cwd / "late_return.effect").unlink()
    held = {**complete, "C": ("held", NO_VALUE), "D": ("ready", NO_VALUE)}
    inspect = [flow, "inspect", *store.storage, "--run-id", "interrupted"]
    check_engine_run(json.loads(store.invoke("inspect interrupted YAML", inspect)), held)
    stopped = check_linked_facts(
        store, "interrupted", identity, revision, receipts, ["B"], ["A"]
    )
    effects = {"A": 1, "B": 3, "C": 2, "D": 1}
    check_effects(cwd, effects)

    def resume(run):
        return [flow, "resume", *authoring, *store.storage, "--run-id", run]

    def sdk_resume(run):
        backend = "--postgres" if store.postgres else str(store.db)
        return [python, "-I", "-c", ENGINE_YAML_RESUME, source, manifest, backend, run]

    before = store.snapshot()
    imported = imports.read_bytes()
    for file, exact in ((source, YAML_PYTHON), (manifest, YAML_DAG)):
        file.write_bytes(exact + b"\r\n# linked byte drift\r\n")
        try:
            for argv in (resume("interrupted"), sdk_resume("interrupted")):
                require(
                    not store.invoke(f"linked drift: {file.name}", argv, code=2,
                                     error="ENGINE_RESUME_MISMATCH"),
                    "changed authoring returned a linked report",
                )
        finally:
            file.write_bytes(exact)
    require(store.snapshot() == before, "linked drift mutated the run")
    require(imports.read_bytes() == imported, "linked refusal imported Python")
    check_effects(cwd, effects)

    resumed = {**complete, "C": ("held", NO_VALUE)}
    check_engine_run(
        json.loads(store.invoke("YAML CLI continues queued task", resume("interrupted"),
                                code=1)),
        resumed,
    )
    continued = check_linked_facts(
        store, "interrupted", identity, revision, receipts, ["B", "D"], ["A"]
    )
    require(continued[1]["B"] == stopped[1]["B"], "continuation replaced B's receipt")
    effects["D"] += 1
    check_effects(cwd, effects)
    settled = store.snapshot()
    imported = imports.read_bytes()
    check_engine_run(
        json.loads(store.invoke("YAML SDK reopens continued run", sdk_resume("interrupted"),
                                code=1)),
        resumed,
    )
    check_engine_run(
        json.loads(store.invoke("YAML CLI reopens completed run", resume("linked"))),
        complete,
    )
    check_engine_run(
        json.loads(store.invoke("YAML SDK reopens completed run", sdk_resume("linked"))),
        complete,
    )
    require(
        check_linked_facts(store, "interrupted", identity, revision, receipts,
                           ["B", "D"], ["A"]) == continued,
        "continued receipts changed",
    )
    require(
        check_linked_facts(store, "linked", identity, revision, receipts,
                           ["B", "C", "D"], ["A"]) == completed,
        "completed receipts changed",
    )
    require(store.snapshot() == settled, "reopening settled linked runs wrote state")
    require(imports.read_bytes() == imported, "linked reopen imported Python without work")
    require(source.read_bytes() == YAML_PYTHON and manifest.read_bytes() == YAML_DAG,
            "authoring bytes were rewritten")
    check_effects(cwd, effects)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-rerun-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            check_engine_selection(root, flow, python, env, "false", False)
            check_engine_selection(
                root, flow, python, env, "none", None, sdk=True, transitive=True
            )
            check_engine_selection(root, flow, python, env, "integer", 2**63 - 1)
            check_engine_accepted_success(root, flow, env)
            check_engine_successful_downstream(root, flow, env)
            check_engine_code_fix(root, flow, python, env)
            check_engine_closure(root, flow, python, env)
            check_engine_held(root, flow, python, env)
            check_engine_yaml(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary rerun (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary rerun (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
