"""Verify ordinary selected rerun using an exact installed SQLite wheel."""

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
    check_report,
    command,
    db_snapshot,
    require,
)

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

SDK = """\
import json
import sys

from flow_sdk.local import LocalCommandError, LocalRunIncomplete, rerun

source, original, target, *selection = sys.argv[1:]
tasks = [arg for arg in selection if not arg.startswith("--")]
options = {
    keyword: True
    for flag, keyword in (
        ("--include-downstream", "include_downstream"),
        ("--include-upstream", "include_upstream"),
    )
    if flag in selection
}
try:
    if target == "--dry-run":
        report = rerun(source, original, tasks, dry_run=True, workers=2, **options)
    else:
        report = rerun(source, original, tasks, target, workers=2, **options)
except LocalRunIncomplete:
    raise
except LocalCommandError as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""

IMPORT_PROBE = """\
import sys


def observe(event, args):
    if event == "exec" and SENTINEL in args[0].co_consts:
        with open("source-imports", "ab") as imports:
            imports.write(b"imported\\n")


SENTINEL = "Installed selected-rerun fixture: import probe 86d71120."
sys.addaudithook(observe)
"""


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


def check_selection(
    root, flow, python, env, name, value, *, sdk=False, transitive=False
):
    cwd = root / name
    cwd.mkdir()
    source, parent, target = (
        cwd / path for path in ("dag.py", "original.sqlite", "target.sqlite")
    )
    exact = (FIXTURES / "rerun.py").read_bytes() + (TRANSITIVE if transitive else b"")
    source.write_bytes(exact)
    (cwd / "value.json").write_text(json.dumps(value), encoding="utf-8")
    imports = cwd / "source-imports"
    selected = ["B", "C", "E"] if transitive else ["B", "C"]

    def invoke(label, argv, *, code=0):
        return command(label, argv, cwd, env, code=code)

    def cli(tasks):
        return [
            flow,
            "rerun",
            source,
            "--from-db",
            parent,
            *(item for task in tasks for item in ("--task", task)),
        ]

    original = invoke(
        "original failure",
        [flow, "run", source, "--db", parent, "--workers", "2"],
        code=1,
    )
    check_report(
        original,
        {
            "A": ("succeeded", value),
            "B": ("failed", NO_VALUE),
            "D": ("succeeded", -9),
            "Gate": ("succeeded", 17),
            **dict.fromkeys(selected[1:], ("blocked", NO_VALUE)),
        },
    )
    initial_effects = dict.fromkeys(("A", "B", "D", "Gate"), 1)
    check_effects(cwd, initial_effects)
    initial_imports = imports.read_bytes()
    require(initial_imports, "module import probe did not observe original execution")
    retained = db_snapshot(parent, ignore_empty_wal=True)
    identity, run, revision, receipts = facts(parent)
    require(receipts.keys() == {"A", "D", "Gate"}, "expected three accepted successes")
    (cwd / "ready").touch()

    # Run every refusal with the fixture repaired: accidental dispatch is observable.
    invoke("omitted failed prerequisite", [*cli(selected[1:]), "--db", target], code=2)
    source.write_bytes(exact + b"\n# same declarations, different bytes\n")
    invoke("source-byte drift", [*cli(selected), "--db", target], code=2)
    source.write_bytes(exact)
    invoke("original is not a fresh target", [*cli(selected), "--db", parent], code=2)
    alias = cwd / "parent-alias.sqlite"
    alias.symlink_to(parent)
    journal = cwd / "original.sqlite-journal"
    invoke(
        "source journal collision",
        [flow, "rerun", source, "--from-db", alias, "--task", "B", "--db", journal],
        code=2,
    )
    require(not journal.exists(), "rerun occupied the source journal path")
    require(
        json.loads(
            invoke("inspect after collision refusal", [flow, "inspect", "--db", parent])
        )
        == json.loads(original),
        "parent became unreadable after collision refusal",
    )
    target.write_bytes(b"already occupied\n")
    invoke("occupied target", [*cli(selected), "--db", target], code=2)
    require(
        target.read_bytes() == b"already occupied\n", "refusal rewrote an occupied path"
    )
    target.unlink()
    invoke("PostgreSQL refused", [*cli(selected), "--db", target, "--postgres"], code=2)

    dry = json.loads(
        invoke("CLI dry-run", [*cli(selected), "--dry-run", "--workers", "2"])
    )
    lineage = check_plan(
        dry,
        identity,
        revision,
        selected,
        {"B": {"A": receipts["A"], "Gate": receipts["Gate"]}},
    )
    sdk_call = [python, "-I", "-c", SDK, source, parent]
    require(
        json.loads(invoke("SDK dry-run", [*sdk_call, "--dry-run", *selected])) == dry,
        "CLI and SDK dry-run disagree",
    )
    require(
        not list(cwd.glob("target.sqlite*")),
        "refusal or dry-run touched the fresh target",
    )
    require(
        imports.read_bytes() == initial_imports, "refusal or dry-run imported source"
    )
    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained,
        "refusal or dry-run wrote to the parent",
    )
    check_effects(cwd, initial_effects)

    argv = (
        [*sdk_call, target, *selected]
        if sdk
        else [*cli(selected), "--db", target, "--workers", "1"]
    )
    executed = json.loads(invoke("selected execution", argv))
    require(
        executed.pop("rerun") == lineage, "execution disagreed with the dry-run lineage"
    )
    check_report(
        json.dumps(executed),
        {task: ("succeeded", 41 + i) for i, task in enumerate(selected)},
    )
    expected_effects = {**initial_effects, **dict.fromkeys(selected, 1), "B": 2}
    check_effects(cwd, expected_effects)
    target_identity, target_run, target_revision, target_receipts = facts(target)
    require(
        target_run == run and target_revision == lineage["revision"],
        "target changed run or revision identity",
    )
    require(
        target_identity["namespace"] == identity["namespace"]
        and target_identity["incarnation"] != identity["incarnation"],
        "target did not get a distinct incarnation",
    )
    require(
        target_receipts.keys() == set(selected),
        "target fabricated or omitted task receipts",
    )
    durable_target = db_snapshot(target, ignore_empty_wal=True)

    executed_imports = imports.read_bytes()
    invoke(
        "linked target resume refused", [flow, "resume", source, "--db", target], code=2
    )
    chained = cwd / "chained.sqlite"
    invoke(
        "chaining refused",
        [flow, "rerun", source, "--from-db", target, "--task", "B", "--db", chained],
        code=2,
    )
    require(not list(cwd.glob("chained.sqlite*")), "chaining created a target")
    require(
        imports.read_bytes() == executed_imports,
        "linked-target refusal imported source",
    )

    source.unlink()
    for db, expected in (
        (parent, json.loads(original)),
        (target, {**executed, "rerun": lineage}),
    ):
        actual = command(
            "source-free inspect", [flow, "inspect", "--db", db], root, env
        )
        require(
            json.loads(actual) == expected,
            f"source-free inspect changed the report for {db.name}",
        )
    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained, "parent history changed"
    )
    require(
        db_snapshot(target, ignore_empty_wal=True) == durable_target,
        "inspect wrote to the target",
    )
    check_effects(cwd, expected_effects)


def check_accepted_success(root, flow, env):
    cwd = root / "accepted-success"
    cwd.mkdir()
    source, parent, target = (
        cwd / path for path in ("dag.py", "original.sqlite", "target.sqlite")
    )
    source.write_bytes((FIXTURES / "rerun.py").read_bytes())
    (cwd / "value.json").write_text("false", encoding="utf-8")
    command("seed original", [flow, "run", source, "--db", parent], cwd, env, code=1)
    retained = db_snapshot(parent, ignore_empty_wal=True)
    (cwd / "ready").touch()
    reran = json.loads(
        command(
            "rerun accepted A without implicit descendants",
            [flow, "rerun", source, "--from-db", parent, "--task", "A", "--db", target],
            cwd,
            env,
        )
    )
    lineage = reran.pop("rerun")
    require(
        lineage["selected"] == ["A"] and lineage["reused"] == {}, "wrong A-only lineage"
    )
    check_report(json.dumps(reran), {"A": ("succeeded", -11)})
    check_effects(cwd, {"A": 2, "B": 1, "D": 1, "Gate": 1})
    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained,
        "A rerun wrote to the parent",
    )


def check_successful_downstream(root, flow, env):
    cwd = root / "successful-downstream"
    cwd.mkdir()
    source, parent, target = (
        cwd / path for path in ("dag.py", "original.sqlite", "target.sqlite")
    )
    source.write_bytes(SUCCESSFUL_CHAIN)
    a_value, b_offset = cwd / "a-value", cwd / "b-offset"
    a_value.write_text("10", encoding="utf-8")
    b_offset.write_text("1", encoding="utf-8")

    def invoke(label, argv, *, code=0):
        return command(label, argv, cwd, env, code=code)

    original = invoke("successful parent", [flow, "run", source, "--db", parent])
    check_report(
        original,
        {
            "A": ("succeeded", 10),
            "B": ("succeeded", 11),
            "C": ("succeeded", 12),
            "D": ("succeeded", -9),
        },
    )
    initial_effects = dict.fromkeys("ABCD", 1)
    check_effects(cwd, initial_effects)
    retained = db_snapshot(parent, ignore_empty_wal=True)
    identity, run, revision, receipts = facts(parent)
    require(receipts.keys() == initial_effects.keys(), "expected four parent receipts")
    imports = cwd / "source-imports"
    initial_imports = imports.read_bytes()
    require(initial_imports, "import probe missed the successful parent")

    # A would now return 100, but only B and C should execute. Changing the
    # offset independently distinguishes their new results from the old ones.
    a_value.write_text("100", encoding="utf-8")
    b_offset.write_text("5", encoding="utf-8")
    cli = [
        flow, "rerun", source, "--from-db", parent, "--task", "B", "--include-downstream"
    ]
    dry = json.loads(invoke("successful B downstream dry-run", [*cli, "--dry-run"]))
    selected = ["B", "C"]
    lineage = check_plan(dry, identity, revision, selected, {"B": {"A": receipts["A"]}})
    require(not list(cwd.glob("target.sqlite*")), "planning created the target")
    require(imports.read_bytes() == initial_imports, "planning imported source")
    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained, "planning wrote to parent"
    )
    check_effects(cwd, initial_effects)

    execute = [*cli, "--db", target]
    executed = json.loads(invoke("rerun successful B downstream", execute))
    require(
        executed.pop("rerun") == lineage,
        "execution did not install the previewed lineage",
    )
    check_report(json.dumps(executed), {"B": ("succeeded", 15), "C": ("succeeded", 16)})
    expected_effects = {**initial_effects, "B": 2, "C": 2}
    check_effects(cwd, expected_effects)
    target_identity, target_run, target_revision, target_receipts = facts(target)
    require(
        target_run == run
        and target_revision == lineage["revision"]
        and target_identity["namespace"] == identity["namespace"]
        and target_identity["incarnation"] != identity["incarnation"],
        "target is not a distinct linked revision of the parent run",
    )
    require(
        target_receipts.keys() == set(selected)
        and all(
            target_receipts[name][field]
            and target_receipts[name][field] != receipts[name][field]
            for name in selected
            for field in ("commit", "outcome")
        ),
        "target did not accept new receipts for exactly B and C",
    )
    durable_target = db_snapshot(target, ignore_empty_wal=True)
    executed_imports = imports.read_bytes()
    invoke("rerun cannot replace accepted target", execute, code=2)
    require(
        imports.read_bytes() == executed_imports, "occupied target refusal imported source"
    )

    source.unlink()
    for db, expected in (
        (parent, json.loads(original)),
        (target, {**executed, "rerun": lineage}),
    ):
        actual = json.loads(invoke("source-free inspect", [flow, "inspect", "--db", db]))
        require(
            actual == expected,
            f"source-free inspect changed the report for {db.name}",
        )
    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained, "parent history changed"
    )
    require(
        db_snapshot(target, ignore_empty_wal=True) == durable_target,
        "accepted target history changed after refusal or inspect",
    )
    check_effects(cwd, expected_effects)


def check_closure(root, flow, python, env):
    cwd = root / "closure"
    cwd.mkdir()
    source, parent = cwd / "dag.py", cwd / "original.sqlite"
    source.write_bytes((FIXTURES / "rerun.py").read_bytes() + BRANCHES)
    (cwd / "value.json").write_text("null", encoding="utf-8")

    def invoke(label, argv, *, code=0):
        return command(label, argv, cwd, env, code=code)

    blocked = dict.fromkeys(
        ("C", "E", "Extra", "Sibling", "Tail"), ("blocked", NO_VALUE)
    )
    original = invoke(
        "original branching failure",
        [flow, "run", source, "--db", parent, "--workers", "2"],
        code=1,
    )
    check_report(
        original,
        {
            "A": ("succeeded", None),
            "B": ("failed", NO_VALUE),
            "D": ("succeeded", -9),
            "Gate": ("succeeded", 17),
            "Kept": ("succeeded", 47),
            **blocked,
        },
    )
    effects = dict.fromkeys(("A", "B", "D", "Gate", "Kept"), 1)
    check_effects(cwd, effects)
    retained = db_snapshot(parent, ignore_empty_wal=True)
    identity, run, revision, receipts = facts(parent)
    require(receipts.keys() == {"A", "D", "Gate", "Kept"}, "wrong original successes")
    (cwd / "ready").touch()
    imports = cwd / "source-imports"
    cli = [flow, "rerun", source, "--from-db", parent, "--workers", "2"]
    sdk = [python, "-I", "-c", SDK, source, parent]
    down, up = "--include-downstream", "--include-upstream"
    values = {
        "B": 41,
        "C": 42,
        "E": 33,
        "Extra": 44,
        "Gate": 17,
        "Kept": 47,
        "Sibling": 45,
        "Tail": 46,
    }
    reports = {parent: json.loads(original)}
    for mode, seed, flags, selected in (
        # C reaches E and Tail first; Extra is needed only by that expanded set.
        # B arrives upstream of C, but B's other dependent Sibling must not run.
        ("combined", "C", [down, up], ["B", "C", "Extra", "E", "Tail"]),
        # Gate reaches both already successful Kept and the branching B subtree.
        (
            "downstream",
            "Gate",
            [down],
            ["Gate", "Kept", "B", "C", "Extra", "Sibling", "E", "Tail"],
        ),
        # E needs missing C (data), Extra (control), and their common ancestor B.
        ("upstream", "E", [up], ["B", "C", "Extra", "E"]),
    ):
        target = cwd / f"{mode}.sqlite"
        before = imports.read_bytes()
        require(before, "import probe missed the original branching DAG")
        cli_case = [*cli, "--task", seed, *flags]
        if mode == "combined":
            invoke(
                "downstream cannot add missing prerequisites",
                [*cli, "--task", seed, down, "--db", target],
                code=2,
            )
        dry = json.loads(invoke(f"CLI {mode} dry-run", [*cli_case, "--dry-run"]))
        reused = {"B": {"A": receipts["A"]}, "E": {"D": receipts["D"]}}
        if mode != "downstream":
            reused["B"]["Gate"] = receipts["Gate"]
        lineage = check_plan(dry, identity, revision, selected, reused)
        require(
            json.loads(invoke(f"SDK {mode} dry-run", [*sdk, "--dry-run", seed, *flags]))
            == dry,
            f"CLI and SDK {mode} plans disagree",
        )
        require(
            not list(cwd.glob(f"{target.name}*")), f"{mode} planning touched target"
        )
        require(imports.read_bytes() == before, f"{mode} planning imported source")
        require(
            db_snapshot(parent, ignore_empty_wal=True) == retained,
            f"{mode} planning wrote to parent",
        )
        check_effects(cwd, effects)

        argv = (
            [*sdk, target, seed, *flags]
            if mode == "upstream"
            else [*cli_case, "--db", target]
        )
        executed = json.loads(invoke(f"{mode} execution", argv))
        reports[target] = executed.copy()
        require(
            executed.pop("rerun") == lineage,
            f"{mode} execution disagreed with its plan",
        )
        check_report(
            json.dumps(executed),
            {name: ("succeeded", values[name]) for name in selected},
        )
        for name in selected:
            effects[name] = effects.get(name, 0) + 1
        check_effects(cwd, effects)
        target_identity, target_run, target_revision, target_receipts = facts(target)
        require(
            target_run == run
            and target_revision == lineage["revision"]
            and target_identity["namespace"] == identity["namespace"]
            and target_identity["incarnation"] != identity["incarnation"]
            and target_receipts.keys() == set(selected),
            f"{mode} execution wrote incorrect target history",
        )
        require(
            db_snapshot(parent, ignore_empty_wal=True) == retained,
            f"{mode} execution wrote to parent",
        )

    source.unlink()
    for db, expected in reports.items():
        actual = json.loads(
            invoke("source-free closure inspect", [flow, "inspect", "--db", db])
        )
        require(actual == expected, f"closure inspect changed the report for {db.name}")
    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained,
        "closure inspect wrote to parent",
    )
    check_effects(cwd, effects)


def check_held(root, flow, python, env):
    cwd = root / "held"
    cwd.mkdir()
    source, parent, target = (
        cwd / path for path in ("dag.py", "original.sqlite", "target.sqlite")
    )
    source.write_bytes((FIXTURES / "rerun.py").read_bytes())
    (cwd / "value.json").write_text("false", encoding="utf-8")
    (cwd / "lose-b").touch()
    command(
        "lose B after its effect",
        [flow, "run", source, "--db", parent],
        cwd,
        env,
        code=2,
    )
    report = json.loads(
        command("inspect held B", [flow, "inspect", "--db", parent], cwd, env)
    )
    require(
        report["tasks"]["B"]["status"] == "held"
        and report["tasks"]["C"]["status"] == "blocked",
        "fixture did not retain a hold and its blocked descendant",
    )
    retained = db_snapshot(parent, ignore_empty_wal=True)
    effects = {p.stem: p.read_text().count("\n") for p in cwd.glob("*.effect")}
    require(
        effects.get("B") == 1 and "C" not in effects,
        "loss fixture did not run B exactly once",
    )
    imports = (cwd / "source-imports").read_bytes()
    (cwd / "lose-b").unlink()
    (cwd / "ready").touch()
    for selected in (["--task", "B", "--task", "C"], ["--task", "C"]):
        command(
            "held or hold-blocked selection refused",
            [flow, "rerun", source, "--from-db", parent, *selected, "--db", target],
            cwd,
            env,
            code=2,
        )
    # A alone is eligible; adding descendants would select held B and blocked C.
    cli = [flow, "rerun", source, "--from-db", parent, "--task", "A"]
    plain = json.loads(command("eligible seed", [*cli, "--dry-run"], cwd, env))
    require(plain["rerun"]["selected"] == ["A"], "hold fixture has no eligible seed")
    for mode in (["--dry-run"], ["--db", target]):
        require(
            not command(
                "held downstream expansion refused",
                [*cli, "--include-downstream", *mode],
                cwd,
                env,
                code=2,
            ),
            "held downstream expansion returned a report",
        )
    for destination in ("--dry-run", target):
        require(
            not command(
                "SDK held combined expansion refused",
                [
                    python,
                    "-I",
                    "-c",
                    SDK,
                    source,
                    parent,
                    destination,
                    "A",
                    "--include-downstream",
                    "--include-upstream",
                ],
                cwd,
                env,
                code=2,
            ),
            "held combined expansion returned a report",
        )
    require(not list(cwd.glob("target.sqlite*")), "held refusal touched the target")
    require(
        db_snapshot(parent, ignore_empty_wal=True) == retained,
        "held refusal wrote to the parent",
    )
    require(
        (cwd / "source-imports").read_bytes() == imports, "held refusal imported source"
    )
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
            check_selection(root, flow, python, env, "false", False)
            check_selection(
                root, flow, python, env, "none", None, sdk=True, transitive=True
            )
            check_selection(root, flow, python, env, "integer", 2**63 - 1)
            check_accepted_success(root, flow, env)
            check_successful_downstream(root, flow, env)
            check_closure(root, flow, python, env)
            check_held(root, flow, python, env)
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
