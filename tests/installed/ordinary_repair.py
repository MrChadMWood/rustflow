"""Verify a one-task code fix as a linked engine run with an installed SQLite wheel."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import (
    FIXTURES,
    NO_VALUE,
    ROOT,
    command,
    db_snapshot,
    require,
)
from ordinary_rerun import (
    EngineStore,
    check_decision,
    check_effects,
    check_engine_run,
    check_linked_facts,
    install,
)

OLD_BODY = b"""\
    if Path("lose-b").exists():
        os._exit(23)
    raise ValueError("original B deliberately fails")
"""
NEW_BODY = """\
    if a is not False:
        raise AssertionError("Réparation did not receive the retained False")
    return 41
""".encode("utf-8")

SDK = """\
import json
import sys

from flow_sdk.local import inspect_run, rerun

if sys.argv[1] == "inspect":
    report = inspect_run(sys.argv[3], sys.argv[2])
else:
    edit, db, target = sys.argv[1:]
    options = {"dry_run": True} if target == "--dry-run" else {"run_id": target}
    report = rerun(edit, tasks=["B"], parent="parent", db=db, include_downstream=True,
                   **options)
print(json.dumps(report))
"""
# On the execution engine a code fix is a linked run of the edited source:
# every re-executed task runs the new module, so C sees the edited B.
C_VIEW = (
    b"""    if "original B deliberately fails" not in B.__code__.co_consts:
        raise AssertionError("C did not execute the original module")
""",
    b"""    if "original B deliberately fails" in B.__code__.co_consts:
        raise AssertionError("C did not execute the edited module")
""",
)
HELD_B = (
    b"""        os._exit(23)
""",
    b"""        while not Path("release").exists():
            __import__("time").sleep(0.01)
        os._exit(23)
""",
)
PARENT = "parent"


def replace_once(source, old, new):
    require(source.count(old) == 1, f"fixture edit is not unique: {old!r}")
    return source.replace(old, new, 1)


def snapshot(db):
    return db_snapshot(db, ignore_empty_wal=True)


class Case:
    def __init__(self, root, flow, env, name, *, held=False):
        self.cwd = root / name
        self.cwd.mkdir()
        self.root, self.flow, self.env = root, flow, env
        self.source = self.cwd / "original.py"
        self.edit = self.cwd / "edited.py"
        self.db = self.cwd / "engine.sqlite"
        self.imports = self.cwd / "source-imports"
        original = replace_once((FIXTURES / "repair.py").read_bytes(), *C_VIEW)
        self.repaired = replace_once(original, OLD_BODY, NEW_BODY)
        if held:
            original = replace_once(original, *HELD_B)
        self.source.write_bytes(original)
        self.edit.write_bytes(self.repaired)
        self.cli = [
            flow, "rerun", self.edit, "--db", self.db, "--parent", PARENT,
            "--from", "B", "--downstream",
        ]

    def invoke(self, label, argv, *, code=0, error=None):
        return command(label, argv, self.cwd, self.env, code=code, error=error)

    def seed(self, *, code):
        return self.invoke(
            "seed original run",
            [self.flow, "run", self.source, "--db", self.db, "--run-id", PARENT],
            code=code,
        )

    def preview(self, label):
        return json.loads(self.invoke(label, [*self.cli, "--dry-run"]))

    def observe(self, run, expected, argv):
        actual = command("source-free inspect", argv, self.root, self.env)
        require(json.loads(actual) == expected, f"inspect changed the {run} report")
        require(not (self.root / "source-imports").exists(), "inspect imported source")
        check_effects(self.root, {})

    def unchanged(self, retained, imports, effects):
        require(snapshot(self.db) == retained, "the deployment changed")
        require(self.imports.read_bytes() == imports, "unexpected module execution")
        check_effects(self.cwd, effects)


def check_repair(root, flow, python, env):
    case = Case(root, flow, env, "failed")
    original = json.loads(case.seed(code=1))
    check_engine_run(original, {
        "A": ("succeeded", False),
        "B": ("failed", NO_VALUE),
        "C": ("upstream_failed", NO_VALUE),
        "D": ("succeeded", -9),
    })
    effects = {"A": 1, "B": 1, "D": 1}
    check_effects(case.cwd, effects)
    imports = case.imports.read_bytes()
    require(imports, "import probe did not observe original execution")
    retained = snapshot(case.db)
    store = EngineStore(case.cwd, env)
    identity, revision, receipts, _ = store.facts(PARENT)
    require(receipts.keys() == {"A", "D"}, "unexpected original accepted successes")
    (case.cwd / "recompute-A").touch()  # A would now return True, not False.

    fixed = {
        "A": ("bind", "reused"), "B": ("run", "selected"),
        "C": ("run", "downstream"), "D": ("bind", "reused"),
    }
    # An edit beyond B's function re-executes what it touches: a changed
    # producer and its dependants, every task for a shared helper, B for its
    # own declaration. Nothing is written by a preview.
    for label, old, new, actions in (
        (
            "changed producer",
            b'return Path("recompute-A").exists()',
            b"return False",
            {**fixed, "A": ("run", "changed")},
        ),
        (
            "changed helper",
            b'effect.write(name + "\\n")',
            b'effect.write(name + "!\\n")',
            {**fixed, "A": ("run", "changed"), "D": ("run", "changed")},
        ),
        (
            "changed contract",
            b'@task(inputs={"a": "A"})',
            b'@task(inputs={"a": "A"}, after=["D"])',
            fixed,
        ),
    ):
        case.edit.write_bytes(replace_once(case.repaired, old, new))
        check_decision(case.preview(label), revision, receipts, actions)
        case.unchanged(retained, imports, effects)
    case.edit.write_bytes(case.repaired)

    sdk = [python, "-I", "-c", SDK]
    sdk_repair = [*sdk, case.edit, case.db]
    dry = case.preview("CLI repair preview")
    check_decision(dry, revision, receipts, fixed)
    require(
        json.loads(case.invoke("SDK repair preview", [*sdk_repair, "--dry-run"])) == dry,
        "CLI and SDK repair previews disagree",
    )
    case.unchanged(retained, imports, effects)

    runs = {}
    revisions = set()
    for run, argv in (
        ("repaired-cli", [*case.cli, "--run-id", "repaired-cli"]),
        ("repaired-sdk", [*sdk_repair, "repaired-sdk"]),
    ):
        executed = json.loads(case.invoke(f"execute {run}", argv))
        require(executed["decision"] == dry["decision"], "execution disagreed with preview")
        # B asserts it received A's retained False although A would now
        # return True: A is bound, not recomputed.
        check_engine_run(executed["report"], {
            "A": ("succeeded", False), "B": ("succeeded", 41),
            "C": ("succeeded", 42), "D": ("succeeded", -9),
        })
        effects["B"] += 1
        effects["C"] = effects.get("C", 0) + 1
        check_effects(case.cwd, effects)
        linked_revision, _ = check_linked_facts(
            store, run, identity, revision, receipts, ["B", "C"], ["A", "D"]
        )
        require(linked_revision != revision, "the repair kept the original revision")
        revisions.add(linked_revision)
        runs[run] = executed["report"]
    require(len(revisions) == 1, "the same repair produced two revisions")
    durable = snapshot(case.db)

    imports = case.imports.read_bytes()
    case.source.unlink()
    case.edit.unlink()
    for run, report in ((PARENT, original), *runs.items()):
        case.observe(run, report, [flow, "inspect", "--db", case.db, "--run-id", run])
        case.observe(run, report, [*sdk, "inspect", case.db, run])
    case.unchanged(durable, imports, effects)


def check_uncertain(root, flow, env):
    from concurrent.futures import ThreadPoolExecutor
    from time import monotonic, sleep

    case = Case(root, flow, env, "uncertain", held=True)
    lost = case.cwd / "lose-b"
    lost.touch()
    with ThreadPoolExecutor(max_workers=1) as executor:
        live = executor.submit(case.seed, code=1)
        try:
            deadline = monotonic() + 20
            while not (case.cwd / "B.effect").exists():
                require(monotonic() < deadline and not live.done(), "B never started")
                sleep(0.02)
            ack = json.loads(case.invoke(
                "cancel live B",
                [flow, "cancel", "B", "--db", case.db, "--run-id", PARENT],
            ))
            require(ack["outcome"] == "held_for_recovery", f"B was not held: {ack}")
        finally:
            (case.cwd / "release").touch()
        live.result()
    inspect = [flow, "inspect", "--db", case.db, "--run-id", PARENT]
    original = json.loads(case.invoke("inspect uncertain B", inspect))
    require(
        original["tasks"]["B"]["state"] == "held"
        and original["tasks"]["C"]["state"] == "waiting",
        "seed did not retain uncertain B and its waiting C",
    )
    effects = {"A": 1, "B": 1, "D": 1}
    check_effects(case.cwd, effects)
    imports = case.imports.read_bytes()
    retained = snapshot(case.db)
    lost.unlink()
    for mode in (["--dry-run"], ["--run-id", "repaired"]):
        require(
            not case.invoke("repair of held B", [*case.cli, *mode], code=2,
                            error="RERUN_UNCERTAIN"),
            "repair of held B returned a report",
        )
    case.unchanged(retained, imports, effects)
    case.source.unlink()
    case.edit.unlink()
    case.observe(PARENT, original, inspect)
    case.unchanged(retained, imports, effects)


def check_native_declaration_mismatch(root, flow, python, env):
    case = Case(root, flow, env, "native-plan-mismatch")
    # Refuse a wire graph that disagrees with source on an unselected branch.
    driver = """
import json, subprocess, sys
from pathlib import Path
from flow_sdk.local import _NATIVE, plan
source, edit, db, target = map(Path, sys.argv[1:])
frame = plan(source)
frame['source'] = source.read_text(encoding='utf-8')
common = ['--python', sys.executable, '--workers', '1']
def native(args):
    return subprocess.run([_NATIVE, *args, *common], input=json.dumps(frame).encode(),
                          capture_output=True, timeout=15)
seed = native(['run', '--db', db, '--run', 'parent'])
assert seed.returncode == 1
assert json.loads(seed.stdout)['tasks']['D']['state'] == 'succeeded'
before = Path('source-imports').read_bytes()
next(task for task in frame['tasks'] if task['name'] == 'D')['after'] = ['A']
invalid = b'invalid version-1 DAG request'
refused = native(['run', '--db', target])
assert refused.returncode == 2 and not refused.stdout and invalid in refused.stderr
frame['source'] = edit.read_text(encoding='utf-8')
for mode in (['--dry-run'], ['--run', 'fixed']):
    refused = native(['rerun', '--parent', 'parent', '--db', db, '--from', 'B', *mode])
    assert refused.returncode == 2 and not refused.stdout
    assert invalid in refused.stderr
assert Path('source-imports').read_bytes() == before
"""
    target = case.cwd / "mismatch.sqlite"
    case.invoke(
        "native source declaration mismatch",
        [python, "-I", "-c", driver, case.source, case.edit, case.db, target],
    )
    require(
        not list(case.cwd.glob("mismatch.sqlite*")), "mismatched graph created a target"
    )
    check_effects(case.cwd, {"A": 1, "B": 1, "D": 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-repair-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            check_repair(root, flow, python, env)
            check_uncertain(root, flow, env)
            check_native_declaration_mismatch(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary repair (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary repair (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
