"""Verify one-task selected repair using an exact installed SQLite wheel."""

import argparse
import hashlib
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
    check_report,
    command,
    db_snapshot,
    require,
)
from ordinary_rerun import check_effects, facts, install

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

from flow_sdk.local import inspect, rerun

if sys.argv[1] == "inspect":
    report = inspect(sys.argv[2])
else:
    source, original, edit, target = sys.argv[1:]
    options = {"dry_run": True} if target == "--dry-run" else {"db": target}
    report = rerun(
        source, original, ["B"], include_downstream=True,
        repair_task="B", repair_source=edit, **options,
    )
print(json.dumps(report))
"""


def replace_once(source, old, new):
    require(source.count(old) == 1, f"fixture edit is not unique: {old!r}")
    return source.replace(old, new, 1)


def snapshot(db):
    return db_snapshot(db, ignore_empty_wal=True)


class Case:
    def __init__(self, root, flow, env, name):
        self.cwd = root / name
        self.cwd.mkdir()
        self.root, self.flow, self.env = root, flow, env
        self.source = self.cwd / "original.py"
        self.edit = self.cwd / "edited.py"
        self.parent = self.cwd / "original.sqlite"
        self.imports = self.cwd / "source-imports"
        original = (FIXTURES / "repair.py").read_bytes()
        self.source.write_bytes(original)
        self.repaired = replace_once(original, OLD_BODY, NEW_BODY)
        self.edit.write_bytes(self.repaired)
        self.cli = [
            flow,
            "rerun",
            self.source,
            "--from-db",
            self.parent,
            "--task",
            "B",
            "--include-downstream",
            "--repair-task",
            "B",
            "--repair-source",
            self.edit,
        ]

    def invoke(self, label, argv, *, code=0):
        return command(label, argv, self.cwd, self.env, code=code)

    def seed(self, *, code):
        return self.invoke(
            "seed original run",
            [self.flow, "run", self.source, "--db", self.parent],
            code=code,
        )

    def reject(self, label, target):
        for args in (["--dry-run"], ["--db", target]):
            require(
                not self.invoke(label, [*self.cli, *args], code=2),
                f"{label} returned a report",
            )
            require(
                not list(self.cwd.glob(f"{target.name}*")), f"{label} touched target"
            )

    def observe(self, db, expected, argv):
        actual = command("source-free inspect", argv, self.root, self.env)
        require(json.loads(actual) == expected, f"inspect changed {db.name} report")
        require(not (self.root / "source-imports").exists(), "inspect imported source")
        check_effects(self.root, {})

    def unchanged(self, retained, imports, effects):
        require(snapshot(self.parent) == retained, "original history changed")
        require(self.imports.read_bytes() == imports, "unexpected module execution")
        check_effects(self.cwd, effects)


def check_repair(root, flow, python, env):
    case = Case(root, flow, env, "failed")
    original = case.seed(code=1)
    check_report(
        original,
        {
            "A": ("succeeded", False),
            "B": ("failed", NO_VALUE),
            "C": ("blocked", NO_VALUE),
            "D": ("succeeded", -9),
        },
    )
    effects = {"A": 1, "B": 1, "D": 1}
    check_effects(case.cwd, effects)
    imports = case.imports.read_bytes()
    require(imports, "import probe did not observe original execution")
    retained = snapshot(case.parent)
    identity, run, revision, receipts = facts(case.parent)
    require(receipts.keys() == {"A", "D"}, "unexpected original accepted successes")
    (case.cwd / "recompute-A").touch()  # A would now return True, not False.

    cli_target = case.cwd / "repaired-cli.sqlite"
    sdk_target = case.cwd / "repaired-sdk.sqlite"
    for label, old, new in (
        ("changed producer", b'return Path("recompute-A").exists()', b"return False"),
        (
            "changed helper",
            b'effect.write(name + "\\n")',
            b'effect.write(name + "!\\n")',
        ),
        (
            "changed contract",
            b'@task(inputs={"a": "A"})',
            b'@task(inputs={"a": "A"}, after=["D"])',
        ),
    ):
        case.edit.write_bytes(replace_once(case.repaired, old, new))
        case.reject(label, cli_target)
        case.unchanged(retained, imports, effects)
    case.edit.write_bytes(case.repaired)

    sdk = [python, "-I", "-c", SDK]
    sdk_repair = [*sdk, case.source, case.parent, case.edit]
    dry = json.loads(case.invoke("CLI repair preview", [*case.cli, "--dry-run"]))
    lineage = dry["rerun"]
    proposed = lineage["revision"]
    require(
        isinstance(proposed, str) and proposed and proposed != revision,
        "repair did not propose a fresh revision",
    )
    require(
        type(dry["version"]) is int
        and dry
        == {
            "version": 1,
            "rerun": {
                "parent": identity,
                "parent_revision": revision,
                "revision": proposed,
                "selected": ["B", "C"],
                "reused": {"B": {"A": receipts["A"]}},
                "repair": {
                    "task": "B",
                    "source_digest": "sha256:"
                    + hashlib.sha256(case.repaired).hexdigest(),
                },
            },
        },
        f"unexpected repair preview or retained receipt: {dry}",
    )
    require(
        json.loads(case.invoke("SDK repair preview", [*sdk_repair, "--dry-run"]))
        == dry,
        "CLI and SDK repair previews disagree",
    )
    require(not list(case.cwd.glob("repaired-*.sqlite*")), "preview touched a target")
    case.unchanged(retained, imports, effects)

    targets = {}
    incarnations = {identity["incarnation"]}
    for db, argv in (
        (cli_target, [*case.cli, "--db", cli_target]),
        (sdk_target, [*sdk_repair, sdk_target]),
    ):
        executed = json.loads(case.invoke(f"execute {db.stem}", argv))
        task_report = executed.copy()
        require(task_report.pop("rerun") == lineage, "execution disagreed with preview")
        check_report(
            json.dumps(task_report), {"B": ("succeeded", 41), "C": ("succeeded", 42)}
        )
        effects["B"] += 1
        effects["C"] = effects.get("C", 0) + 1
        check_effects(case.cwd, effects)
        target_identity, target_run, target_revision, target_receipts = facts(db)
        require(
            target_run == run
            and target_revision == proposed
            and target_identity["namespace"] == identity["namespace"]
            and target_identity["incarnation"] not in incarnations
            and target_receipts.keys() == {"B", "C"},
            "unexpected linked target identity or accepted receipts",
        )
        incarnations.add(target_identity["incarnation"])
        targets[db] = (executed, snapshot(db))

    imports = case.imports.read_bytes()
    case.source.unlink()
    case.edit.unlink()
    case.observe(
        case.parent, json.loads(original), [flow, "inspect", "--db", case.parent]
    )
    for db, (report, durable) in targets.items():
        case.observe(db, report, [flow, "inspect", "--db", db])
        case.observe(db, report, [*sdk, "inspect", db])
        require(snapshot(db) == durable, "inspect changed repaired history")
    case.unchanged(retained, imports, effects)


def check_uncertain(root, flow, env):
    case = Case(root, flow, env, "uncertain")
    lost = case.cwd / "lose-b"
    lost.touch()
    case.seed(code=2)
    inspect = [flow, "inspect", "--db", case.parent]
    original = json.loads(case.invoke("inspect uncertain B", inspect))
    require(
        original["tasks"]["B"]["status"] == "held"
        and original["tasks"]["C"]["status"] == "blocked",
        "seed did not retain uncertain B and blocked C",
    )
    effects = {"A": 1, "B": 1}
    # The runner may stop before independent D is dispatched after B's loss.
    if (case.cwd / "D.effect").exists():
        effects["D"] = 1
    check_effects(case.cwd, effects)
    imports = case.imports.read_bytes()
    retained = snapshot(case.parent)
    lost.unlink()
    case.reject("repair of held B", case.cwd / "repaired.sqlite")
    case.unchanged(retained, imports, effects)
    case.source.unlink()
    case.edit.unlink()
    case.observe(case.parent, original, inspect)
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
seed = native(['run', '--db', db])
assert seed.returncode == 1
assert json.loads(seed.stdout)['tasks']['D']['status'] == 'succeeded'
before = Path('source-imports').read_bytes()
next(task for task in frame['tasks'] if task['name'] == 'D')['after'] = ['A']
invalid = b'invalid version-1 ordinary DAG request'
refused = native(['run', '--db', target])
assert refused.returncode == 2 and not refused.stdout and invalid in refused.stderr
frame['repair_source'] = edit.read_text(encoding='utf-8')
refused = native(['rerun', '--from-db', db, '--db', target, '--task', 'B', '--repair-task', 'B'])
assert refused.returncode == 2 and not refused.stdout
assert invalid in refused.stderr
assert Path('source-imports').read_bytes() == before
"""
    target = case.cwd / "mismatch.sqlite"
    case.invoke(
        "native source declaration mismatch",
        [python, "-I", "-c", driver, case.source, case.edit, case.parent, target],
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
