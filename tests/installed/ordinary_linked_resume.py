"""Resume installed SQLite linked targets after losing their native runner."""

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, command, require
from ordinary_cancel import check_ack
from ordinary_repair import replace_once, snapshot
from ordinary_rerun import check_plan, facts, install
from ordinary_resume import lose_runner

OLD_TAIL = b"""\
    if Path("fail-original").exists():
        raise ValueError("original consumer deliberately fails")
    return 41
"""
NEW_TAIL = b"    return 73\n"

SDK = """\
import json
import sys

from flow_sdk.local import LocalCommandError, LocalRunIncomplete, inspect, resume_linked

if sys.argv[1] == "inspect":
    print(json.dumps(inspect(sys.argv[2])))
else:
    original, target, *edit = sys.argv[1:]
    try:
        report = resume_linked(original, target, repair_source=edit[0] if edit else None)
    except LocalRunIncomplete as error:
        print(json.dumps(error.report))
        sys.exit(1)
    except LocalCommandError as error:
        print(error, file=sys.stderr)
        sys.exit(2)
    print(json.dumps(report))
"""


def check_effects(cwd, counts, *, interrupted):
    expected = {name: (name.encode() + b"\n") * n for name, n in counts.items()}
    if interrupted:
        expected.update(b_held=b"once\n", late_return=b"once\n")
    actual = {path.stem: path.read_bytes() for path in cwd.glob("*.effect")}
    require(actual == expected, f"unexpected or repeated task effects: {actual}")


def check_linked_resume(root, flow, python, env, *, repaired):
    cwd = root / ("repaired" if repaired else "unrepaired")
    cwd.mkdir()
    operator = cwd / "operator"
    operator.mkdir()
    source, edit = cwd / "original.py", cwd / "edited.py"
    parent, target = cwd / "parent.sqlite", cwd / "target.sqlite"
    exact = (FIXTURES / "linked_resume.py").read_bytes()
    edited = replace_once(exact, OLD_TAIL, NEW_TAIL)
    source.write_bytes(exact)
    edit.write_bytes(edited)
    if repaired:
        (cwd / "fail-original").touch()  # Remains set through continuation.

    def invoke(label, argv, *, code=0, at=cwd):
        return command(label, argv, at, env, code=code)

    sdk = [python, "-I", "-c", SDK]
    repaired_source = ["--repair-source", edit] if repaired else []
    resume = [flow, "resume-linked", source, "--db", target, "--workers", "2"]
    sdk_resume = [*sdk, source, target]
    inspect = [flow, "inspect", "--db", target]
    retained = {
        "a_accepted": ("succeeded", None),
        "b_held": ("held", NO_VALUE),
        "c_held_child": ("blocked", NO_VALUE),
        "d_cancelled": ("cancelled", NO_VALUE),
        "e_cancelled_child": ("blocked", NO_VALUE),
    }
    pending = dict.fromkeys(("z_consumer", "zz_child"), ("pending", NO_VALUE))
    selected = sorted(retained.keys() | pending.keys())
    original = invoke(
        "run parent",
        [flow, "run", source, "--db", parent],
        code=1 if repaired else 0,
    )
    check_report(
        original,
        {
            "a_accepted": retained["a_accepted"],
            "b_held": ("succeeded", 17),
            "c_held_child": ("succeeded", None),
            "d_cancelled": ("succeeded", 18),
            "e_cancelled_child": ("succeeded", None),
            "p_retained": ("succeeded", False),
            "z_consumer": ("failed", NO_VALUE) if repaired else ("succeeded", 41),
            "zz_child": ("blocked", NO_VALUE) if repaired else ("succeeded", 42),
        },
    )
    effects = dict.fromkeys(
        (
            "a_accepted",
            "c_held_child",
            "d_cancelled",
            "e_cancelled_child",
            "p_retained",
            "z_consumer",
        ),
        1,
    )
    if not repaired:
        effects["zz_child"] = 1
    check_effects(cwd, effects, interrupted=False)
    imports = cwd / "source-imports"
    imported = imports.read_bytes()
    parent_bytes = snapshot(parent)
    identity, run, revision, parent_receipts = facts(parent)
    missing = cwd / "missing.sqlite"
    invalid = cwd / "invalid.sqlite"
    invalid.write_bytes(b"not a RustFlow store\n")
    for label, db in (("unlinked", parent), ("missing", missing), ("invalid", invalid)):
        require(
            not invoke(
                f"refuse {label} target",
                [flow, "resume-linked", source, "--db", db],
                code=2,
            ),
            f"{label} target refusal returned a report",
        )
    require(not list(cwd.glob(f"{missing.name}*")), "refusal created a missing target")
    require(
        invalid.read_bytes() == b"not a RustFlow store\n"
        and list(cwd.glob(f"{invalid.name}*")) == [invalid],
        "refusal modified an invalid target",
    )
    require(imports.read_bytes() == imported, "target refusal imported source")
    require(snapshot(parent) == parent_bytes, "target refusal wrote to the parent")
    check_effects(cwd, effects, interrupted=False)

    rerun = [
        flow,
        "rerun",
        source,
        "--from-db",
        parent,
        "--workers",
        "1",
        *(item for name in selected for item in ("--task", name)),
    ]
    if repaired:
        rerun.extend(["--repair-task", "z_consumer", *repaired_source])
    dry = json.loads(invoke("plan linked target", [*rerun, "--dry-run"]))
    lineage = dry["rerun"]
    base_dry = {**dry, "rerun": lineage.copy()}
    repair = base_dry["rerun"].pop("repair", None)
    check_plan(
        base_dry,
        identity,
        revision,
        selected,
        {"z_consumer": {"p_retained": parent_receipts["p_retained"]}},
    )
    require(
        repair
        == (
            {
                "task": "z_consumer",
                "source_digest": "sha256:" + hashlib.sha256(edited).hexdigest(),
            }
            if repaired
            else None
        ),
        "wrong repair pin in preview",
    )

    def hold():
        for name, disposition in (
            ("d_cancelled", "cancelled_before_dispatch"),
            ("b_held", "held"),
        ):
            check_ack(
                invoke(
                    f"cancel {name}",
                    [flow, "cancel", name, "--db", target],
                    at=operator,
                ),
                name,
                disposition,
            )

    # One worker accepts a_accepted, then stops in b_held before either of
    # the later independent roots can dispatch. Fence b_held and kill only the
    # native coordinator while the body is still behind the closed gate.
    (cwd / "gate").touch()
    lose_runner([*rerun, "--db", target], cwd, env, flow, hold)
    (cwd / "gate").unlink()
    (cwd / "different-value").touch()  # Recomputing either prerequisite is now wrong.
    effects["a_accepted"] += 1
    check_effects(cwd, effects, interrupted=True)
    require(snapshot(parent) == parent_bytes, "linked launch changed original history")
    # Remove the parent and its sidecars before any linked continuation.
    for path in cwd.glob(f"{parent.name}*"):
        path.unlink()

    def check_linked(stdout, expected):
        report = json.loads(stdout)
        task_report = report.copy()
        require(task_report.pop("rerun") == lineage, "linked lineage changed")
        check_report(json.dumps(task_report), expected)
        return report

    before = snapshot(target)
    interrupted = check_linked(
        invoke("inspect interrupted target", inspect, at=operator),
        {**retained, **pending},
    )
    target_identity, target_run, target_revision, receipts = facts(target)
    require(
        target_identity["namespace"] == identity["namespace"]
        and target_identity["incarnation"] != identity["incarnation"]
        and target_run == run
        and target_revision == lineage["revision"]
        and receipts.keys() == {"a_accepted"},
        "interrupted target did not retain its own accepted receipt and identity",
    )
    require(snapshot(target) == before, "inspection wrote to the interrupted target")
    imported = imports.read_bytes()

    def refuse(label, argv):
        require(not invoke(label, argv, code=2), f"{label}: unexpected report")
        require(snapshot(target) == before, f"{label}: mutated target")
        require(imports.read_bytes() == imported, f"{label}: imported task source")
        check_effects(cwd, effects, interrupted=True)

    refuse(
        "ordinary resume still refuses linked target",
        [flow, "resume", source, "--db", target],
    )
    refuse(
        "PostgreSQL requires an explicit connection setting",
        [flow, "resume-linked", source, "--postgres"],
    )
    source.unlink()
    refuse("missing original", [*resume, *repaired_source])
    source.write_bytes(exact + b"\n# declaration-preserving byte drift\n")
    refuse("changed original", [*resume, *repaired_source])
    source.write_bytes(exact)
    if repaired:
        refuse("missing repair argument", resume)
        edit.unlink()
        refuse("missing edited file", [*resume, *repaired_source])
        # A different valid body-only repair must not become a new pin here.
        edit.write_bytes(replace_once(edited, NEW_TAIL, b"    return 74\n"))
        refuse("changed repair", [*sdk_resume, edit])
        edit.write_bytes(edited)
    else:
        refuse(
            "unexpected repair for unrepaired target",
            [*resume, "--repair-source", edit],
        )

    finished = 73 if repaired else 41
    expected = {
        **retained,
        "z_consumer": ("succeeded", finished),
        "zz_child": ("succeeded", finished + 1),
    }
    continuation = [*sdk_resume, edit] if repaired else resume
    if repaired:
        resumed = check_linked(
            invoke("resume linked target", continuation, code=1), expected
        )
    else:
        with ThreadPoolExecutor(max_workers=2) as workers:
            calls = [
                workers.submit(invoke, "concurrent linked resume", continuation, code=1)
                for _ in range(2)
            ]
            resumed, peer = [check_linked(call.result(), expected) for call in calls]
        require(resumed == peer, "concurrent resumes disagreed on accepted state")
    require(
        all(resumed["tasks"][name] == interrupted["tasks"][name] for name in retained),
        "resume changed an accepted task or a cancellation barrier",
    )
    for name in pending:
        effects[name] = effects.get(name, 0) + 1
    check_effects(cwd, effects, interrupted=True)
    require(
        imports.read_bytes().startswith(imported + b"imported\n"),
        "resume ran no worker source",
    )
    final_identity, final_run, final_revision, final_receipts = facts(target)
    require(
        (final_identity, final_run, final_revision)
        == (target_identity, target_run, target_revision)
        and final_receipts.keys() == {"a_accepted", *pending}
        and final_receipts["a_accepted"] == receipts["a_accepted"],
        "resume replaced target identity or changed prior acceptance",
    )

    source.unlink()
    edit.unlink()
    durable = snapshot(target)
    imported = imports.read_bytes()
    for reader in (inspect, [*sdk, "inspect", target]):
        require(
            check_linked(
                invoke("inspect without either source", reader, at=operator), expected
            )
            == resumed,
            "source-free report did not retain resumed state and lineage",
        )
    require(snapshot(target) == durable, "final inspection wrote to the target")
    require(imports.read_bytes() == imported, "final inspection imported source")
    require(not any(operator.iterdir()), "operator commands created local files")
    require(not list(cwd.glob(f"{parent.name}*")), "continuation recreated its parent")
    check_effects(cwd, effects, interrupted=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-linked-resume-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            check_linked_resume(root, flow, python, env, repaired=True)
            check_linked_resume(root, flow, python, env, repaired=False)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(
            f"FAIL installed ordinary linked resume (SQLite): {error}", file=sys.stderr
        )
        return 1

    print(f"PASS installed ordinary linked resume (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
