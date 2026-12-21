"""Resume installed SQLite linked engine runs after losing their native runner."""

import argparse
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
from ordinary_rerun import EngineStore, check_decision, check_linked_facts, install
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

from flow_sdk.local import LocalCommandError, LocalRunIncomplete, inspect_run, resume

if sys.argv[1] == "inspect":
    print(json.dumps(inspect_run(sys.argv[3], sys.argv[2])))
else:
    source, db, run = sys.argv[1:]
    try:
        report = resume(source, db, run_id=run, workers=2)
    except LocalRunIncomplete as error:
        print(json.dumps(error.report))
        sys.exit(1)
    except LocalCommandError as error:
        print(error, file=sys.stderr)
        sys.exit(2)
    print(json.dumps(report))
"""
PARENT, LINKED = "parent", "linked"


def check_effects(cwd, counts, *, interrupted):
    expected = {name: (name.encode() + b"\n") * n for name, n in counts.items()}
    if interrupted:
        expected.update(b_held=b"once\n", late_return=b"once\n")
    actual = {path.stem: path.read_bytes() for path in cwd.glob("*.effect")}
    require(actual == expected, f"unexpected or repeated task effects: {actual}")


def check_linked_resume(root, flow, python, env, *, repaired):
    """A linked engine run that lost its runner continues with `resume
    --run-id`: from the run's own source (the code fix when repaired), with
    its own and its bound receipts, and nothing accepted runs again."""
    cwd = root / ("repaired" if repaired else "unrepaired")
    cwd.mkdir()
    operator = cwd / "operator"
    operator.mkdir()
    source, edit = cwd / "original.py", cwd / "edited.py"
    db = cwd / "engine.sqlite"
    exact = (FIXTURES / "linked_resume.py").read_bytes()
    edited = replace_once(exact, OLD_TAIL, NEW_TAIL)
    source.write_bytes(exact)
    edit.write_bytes(edited)
    if repaired:
        (cwd / "fail-original").touch()  # Remains set through continuation.
    # The linked run's own source: the code fix when repaired.
    linked_source = edit if repaired else source
    store = EngineStore(cwd, env)

    def invoke(label, argv, *, code=0, at=cwd, error=None):
        return command(label, argv, at, env, code=code, error=error)

    sdk = [python, "-I", "-c", SDK]
    resume = [flow, "resume", linked_source, "--db", db, "--run-id", LINKED, "--workers", "2"]
    sdk_resume = [*sdk, linked_source, db, LINKED]
    inspect = [flow, "inspect", "--db", db, "--run-id", LINKED]
    retained = {
        "a_accepted": ("succeeded", None),
        "b_held": ("held", NO_VALUE),
        "c_held_child": ("blocked", NO_VALUE),
        "d_cancelled": ("cancelled", NO_VALUE),
        "e_cancelled_child": ("blocked", NO_VALUE),
        "p_retained": ("succeeded", False),
    }
    pending = dict.fromkeys(("z_consumer", "zz_child"), ("pending", NO_VALUE))
    selected = sorted(retained.keys() - {"p_retained"} | pending.keys())
    original = invoke(
        "run parent",
        [flow, "run", source, "--db", db, "--run-id", PARENT],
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
    parent_bytes = snapshot(db)
    identity, revision, parent_receipts, _ = store.facts(PARENT)
    missing = cwd / "missing.sqlite"
    invalid = cwd / "invalid.sqlite"
    invalid.write_bytes(b"not a RustFlow store\n")
    for label, argv in (
        ("unknown run", [flow, "resume", source, "--db", db, "--run-id", "nope"]),
        ("missing store", [flow, "resume", source, "--db", missing, "--run-id", LINKED]),
        ("invalid store", [flow, "resume", source, "--db", invalid, "--run-id", LINKED]),
    ):
        require(
            not invoke(f"refuse {label}", argv, code=2), f"{label} refusal returned a report"
        )
    require(not list(cwd.glob(f"{missing.name}*")), "refusal created a missing store")
    require(
        invalid.read_bytes() == b"not a RustFlow store\n"
        and list(cwd.glob(f"{invalid.name}*")) == [invalid],
        "refusal modified an invalid store",
    )
    require(imports.read_bytes() == imported, "refusal imported source")
    require(snapshot(db) == parent_bytes, "refusal wrote to the deployment")
    check_effects(cwd, effects, interrupted=False)

    rerun = [
        flow, "rerun", linked_source, "--db", db, "--parent", PARENT, "--slots", "1",
        *(item for name in selected for item in ("--from", name)),
    ]
    dry = json.loads(invoke("plan linked run", [*rerun, "--dry-run"]))
    check_decision(dry, revision, parent_receipts, {
        **{name: ("run", "selected") for name in selected},
        "p_retained": ("bind", "reused"),
    })

    def hold():
        for name, disposition in (
            ("d_cancelled", "cancelled_before_dispatch"),
            ("b_held", "held"),
        ):
            check_ack(
                invoke(
                    f"cancel {name}",
                    [flow, "cancel", name, "--db", db, "--run-id", LINKED],
                    at=operator,
                ),
                name,
                disposition,
            )

    # One worker accepts a_accepted, then stops in b_held before either of
    # the later independent roots can dispatch. Fence b_held and kill only the
    # native coordinator while the body is still behind the closed gate.
    (cwd / "gate").touch()
    lose_runner([*rerun, "--run-id", LINKED], cwd, env, flow, hold)
    (cwd / "gate").unlink()
    (cwd / "different-value").touch()  # Recomputing either prerequisite is now wrong.
    effects["a_accepted"] += 1
    check_effects(cwd, effects, interrupted=True)
    require(store.facts(PARENT)[2] == parent_receipts, "linked launch changed the parent")

    before = snapshot(db)
    interrupted = json.loads(invoke("inspect interrupted run", inspect, at=operator))
    check_report(json.dumps(interrupted), {**retained, **pending})
    linked_revision, receipts = check_linked_facts(
        store, LINKED, identity, revision, parent_receipts, ["a_accepted"], ["p_retained"]
    )
    require(
        (linked_revision == revision) is not repaired,
        "the linked run's revision does not follow its source",
    )
    require(snapshot(db) == before, "inspection wrote to the interrupted run")
    imported = imports.read_bytes()

    def refuse(label, argv, error=None):
        require(not invoke(label, argv, code=2, error=error), f"{label}: unexpected report")
        require(snapshot(db) == before, f"{label}: mutated the deployment")
        require(imports.read_bytes() == imported, f"{label}: imported task source")
        check_effects(cwd, effects, interrupted=True)

    refuse(
        "PostgreSQL requires an explicit connection setting",
        [flow, "resume", linked_source, "--postgres", "--run-id", LINKED],
    )
    linked_source.unlink()
    refuse("missing source", resume)
    linked_bytes = edited if repaired else exact
    linked_source.write_bytes(linked_bytes + b"\n# declaration-preserving byte drift\n")
    refuse("changed source", resume, "ENGINE_RESUME_MISMATCH")
    linked_source.write_bytes(linked_bytes)
    other = source if repaired else edit
    refuse(
        "another source", [flow, "resume", other, "--db", db, "--run-id", LINKED],
        "ENGINE_RESUME_MISMATCH",
    )
    if repaired:
        # A different valid body-only repair is another plan revision.
        edit.write_bytes(replace_once(edited, NEW_TAIL, b"    return 74\n"))
        refuse("changed repair", sdk_resume)
        edit.write_bytes(edited)

    finished = 73 if repaired else 41
    expected = {
        **retained,
        "c_held_child": ("waiting", NO_VALUE),
        "e_cancelled_child": ("upstream_failed", NO_VALUE),
        "z_consumer": ("succeeded", finished),
        "zz_child": ("succeeded", finished + 1),
    }

    def check_final(stdout):
        report = json.loads(stdout)
        for name, (state, value) in expected.items():
            if state in ("waiting", "upstream_failed"):
                require(report["tasks"][name]["state"] == state, f"{name}: not {state}")
                expected[name] = ("blocked", value)
        check_report(stdout, expected)
        return report

    if repaired:
        resumed = check_final(invoke("resume linked run", sdk_resume, code=1))
    else:
        with ThreadPoolExecutor(max_workers=2) as workers:
            calls = [
                workers.submit(invoke, "concurrent linked resume", resume, code=1)
                for _ in range(2)
            ]
            resumed, peer = [check_final(call.result()) for call in calls]
        require(resumed == peer, "concurrent resumes disagreed on accepted state")
    require(
        all(
            resumed["tasks"][name] == interrupted["tasks"][name]
            for name in ("a_accepted", "b_held", "d_cancelled", "p_retained")
        ),
        "resume changed an accepted task, a hold or a cancellation",
    )
    for name in pending:
        effects[name] = effects.get(name, 0) + 1
    check_effects(cwd, effects, interrupted=True)
    require(
        imports.read_bytes().startswith(imported + b"imported\n"),
        "resume ran no worker source",
    )
    final_revision, final_receipts = check_linked_facts(
        store, LINKED, identity, revision, parent_receipts,
        ["a_accepted", *pending], ["p_retained"],
    )
    require(
        final_revision == linked_revision
        and final_receipts["a_accepted"] == receipts["a_accepted"],
        "resume replaced the run's revision or changed a prior acceptance",
    )

    source.unlink()
    edit.unlink()
    durable = snapshot(db)
    imported = imports.read_bytes()
    for reader in (inspect, [*sdk, "inspect", db, LINKED]):
        require(
            json.loads(invoke("inspect without either source", reader, at=operator))
            == resumed,
            "source-free report did not retain resumed state",
        )
    require(snapshot(db) == durable, "final inspection wrote to the deployment")
    require(imports.read_bytes() == imported, "final inspection imported source")
    require(not any(operator.iterdir()), "operator commands created local files")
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
