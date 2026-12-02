"""Verify failure-tolerant, control-only joins against an installed SQLite wheel."""

import argparse
import json
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from control_dag import (
    DELAY_MS,
    PATH_SENTINEL,
    SOURCE_SENTINEL,
    case,
    install_import_probe,
    native_probe,
    storage_for,
    with_import_probe,
)
from local_preview import NO_VALUE, ROOT, check_report, require
from ordinary_retry import now_ms, pending, wait_until_eligible
from postgres_preview import DSN, Journey

JOIN = 'after=["b_parent", "a_parent"], trigger_rule="all_done"'
SECRET = "G1_SENTINEL_EXCEPTION_81C2E9"  # Already guarded by the shared probes.
FAIL = f'raise ValueError("{SECRET}")'
RETRY = "raise RetryTask()"
UNSUPPORTED = "all_done execution requires unconfigured scalar SQLite run or resume"

DAG = f'''\
"""{SOURCE_SENTINEL}"""
import os
from pathlib import Path
from flow_sdk.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task
def a_parent():
    record("a_parent")
    return False


@task
def b_parent():
    record("b_parent")
    {FAIL}


@task({JOIN})
def cleanup():
    record("cleanup")
    return None


@task(after=["a_parent", "b_parent"])
def required_success():
    record("required_success")


@task(inputs={{"left": "a_parent", "right": "b_parent"}})
def data_consumer(left, right):
    record("data_consumer")
'''

MATERIALIZE = (
    DAG[: DAG.index("@task\ndef a_parent")]
    + """\
@task(assets=["example:result"])
def producer():
    record("producer")
    return b"example"


@task(after=["producer"], trigger_rule="all_done")
def cleanup():
    record("cleanup")
"""
)

FAILED = ("failed", NO_VALUE)
BLOCKED = ("blocked", NO_VALUE)
PENDING = ("pending", NO_VALUE)
HELD = ("held", NO_VALUE)


def receipts(db):
    # Retained native receipts are not exposed by the report. Do not create or
    # patch scheduler state, and verify a failure never carries a result bundle.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        rows = conn.execute(
            "SELECT task, commit_id, digest, succeeded, bundle FROM accepted"
        )
        return {
            name: (commit, digest, succeeded, bundle)
            for name, commit, digest, succeeded, bundle in rows
        }


def check_receipts(db, expected):
    rows = receipts(db)
    require(rows.keys() == expected.keys(), "unexpected accepted native tasks")
    for name, accepted in expected.items():
        commit, digest, succeeded, bundle = rows[name]
        require(
            commit
            and digest
            and succeeded == accepted
            and (bundle is not None) == accepted,
            f"{name}: wrong native receipt or result presence",
        )
    return rows


def check_effects(cwd, attempts, *, joined):
    expected = {"a_parent": "a_parent\n", "b_parent": "b_parent\n" * attempts}
    if joined:
        expected["cleanup"] = "cleanup\n"
    actual = {path.stem: path.read_text() for path in cwd.glob("*.effect")}
    require(actual == expected, "unexpected task effects or repeated execution")


def check_case(journey, name):
    retry = name in ("retry_exhausts", "retry_succeeds")
    succeeds = name == "retry_succeeds"
    held = name == "held"
    cwd, source = case(journey, name)
    storage, env, snapshot = storage_for(journey, cwd, False)
    db = storage[1]

    dag = DAG
    if retry:
        dag = dag.replace(
            "@task\ndef b_parent",
            f'@task(retry={{"delay_ms": {DELAY_MS}}})\ndef b_parent',
        )
        if succeeds:
            # In this case the definitive failure is already accepted before
            # the other parent succeeds; it must not alone release cleanup.
            dag = dag.replace("return False", FAIL).replace(
                f'    record("b_parent")\n    {FAIL}',
                f'    record("b_parent")\n    if Path("ready").is_file():\n'
                f"        return False\n    {RETRY}",
            )
        else:
            dag = dag.replace(FAIL, RETRY)
    elif held:
        dag = dag.replace(FAIL, "os._exit(23)")
    source.write_text(dag, encoding="utf-8")

    def invoke(label, *argv, code=0, error=None):
        return journey.command(
            label, [journey.flow, *argv], cwd=cwd, env=env, code=code, error=error
        )

    def reopen(report):
        before = snapshot()
        for token in journey.sentinels:
            require(
                all(token.encode() not in data for data in before.values()),
                "source or diagnostics leaked into retained run files",
            )
        source.unlink()
        actual = invoke("source-free inspect", "inspect", *storage)
        require(json.loads(actual) == json.loads(report), "reopened report differs")
        require(snapshot() == before, "passive inspection wrote to the run")
        source.write_text(dag, encoding="utf-8")

    plan = json.loads(invoke("static all_done plan", "plan", source))
    join = next(task for task in plan["tasks"] if task["name"] == "cleanup")
    require(
        join
        == {
            "name": "cleanup",
            "inputs": {},
            "after": ["a_parent", "b_parent"],
            "trigger_rule": "all_done",
        },
        "planner did not preserve a control-only all_done declaration",
    )
    require(not list(cwd.glob("run.sqlite*")), "planning initialized the store")

    expected = {
        "a_parent": FAILED if succeeds else ("succeeded", False),
        "required_success": BLOCKED if succeeds or held else PENDING,
        "data_consumer": BLOCKED if succeeds or held else PENDING,
        "cleanup": BLOCKED if held else PENDING,
    }
    accepted = {"a_parent": not succeeds}
    started = now_ms()
    first = invoke("initial DAG", "run", source, *storage, code=2 if held else 1)
    resume = ("resume", source, *storage)
    if retry:
        deadline = pending(first, "b_parent", expected, started, DELAY_MS)
        retained = check_receipts(db, accepted)
        check_effects(cwd, 1, joined=False)
        reopen(first)
        require(now_ms() < deadline, "inspection already consumed the retry window")
        early = invoke("resume before retry eligibility", *resume, code=1)
        require(now_ms() < deadline, "early resume did not exit before eligibility")
        require(
            json.loads(early) == json.loads(first), "early resume changed the report"
        )
        require(
            check_receipts(db, accepted) == retained, "early resume changed receipts"
        )
        check_effects(cwd, 1, joined=False)

        if succeeds:
            (cwd / "ready").touch()
        wait_until_eligible(deadline)
        before = snapshot()
        source.write_text(
            dag.replace('record("cleanup")', 'record("changed")'), encoding="utf-8"
        )
        require(
            json.loads(invoke("valid edited source plan", "plan", source)) == plan,
            "fixture body edit changed the static graph",
        )
        refused = invoke(
            "refuse eligible resume with edited source",
            *resume,
            code=2,
            error="resume plan does not match the retained ordinary DAG",
        )
        require(not refused.strip(), "edited source unexpectedly returned a report")
        require(snapshot() == before, "changed-source refusal mutated the store")
        check_effects(cwd, 1, joined=False)
        source.write_text(dag, encoding="utf-8")
        finished = invoke("resume with exact source after eligibility", *resume, code=1)
    else:
        retained = {}
        finished = first

    expected.update(
        b_parent=HELD if held else ("succeeded", False) if succeeds else FAILED,
        cleanup=BLOCKED if held else ("succeeded", None),
        required_success=BLOCKED,
        data_consumer=BLOCKED,
    )
    if not held:
        accepted.update(b_parent=succeeds, cleanup=True)
    rows = check_receipts(db, accepted)
    require(
        all(rows[key] == value for key, value in retained.items()),
        "resume replaced a receipt",
    )
    check_report(finished, expected)
    check_effects(cwd, 2 if retry else 1, joined=not held)
    require(
        json.loads(invoke("resume after the final report", *resume, code=1))
        == json.loads(finished),
        "repeated resume changed the report",
    )
    reopen(finished)
    require(check_receipts(db, accepted) == rows, "final reopen changed receipts")
    check_effects(cwd, 2 if retry else 1, joined=not held)

    if name == "definitive_failure":
        check_rerun_refused(journey, cwd, source, db, snapshot)


def check_rerun_refused(journey, cwd, source, db, snapshot):
    before = snapshot()
    target = cwd / "target.sqlite"
    for destination in (["--dry-run"], ["--db", target]):
        stdout = journey.command(
            "refuse linked rerun of all_done graph",
            [
                journey.flow,
                "rerun",
                source,
                "--from-db",
                db,
                "--task",
                "cleanup",
                "--include-upstream",
                *destination,
            ],
            cwd=cwd,
            code=2,
            error=UNSUPPORTED,
        )
        require(not stdout.strip(), "rerun refusal returned a report")
        require(not list(cwd.glob("target.sqlite*")), "rerun initialized the target")
        require(snapshot() == before, "rerun refusal changed the parent")
        check_effects(cwd, 1, joined=True)


def check_preflight(journey, site_packages):
    cwd, source = case(journey, "refusals")
    storage, env, snapshot = storage_for(journey, cwd, False)
    placement = cwd / "placement.json"
    placement.write_text(json.dumps({"profiles": {"worker": {"capabilities": []}}}))
    artifact_root = cwd / "artifact-root"
    artifact_root.mkdir(mode=0o700)
    paths = {source, placement, artifact_root}

    def refuse(label, dag, *argv, env=env, error=UNSUPPORTED):
        source.write_text(with_import_probe(dag), encoding="utf-8")
        stdout = journey.command(
            label,
            [journey.flow, *argv],
            cwd=cwd,
            env=env,
            code=2,
            error=error,
        )
        require(not stdout.strip(), f"{label}: refusal unexpectedly returned a report")
        require(
            set(cwd.iterdir()) == paths,
            f"{label}: imported source or invoked native runner",
        )
        require(
            snapshot() is None and not any(artifact_root.iterdir()),
            f"{label}: wrote run state",
        )

    with native_probe(site_packages):
        for label, declaration in (
            ("unsupported trigger rule", JOIN.replace("all_done", "one_done")),
            ("no control parents", 'trigger_rule="all_done"'),
            ("empty after list", 'after=[], trigger_rule="all_done"'),
            ("join with data input", JOIN + ', inputs={"value": "b_parent"}'),
            ("join with retry", JOIN + ', retry={"delay_ms": 250}'),
            ("join with assets", JOIN + ', assets=["example:result"]'),
        ):
            invalid = DAG.replace(JOIN, declaration)
            if label == "join with data input":
                invalid = invalid.replace("def cleanup():", "def cleanup(value):")
            reason = (
                "trigger_rule"
                if label == "unsupported trigger rule"
                else "all_done requires"
            )
            refuse(label + " plan", invalid, "plan", source, error=reason)
            refuse(label + " run", invalid, "run", source, *storage, error=reason)

        pg = {
            **env,
            DSN: f"host='{cwd / 'absent' / journey.secret}' user=postgres dbname=postgres",
        }
        for verb in ("run", "resume"):
            refuse(f"PostgreSQL {verb}", DAG, verb, source, "--postgres", env=pg)
            cfg = {"profiles": {"worker": {"capabilities": []}}}
            if verb == "resume":
                cfg["expected_revision"] = 1
            placement.write_text(json.dumps(cfg), encoding="utf-8")
            refuse(
                f"configured placement {verb}",
                DAG,
                verb,
                source,
                *storage,
                "--placement",
                placement,
            )
            refuse(
                f"artifact-backed {verb}",
                DAG,
                verb,
                source,
                *storage,
                "--artifact-root",
                artifact_root,
            )
        for args in (
            [*storage, "--artifact-root", artifact_root],
            ["--dry-run", "--asset", "example:result"],
        ):
            refuse("materialize", MATERIALIZE, "materialize", source, *args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-all-done-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, None)
            journey.install(wheel)
            journey.sentinels += (SOURCE_SENTINEL, PATH_SENTINEL)
            site_packages = install_import_probe(journey)
            check_preflight(journey, site_packages)
            for name in (
                "definitive_failure",
                "retry_exhausts",
                "retry_succeeds",
                "held",
            ):
                check_case(journey, name)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed all_done control DAG (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed all_done control DAG (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
