"""Verify failure-tolerant control-only joins on an installed local backend."""

import argparse
import json
import shutil
import sqlite3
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
    untouched_source,
    with_import_probe,
)
from failure_retention import (
    FAILURE_EXCEPTION,
    check_attempt_failures,
    check_sqlite_retention,
    failure_message,
)
from local_preview import NO_VALUE, ROOT, check_report, require
from ordinary_cancel import check_ack
from ordinary_retry import now_ms, pending, wait_until_eligible
from postgres_preview import DSN, Journey, check_postgres_failure_retention

JOIN = 'after=["b_parent", "a_parent"], trigger_rule="all_done"'
# Only its redacted form may be retained, as the attempt failure message.
# The engine keeps the source in its plan document, so the text is built
# at run time: only the raised exception, not the source, may carry it.
FAIL = f'raise ValueError(bytes.fromhex("{FAILURE_EXCEPTION.encode().hex()}").decode())'
RETRY = "raise RetryTask()"
# Execution route refusals report the native admission-table code.
UNSUPPORTED = "TRIGGER_RULE_REQUEST_SCOPE"
SDK = """\
import json
import sys
from rflow import local

options = {"max_attempts": int(sys.argv[3])} if len(sys.argv) > 3 else {}
try:
    report = getattr(local, sys.argv[1])(sys.argv[2], postgres=True, **options)
except local.LocalRunIncomplete as incomplete:
    print(json.dumps(incomplete.report))
    raise SystemExit(1)
print(json.dumps(report))
"""

DAG = f'''\
"""{SOURCE_SENTINEL}"""
import os
from pathlib import Path
from rflow.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task
def a_independent():
    record("a_independent")
    return -9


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

YAML = """\
schema_version: 1
dag_id: control_all_done
producers:
  a_independent: {callable: tasks.a_independent}
  a_parent: {callable: tasks.a_parent}
  b_parent: {callable: tasks.b_parent}
  cleanup:
    callable: tasks.cleanup
    after: [b_parent, a_parent]
    trigger_rule: all_done
  required_success: {callable: tasks.required_success, after: [a_parent, b_parent]}
  data_consumer:
    callable: tasks.data_consumer
    inputs:
      left: {task: a_parent, output: result}
      right: {task: b_parent, output: result}
"""
YAML_JOIN = "    trigger_rule: all_done\n"

FAILED = ("failed", NO_VALUE)
BLOCKED = ("blocked", NO_VALUE)
PENDING = ("pending", NO_VALUE)
HELD = ("held", NO_VALUE)
CANCELLED = ("cancelled", NO_VALUE)


def receipts(db):
    # Retained native receipts are not exposed by the report. Do not create or
    # patch scheduler state, and verify a failure never carries a result bundle.
    # Execution-engine tables: the acceptance and its return-slot output.
    # Plans with a legacy facet (hooks, resources) keep the PreviewStore route's table.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'acceptance'").fetchone():
            rows = conn.execute("SELECT task, commit_id, digest, succeeded, bundle FROM accepted")
            return {name: tuple(row) for name, *row in rows}
        rows = conn.execute(
            "SELECT a.task, a.commit_id, a.outcome, a.status = 'succeeded', o.bytes,"
            " a.run, a.attempt, a.epoch FROM acceptance a"
            " LEFT JOIN output o ON o.commit_id = a.commit_id AND o.slot = 'return'"
        )
        return {name: tuple(row) for name, *row in rows}


def postgres_receipts(journey, db):
    if journey.sql(db, "SELECT to_regnamespace('flow_native_v2') IS NULL").strip() == "t":
        # A legacy-facet plan keeps the PreviewStore route's schema.
        return dict(json.loads(journey.sql(db, """
            SELECT coalesce(json_agg(json_build_array(a.task, json_build_array(
                a.commit_id, a.outcome, a.succeeded, encode(a.bundle, 'hex'),
                a.run, a.revision, a.attempt, t.epoch, t.worker, w.deployment))), '[]')
            FROM flow_native_v1.acceptance a
            JOIN flow_native_v1.attempt t ON t.id = a.attempt
            JOIN flow_native_v1.worker w ON w.incarnation = t.worker
        """)))
    return dict(json.loads(journey.sql(db, """
        SELECT coalesce(json_agg(json_build_array(a.task, json_build_array(
            a.commit_id, a.outcome, a.status = 'succeeded', encode(o.bytes, 'hex'),
            a.run, a.attempt, a.epoch, t.worker_incarnation, t.deployment_incarnation))), '[]')
        FROM flow_native_v2.acceptance a
        JOIN flow_native_v2.attempt t ON t.id = a.attempt
        LEFT JOIN flow_native_v2.output o ON o.commit_id = a.commit_id AND o.slot = 'return'
    """)))


def check_receipts(read_receipts, expected):
    rows = read_receipts()
    require(rows.keys() == expected.keys(),
            f"unexpected accepted native tasks: {sorted(rows)} not {sorted(expected)}")
    for name, accepted in expected.items():
        commit, digest, succeeded, bundle, *fence = rows[name]
        require(
            commit
            and digest
            and succeeded == accepted
            and (bundle is not None) == accepted
            and all(fence),
            f"{name}: wrong native receipt or result presence",
        )
    return rows


def check_effects(cwd, attempts, *, joined, cancelled=False):
    expected = {
        "a_independent": "a_independent\n",
        "a_parent": "a_parent\n",
        "b_parent": "b_parent\n" * attempts,
    }
    if joined:
        expected["cleanup"] = "cleanup\n"
    if cancelled:
        expected.update(required_success="required_success\n", data_consumer="data_consumer\n")
    actual = {path.stem: path.read_text() for path in cwd.glob("*.effect")}
    require(actual == expected, "unexpected task effects or repeated execution")


def check_case(journey, name, *, yaml=False, postgres=False, sdk=False):
    cancelled = name == "cancelled"
    retry = name in ("retry_exhausts", "retry_succeeds", "cancelled")
    b_succeeds = name in ("retry_succeeds", "cancelled")
    a_fails = name == "retry_succeeds"
    held = name == "held"
    cwd, source = case(journey, f"yaml_{name}" if yaml else name)
    storage, env, snapshot = storage_for(journey, cwd, postgres)
    db = f"control_dag_{cwd.name}" if postgres else storage[1]
    read_receipts = (lambda: postgres_receipts(journey, db)) if postgres else (lambda: receipts(db))
    delay_ms = 12_000 if postgres else DELAY_MS

    dag, declaration = DAG, YAML
    if retry:
        dag = dag.replace(
            "@task\ndef b_parent",
            f'@task(retry={{"delay_ms": {delay_ms}}})\ndef b_parent',
        )
        declaration = declaration.replace(
            "callable: tasks.b_parent}", f"callable: tasks.b_parent, retry: {{delay_ms: {delay_ms}}}}}",
        )
        if a_fails:
            # The definitive failure must not alone release cleanup.
            dag = dag.replace("return False", FAIL)
        if b_succeeds:
            dag = dag.replace(
                f'    record("b_parent")\n    {FAIL}',
                f'    record("b_parent")\n    if Path("ready").is_file():\n'
                f"        return False\n    {RETRY}",
            )
        else:
            dag = dag.replace(FAIL, RETRY)
    elif held:
        # A body that exits without a reply: the engine records a
        # non-retryable child_protocol failure (no hold), so the join runs.
        dag = dag.replace(FAIL, "os._exit(23)")
    if cancelled:
        # Cancel a never-dispatched parent while its dependency waits to retry.
        # The retry then succeeds; the all_done join runs after the cancelled parent.
        declaration = declaration.replace("after: [b_parent, a_parent]", "after: [cancel_parent, a_parent]")
        declaration += "  cancel_parent: {callable: tasks.cancel_parent, after: [b_parent]}\n"
        dag = dag.replace(JOIN, JOIN.replace('"b_parent"', '"cancel_parent"'))
        dag += '\n\n@task(after=["b_parent"])\ndef cancel_parent():\n    record("cancel_parent")\n'
    manifest = cwd / "dag.yaml"
    source_args = [source]
    plan_args = []
    if yaml:
        dag = bare_functions(dag)
        manifest.write_text(declaration, encoding="utf-8")
        source_args.extend(("--yaml", manifest))
        plan_args.append("--json")
    source.write_text(dag, encoding="utf-8")

    def invoke(label, *argv, code=0, error=None):
        if sdk and argv[0] in ("run", "resume") and code in (0, 1) and "--slots" not in argv:
            stop = argv[argv.index("--max-attempts") + 1:][:1] if "--max-attempts" in argv else []
            command = [journey.flow.with_name("python"), "-I", "-c", SDK, *argv[:2], *stop]
        else:
            command = [journey.flow, *argv]
        return journey.command(
            label, command, cwd=cwd, env=env, code=code, error=error
        )

    # Definitive ValueError attempts keep the redacted exception text only.
    failures = {"a_parent": "ValueError"} if a_fails else {}
    if name == "definitive_failure":
        failures["b_parent"] = "ValueError"

    def reopen(report):
        before = snapshot()
        data = "\n".join(before).encode() if postgres else b"".join(before.values())
        # The plan document retains the source by design; its path and
        # every diagnostic must still be absent.
        for token in journey.sentinels:
            require(
                token == SOURCE_SENTINEL or token.encode() not in data,
                "source path or diagnostics leaked into retained run files",
            )
        if postgres:
            check_postgres_failure_retention(journey, db, cwd, env, failures, before,
                                             source=(SOURCE_SENTINEL,))
        else:
            # The engine run report carries each task's current failure message.
            counts = check_attempt_failures(
                invoke("failure inspect", "inspect", *storage), failures
            )
            require(
                check_sqlite_retention(db, {failure_message("ValueError")})
                == sum(counts.values()),
                "the failure message was not retained exactly once per attempt",
            )
        source.unlink()
        if yaml:
            manifest.unlink()
        if postgres:
            journey.sql("postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on")
        try:
            actual = invoke("source-free inspect", "inspect", *storage)
        finally:
            if postgres:
                journey.sql("postgres", f"ALTER DATABASE {db} RESET default_transaction_read_only")
        require(json.loads(actual) == json.loads(report), "reopened report differs")
        require(snapshot() == before, "passive inspection wrote to the run")
        source.write_text(dag, encoding="utf-8")
        if yaml:
            manifest.write_text(declaration, encoding="utf-8")

    empty = snapshot()
    plan = json.loads(invoke("static all_done plan", "plan", *source_args, *plan_args))
    join = next(task for task in plan["tasks"] if task["name"] == "cleanup")
    require(
        join
        == {
            "name": "cleanup",
            "inputs": {},
            "after": ["a_parent", "cancel_parent" if cancelled else "b_parent"],
            "trigger_rule": "all_done",
        },
        "planner did not preserve a control-only all_done declaration",
    )
    require(snapshot() == empty, "planning initialized the store")

    expected = {
        "a_independent": ("succeeded", -9),
        "a_parent": FAILED if a_fails else ("succeeded", False),
        "required_success": BLOCKED if a_fails else PENDING,
        "data_consumer": BLOCKED if a_fails else PENDING,
        "cleanup": PENDING,
    }
    if cancelled:
        expected["cancel_parent"] = PENDING
    accepted = {"a_independent": True, "a_parent": not a_fails}
    started = now_ms()
    concurrency = ("--workers", "2") if postgres and name == "definitive_failure" else ()
    # The engine follows retries in-process; stop after the three roots'
    # first attempts so the retry stays scheduled across processes, as before.
    stop = ("--max-attempts", "3") if retry else ()
    first = invoke("initial DAG", "run", *source_args, *storage, *concurrency, *stop, code=1)
    resume = ("resume", *source_args, *storage)
    # The exit status follows the settled run's state: a cancelled predecessor
    # is done, so that run succeeds; a failed one fails the run.
    settled = 0 if cancelled else 1
    if retry:
        deadline = pending(first, "b_parent", expected, started, delay_ms)
        retained = check_receipts(read_receipts, accepted)
        check_effects(cwd, 1, joined=False)
        reopen(first)
        require(now_ms() < deadline, "inspection already consumed the retry window")
        # A resume that executes waits out the delay in-process; one with no
        # worker slots verifies the exact plan and reports without work.
        early = invoke("resume before retry eligibility", *resume, "--slots", "0")
        require(now_ms() < deadline, "early resume did not exit before eligibility")
        require(
            json.loads(early) == json.loads(first), "early resume changed the report"
        )
        require(
            check_receipts(read_receipts, accepted) == retained, "early resume changed receipts"
        )
        check_effects(cwd, 1, joined=False)

        if cancelled:
            check_ack(
                invoke("cancel queued parent", "cancel", "cancel_parent", *storage),
                "cancel_parent", "cancelled_before_dispatch",
            )
            require(check_receipts(read_receipts, accepted) == retained, "cancel changed receipts")
        if b_succeeds:
            (cwd / "ready").touch()
        wait_until_eligible(deadline, max_delay_ms=delay_ms)
        before = snapshot()
        source.write_text(
            dag.replace('record("cleanup")', 'record("changed")'), encoding="utf-8"
        )
        require(
            json.loads(invoke("valid edited source plan", "plan", *source_args, *plan_args)) == plan,
            "fixture body edit changed the static graph",
        )
        refused = invoke(
            "refuse eligible resume with edited source",
            *resume,
            code=2,
            error="ENGINE_RESUME_MISMATCH",
        )
        require(not refused.strip(), "edited source unexpectedly returned a report")
        require(snapshot() == before, "changed-source refusal mutated the store")
        check_effects(cwd, 1, joined=False)
        source.write_text(dag, encoding="utf-8")
        if yaml:
            # A valid independent rule edit must not dispatch a waiting parent.
            manifest.write_text(declaration.replace(YAML_JOIN, "    trigger_rule: all_success\n"),
                                encoding="utf-8")
            edited_plan = json.loads(invoke("valid edited manifest plan", "plan", *source_args, *plan_args))
            require(
                edited_plan["tasks"] == [
                    {key: value for key, value in entry.items() if key != "trigger_rule"}
                    for entry in plan["tasks"]
                ],
                "rule edit did not produce a valid required-success join",
            )
            require(not invoke(
                "refuse eligible resume with edited rule", *resume, code=2,
                error="ENGINE_RESUME_MISMATCH",
            ).strip(), "edited rule unexpectedly returned a report")
            require(snapshot() == before, "changed-rule refusal mutated the store")
            check_effects(cwd, 1, joined=False)
            manifest.write_text(declaration, encoding="utf-8")
        elif postgres:
            source.write_text(dag.replace(', trigger_rule="all_done"', ""), encoding="utf-8")
            edited_plan = json.loads(invoke("plan PostgreSQL success-only join", "plan", *source_args))
            require(
                edited_plan["tasks"] == [
                    {key: value for key, value in entry.items() if key != "trigger_rule"}
                    for entry in plan["tasks"]
                ],
                "rule edit did not produce a valid required-success join",
            )
            require(not invoke(
                "refuse eligible PostgreSQL resume with a success-only join",
                *resume, code=2, error="ENGINE_RESUME_MISMATCH",
            ).strip(), "changed-rule refusal returned a report")
            require(snapshot() == before, "changed-rule refusal mutated the store")
            check_effects(cwd, 1, joined=False)
            source.write_text(dag, encoding="utf-8")
        finished = invoke("resume with exact source after eligibility", *resume, code=settled)
    else:
        retained = {}
        finished = first

    # A cancelled predecessor is done: the engine's all_done join runs after it
    # (the PreviewStore route kept the join blocked).
    joined = True
    expected.update(
        b_parent=("succeeded", False) if b_succeeds else FAILED,
        cleanup=("succeeded", None) if joined else BLOCKED,
        required_success=("succeeded", None) if cancelled else BLOCKED,
        data_consumer=("succeeded", None) if cancelled else BLOCKED,
    )
    accepted["b_parent"] = b_succeeds
    if joined:
        accepted["cleanup"] = True
    if cancelled:
        accepted.update(required_success=True, data_consumer=True)
        expected["cancel_parent"] = CANCELLED
    rows = check_receipts(read_receipts, accepted)
    before_final_resume = snapshot()
    require(
        all(rows[key] == value for key, value in retained.items()),
        "resume replaced a receipt",
    )
    check_report(finished, expected)
    if held:
        require(json.loads(finished)["tasks"]["b_parent"].get("failure") == "child_protocol",
                "a body without a reply was not a child_protocol failure")
    check_effects(cwd, 2 if retry else 1, joined=joined, cancelled=cancelled)
    require(
        json.loads(invoke("resume after the final report", *resume, code=settled if retry else 1))
        == json.loads(finished),
        "repeated resume changed the report",
    )
    if postgres:
        require(snapshot() == before_final_resume, "settled resume changed the native snapshot")
    reopen(finished)
    require(check_receipts(read_receipts, accepted) == rows, "final reopen changed receipts")
    check_effects(cwd, 2 if retry else 1, joined=joined, cancelled=cancelled)

    if postgres:
        states = json.loads(journey.sql(db, """
            SELECT json_object_agg(task, json_build_array(state, epoch, trigger_rule))
            FROM flow_native_v2.invocation
        """))
        require(states["cleanup"][1:] == [1 if joined else 0, "all_done"]
                and (states["cleanup"][0] == "succeeded") == joined,
                f"join used the wrong rule or dispatch epoch: {states}")
        if not cancelled:
            require(states["required_success"] == ["upstream_failed", 0, "all_success"],
                    "default control consumer was dispatched")
            require(states["data_consumer"] == ["upstream_failed", 0, "all_success"],
                    "success-only data consumer was dispatched")
        else:
            require(states["cancel_parent"][:2] == ["cancelled", 0],
                    "cancelled parent had a dispatch")
        if held:
            require(states["b_parent"][:2] == ["failed", 1],
                    "a body without a reply was retried or not settled")
        if name == "definitive_failure":
            check_postgres_refused(journey, db, invoke, source, snapshot)
    elif name == "definitive_failure":
        check_rerun_refused(journey, cwd, source_args, db, snapshot)


def bare_functions(dag):
    return "".join(
        line for line in dag.splitlines(keepends=True) if not line.startswith("@task")
    ).replace("from rflow.local import RetryTask, task", "from rflow.local import RetryTask")


def check_postgres_refused(journey, db, invoke, source, snapshot):
    before = snapshot()
    target = "control_dag_link_refused"
    journey.sql("postgres", f"CREATE DATABASE {target}")
    target_before = journey.snapshot(target)
    for destination in (("--dry-run",), ("--target-database", target)):
        require(not invoke(
            "refuse linked rerun of a PostgreSQL all_done graph",
            "rerun", source, "--postgres", "--task", "cleanup", "--include-upstream",
            *destination, code=2, error=UNSUPPORTED,
        ).strip(), "linked rerun refusal returned a report")
    require(not invoke(
        "refuse linked resume of a PostgreSQL all_done graph",
        "resume-linked", source, "--postgres", code=2, error=UNSUPPORTED,
    ).strip(), "linked resume refusal returned a report")
    require(journey.snapshot(target) == target_before, "linked refusal initialized its target")
    require(snapshot() == before, "unsupported operation changed retained state")
    check_postgres_restore(journey, db, invoke, snapshot)


def check_postgres_restore(journey, db, invoke, snapshot):
    """The older recovery verbs run `rflow restore` on the settled engine
    deployment: the all_done graph is restored like any other settled cut."""
    def recovery(verb, *args):
        report = json.loads(invoke(f"recovery-{verb} of a PostgreSQL all_done graph",
                                   f"recovery-{verb}", "--postgres", *args))
        require(report["route"] == "engine", f"recovery-{verb} did not run engine restore: {report}")
        return report

    incarnation = journey.sql(db, "SELECT incarnation FROM flow_native_v2.deployment").strip()
    before = snapshot()
    status = recovery("status")
    require(status["active"] is True and status["incarnation"] == incarnation,
            f"wrong deployment status: {status}")
    require(snapshot() == before, "recovery status changed retained state")
    pin = ("--expect-incarnation", incarnation)
    require(recovery("deactivate", *pin)["active"] is False, "deployment did not deactivate")
    inactive = snapshot()
    validated = recovery("validate", *pin)
    require(validated["active"] is False and validated["problems"] == []
            and validated["cutoffs"] == [], f"settled all_done cut did not validate: {validated}")
    require(snapshot() == inactive, "recovery validation changed retained state")
    activated = recovery("activate", *pin)
    require(activated["active"] is True and activated["incarnation"] != incarnation
            and activated["namespace"] == status["namespace"],
            f"activation did not use a fresh incarnation: {activated}")


def check_rerun_refused(journey, cwd, source_args, db, snapshot):
    before = snapshot()
    target = cwd / "target.sqlite"
    for destination in (["--dry-run"], ["--db", target]):
        stdout = journey.command(
            "refuse linked rerun of all_done graph",
            [
                journey.flow,
                "rerun",
                *source_args,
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
    if len(source_args) > 1:
        stdout = journey.command(
            "refuse linked resume of all_done graph",
            [journey.flow, "resume-linked", *source_args, "--db", db],
            cwd=cwd, code=2, error=UNSUPPORTED,
        )
        require(not stdout.strip() and snapshot() == before, "linked resume changed state")
        check_effects(cwd, 1, joined=True)


def check_artifact_backed(journey):
    cwd, source = case(journey, "artifact_backed")
    storage, env, snapshot = storage_for(journey, cwd, False)
    artifact_root = cwd / "artifact-root"
    artifact_root.mkdir(mode=0o700)
    source.write_text(DAG, encoding="utf-8")
    expected = {
        "a_independent": ("succeeded", -9),
        "a_parent": ("succeeded", False),
        "b_parent": FAILED,
        "cleanup": ("succeeded", None),
        "required_success": BLOCKED,
        "data_consumer": BLOCKED,
    }
    args = [source, *storage, "--artifact-root", artifact_root]
    first = journey.command("artifact-backed run", [journey.flow, "run", *args],
                            cwd=cwd, env=env, code=1)
    check_report(first, expected)
    require(not list(artifact_root.rglob("sha256/*/*")), "small values left the inline representation")
    check_receipts(lambda: receipts(storage[1]), {
        "a_independent": True, "a_parent": True, "b_parent": False, "cleanup": True,
    })
    check_effects(cwd, 1, joined=True)
    before = snapshot()
    again = journey.command("artifact-backed resume", [journey.flow, "resume", *args],
                            cwd=cwd, env=env, code=1)
    require(json.loads(again) == json.loads(first) and snapshot() == before,
            "artifact-backed resume changed the settled run")
    check_effects(cwd, 1, joined=True)


def check_materialize(journey):
    """rflow materialize runs an all_done follower of an asset producer on the engine."""
    cwd, source = case(journey, "materialize")
    storage, env, _ = storage_for(journey, cwd, False)
    artifact_root = cwd / "artifact-root"
    artifact_root.mkdir(mode=0o700)
    source.write_text(MATERIALIZE, encoding="utf-8")
    report = json.loads(journey.command(
        "materialize with an all_done follower",
        [journey.flow, "materialize", source, *storage, "--artifact-root", artifact_root],
        cwd=cwd, env=env,
    ))
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "succeeded"
            and tasks["producer"]["materializations"]["example:result"]["coverage"] == "value"
            and tasks["cleanup"]["state"] == "succeeded",
            f"unexpected materialization report: {report}")


def check_preflight(journey, site_packages):
    cwd, source = case(journey, "refusals")
    storage, env, snapshot = storage_for(journey, cwd, False)
    artifact_root = cwd / "artifact-root"
    artifact_root.mkdir(mode=0o700)
    paths = {artifact_root}

    def refuse(label, dag, *argv, env=env, error=UNSUPPORTED, store_layout=False):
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
            untouched_source(cwd, source, *paths),
            f"{label}: imported source or invoked native runner",
        )
        # The engine lays out its local store before it connects to the
        # server (L14), but writes no object or run state.
        stored = artifact_root.rglob("sha256/*/*") if store_layout else artifact_root.iterdir()
        require(snapshot() is None and not any(stored), f"{label}: wrote run state")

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
            if label in ("join with data input", "join with retry"):
                # Authoring admits these for the execution engine;
                # the frozen PreviewStore route refuses them natively (below).
                continue
            reason = (
                "trigger_rule"
                if label == "unsupported trigger rule"
                else "all_done requires"
            )
            refuse(label + " plan", invalid, "plan", source, error=reason)
            refuse(label + " run", invalid, "run", source, *storage, error=reason)

    # Plain runs take the execution engine: a join with retry is
    # admitted there, and a required data input from a predecessor the
    # tolerant rule lets fail is refused before any state.
    invalid = DAG.replace(JOIN, JOIN + ', inputs={"value": "b_parent"}')
    invalid = invalid.replace("def cleanup():", "def cleanup(value):")
    refuse("join with required data input run", invalid, "run", source, *storage,
           error="REQUIRED_INPUT_FROM_TOLERATED_FAILURE")
    # An artifact store is a value representation, not an execution route:
    # the engine runs the join with --artifact-root exactly as
    # without it, small values stay inline and the store stays empty.
    check_artifact_backed(journey)
    check_materialize(journey)
    pg = {
        **env,
        DSN: f"host='{cwd / 'absent' / journey.secret}' user=postgres dbname=postgres",
    }
    for verb in ("run", "resume"):
        refuse(f"PostgreSQL --artifact-root {verb}", DAG, verb, source,
               "--postgres", "--artifact-root", artifact_root, env=pg,
               error="local PostgreSQL configuration, connection or native store failed",
               store_layout=True)


def check_yaml_preflight(journey):
    cwd, source = case(journey, "yaml_refusals")
    storage, env, snapshot = storage_for(journey, cwd, False)
    manifest = cwd / "dag.yaml"
    artifact_root = cwd / "artifact-root"
    artifact_root.mkdir(mode=0o700)
    source.write_text(with_import_probe(bare_functions(DAG)), encoding="utf-8")
    paths = {manifest, artifact_root}
    source_args = [source, "--yaml", manifest]

    def refuse(label, verb, *argv, error, env=env):
        stdout = journey.command(
            label,
            [journey.flow, verb, *source_args, *argv],
            cwd=cwd, env=env, code=2, error=error,
        )
        require(not stdout.strip(), f"{label}: refusal unexpectedly returned a report")
        require(
            untouched_source(cwd, source, *paths) and snapshot() is None and not any(artifact_root.iterdir()),
            f"{label}: refusal imported source or left run state",
        )

    for label, declaration, error in (
        ("non-string rule", YAML.replace(YAML_JOIN, "    trigger_rule: true\n"), "YAML_EXPECTED_TEXT"),
        ("unsupported rule", YAML.replace(YAML_JOIN, "    trigger_rule: one_done\n"), "UNSUPPORTED_YAML_IMPLEMENTATION"),
        ("no control parents", YAML.replace("    after: [b_parent, a_parent]\n", ""), "YAML_INVALID_ALL_DONE"),
        ("empty after", YAML.replace("[b_parent, a_parent]", "[]"), "YAML_INVALID_ALL_DONE"),
        ("empty inputs", YAML.replace(YAML_JOIN, YAML_JOIN + "    inputs: {}\n"), "YAML_INVALID_ALL_DONE"),
        (
            "data inputs", YAML.replace(YAML_JOIN, YAML_JOIN + "    inputs: {v: {task: b_parent, output: result}}\n"),
            "YAML_INVALID_ALL_DONE",
        ),
        ("join retry", YAML.replace(YAML_JOIN, YAML_JOIN + "    retry: {delay_ms: 1}\n"), "YAML_INVALID_ALL_DONE"),
        ("join deadline", YAML.replace(YAML_JOIN, YAML_JOIN + "    deadline_at_ms: 1\n"), "YAML_ALL_DONE_WITH_DEADLINE"),
        (
            "parent deadline", YAML.replace("callable: tasks.a_parent}", "callable: tasks.a_parent, deadline_at_ms: 1}"),
            "YAML_ALL_DONE_WITH_DEADLINE",
        ),
    ):
        manifest.write_text(declaration, encoding="utf-8")
        for verb in ("plan", "run", "resume"):
            refuse(f"{label} {verb}", verb, *(storage if verb != "plan" else ()), error=error)

    manifest.write_text(YAML, encoding="utf-8")
    pg = {
        **env,
        DSN: f"host='{cwd / 'absent' / journey.secret}' user=postgres dbname=postgres",
    }
    # The engine admits an all_done join on PostgreSQL (the old scope
    # refusal is withdrawn); an unreachable server still leaves no state.
    # With --artifact-root the manifest runs on the engine too, as the
    # Python form does (check_artifact_backed).
    for verb in ("run", "resume"):
        refuse(f"PostgreSQL {verb}", verb, "--postgres", env=pg,
               error="local PostgreSQL configuration, connection or native store failed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use a dedicated socket-only PostgreSQL 16 fixture")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-all-done-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            require(not args.postgres or docker is not None, "Docker with cached PostgreSQL 16 is required")
            journey = Journey(root, docker)
            journey.install(wheel)
            journey.sentinels += (SOURCE_SENTINEL, PATH_SENTINEL)
            site_packages = install_import_probe(journey)
            check_preflight(journey, site_packages)
            check_yaml_preflight(journey)
            if args.postgres:
                with journey.server(args.image, expected_major=16):
                    check_case(journey, "definitive_failure", postgres=True)
                    check_case(journey, "retry_succeeds", postgres=True, sdk=True)
                    check_case(journey, "held", postgres=True)
                    check_case(journey, "cancelled", postgres=True)
            else:
                for name in ("definitive_failure", "retry_exhausts", "retry_succeeds", "held"):
                    check_case(journey, name)
                    check_case(journey, name, yaml=True)
                check_case(journey, "cancelled", yaml=True)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed all_done control DAG ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed all_done control DAG ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
