"""Verify Python and scalar YAML task deadlines on an installed Linux SQLite wheel."""

import argparse
import json
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from control_dag import (
    PATH_SENTINEL,
    SOURCE_SENTINEL,
    case,
    install_import_probe,
    native_probe,
    storage_for,
    untouched_source,
    with_import_probe,
)
from local_preview import NO_VALUE, ROOT, check_report, require
from ordinary_rerun import check_effects
from ordinary_retry import now_ms, wait_until_eligible
from postgres_preview import DSN, Journey

LIVE_MS = 12_000
EARLIER_DELAY_MS = 6_000
LATER_DELAY_MS = 60_000

PREAMBLE = f'''\
"""{SOURCE_SENTINEL}"""
import os
from pathlib import Path
from time import monotonic, sleep, time_ns

from rflow.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


'''

ROOT_TASK = """\
@task(deadline_at_ms=1)
def work():
    record("work")
    return 42
"""

PAST = (
    ROOT_TASK
    + """\
@task(after=["work"])
def control():
    record("control")


@task(inputs={"value": "work"})
def data(value):
    record("data")
    return value


@task(after=["control", "data"])
def grandchild():
    record("grandchild")
"""
)

LIVE = """\
{timely}def timely():
    record("timely")
    return False


{earlier}def earlier(value):
    record("earlier")
    if value is not False:
        raise AssertionError("wrong pinned input")
    if Path("retry-ready").exists():
        return 99
    raise RetryTask()


{later}def later():
    record("later")
    raise RetryTask()


{child}def child():
    record("child")
"""

LIVE_YAML = """\
schema_version: 1
dag_id: deadline
producers:
  timely:
    callable: tasks.timely
    deadline_at_ms: {cutoff}
  earlier:
    callable: tasks.earlier
    inputs: {{value: {{task: timely, output: result}}}}
    deadline_at_ms: {cutoff}
    retry: {{delay_ms: {earlier}}}
  later:
    callable: tasks.later
    after: [timely]
    deadline_at_ms: {cutoff}
    retry: {{delay_ms: {later}}}
  child:
    callable: tasks.child
    after: [earlier, later]
"""

INTERRUPTED = """\
@task(deadline_at_ms={cutoff})
def interrupted():
    record("interrupted")
    os._exit(23)


@task(deadline_at_ms={cutoff})
def overrun():
    record("overrun")
    # Try to return success beyond the cutoff. The engine may stop the child
    # first; either way there must be no accepted result for this attempt.
    stop = monotonic() + {budget}
    while time_ns() // 1_000_000 <= {cutoff} + 100:
        if monotonic() >= stop:
            raise RuntimeError("fixture clock did not reach the cutoff")
        sleep(0.02)
    return 99


@task(after=["overrun", "interrupted"])
def child():
    record("child")
"""

BLOCKED = ("blocked", NO_VALUE)
PENDING = ("pending", NO_VALUE)


def expired():
    # The execution engine settles a passed cutoff as a failure named `deadline`.
    return {"state": "failed", "failure": "deadline"}


def waiting(eligible):
    return {"state": "retry_wait", "eligible_at_ms": eligible}


def report(stdout, expected, *, timed=None):
    # Keep the shared shape/type checks for all ordinary rows. Rows in `timed`
    # are checked field by field (state, failure, eligibility time).
    payload = json.loads(stdout)
    require(payload.get("route") == "engine", f"not an engine report: {payload}")
    rows = {}
    for name, want in (timed or {}).items():
        actual = payload["tasks"].pop(name, None)
        require(
            isinstance(actual, dict)
            and {key: actual.get(key) for key in want} == want
            and "value" not in actual,
            f"{name}: expected {want}, got {actual}",
        )
        rows[name] = actual
    payload["task_count"] = len(payload["tasks"])
    return check_report(json.dumps(payload), expected) | rows


def facts(db):
    # Public reports omit pins, attempt IDs and receipts. Observe them in the
    # execution engine's store without starting a writer.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        return tuple(
            conn.execute(query).fetchall()
            for query in (
                "SELECT run, revision, task, definition, inputs, deadline_at_ms, retry "
                "FROM invocation ORDER BY task",
                "SELECT task, epoch, state, id, ended_at_ms FROM attempt ORDER BY task, epoch",
                "SELECT task, epoch, commit_id, status FROM acceptance ORDER BY task, epoch",
            )
        )


class Run:
    def __init__(self, journey, name, dag, *, probe=False, manifest=None):
        self.journey = journey
        self.cwd, self.source = case(journey, name)
        self.storage, self.env, self.snapshot = storage_for(journey, self.cwd, False)
        self.db = self.storage[1]
        # YAML lowering inserts its own task import.
        preamble = PREAMBLE
        if manifest is not None:
            preamble = preamble.replace("import RetryTask, task", "import RetryTask")
        source = preamble + dag
        self.exact = (with_import_probe(source) if probe else source).encode()
        self.source.write_bytes(self.exact)
        self.sources = {self.source: self.exact}
        self.authoring = [self.source]
        if manifest is not None:
            self.manifest = self.cwd / "dag.yaml"
            self.sources[self.manifest] = manifest.encode()
            self.manifest.write_bytes(self.sources[self.manifest])
            self.authoring.extend(("--yaml", self.manifest))

    def invoke(self, verb, *options, code=0, error=None):
        return self.journey.command(
            f"{self.cwd.name}: {verb} {options}",
            [self.journey.flow, verb, *self.authoring, *self.storage, *options],
            cwd=self.cwd,
            env=self.env,
            code=code,
            error=error,
        )

    def inspect(self):
        before = self.snapshot()
        for path in self.sources:
            path.unlink()
        try:
            stdout = self.journey.command(
                f"{self.cwd.name}: source-free inspect",
                [self.journey.flow, "inspect", *self.storage],
            )
            require(self.snapshot() == before, "inspect changed durable SQLite state")
            return stdout
        finally:
            for path, content in self.sources.items():
                path.write_bytes(content)


def check_past(journey, site_packages):
    run = Run(journey, "past", PAST, probe=True)
    # Planning alone must not load runnable source or start the engine.
    with native_probe(site_packages):
        stdout = journey.command(
            "plan expired literal", [journey.flow, "plan", run.source], cwd=run.cwd
        )
    plan = json.loads(stdout)
    work = next(row for row in plan["tasks"] if row["name"] == "work")
    require(
        work == {"name": "work", "inputs": {}, "deadline_at_ms": 1}
        and type(work["deadline_at_ms"]) is int,
        "plan did not preserve the literal cutoff",
    )
    require(run.snapshot() is None, "plan initialized SQLite")
    check_effects(run.cwd, {})

    expected = dict.fromkeys(("control", "data", "grandchild"), BLOCKED)
    timed = {"work": expired()}
    report(run.invoke("run", code=1), expected, timed=timed)
    retained = facts(run.db)
    require(
        len(retained[0]) == 4 and retained[1:] == ([], []),
        "past deadline produced an attempt or receipt",
    )
    check_effects(run.cwd, {})
    report(run.inspect(), expected, timed=timed)
    report(run.invoke("resume", code=1), expected, timed=timed)
    require(facts(run.db) == retained, "exact resume changed expired run facts")
    check_effects(run.cwd, {})
    return run


def check_live(journey, *, yaml=False):
    cutoff = now_ms() + LIVE_MS
    policy = dict(cutoff=cutoff, earlier=EARLIER_DELAY_MS, later=LATER_DELAY_MS)
    declarations = (
        dict.fromkeys(("timely", "earlier", "later", "child"), "") if yaml else {
            "timely": f"@task(deadline_at_ms={cutoff})\n",
            "earlier": (
                f'@task(inputs={{"value": "timely"}}, deadline_at_ms={cutoff}, '
                f'retry={{"delay_ms": {EARLIER_DELAY_MS}}})\n'
            ),
            "later": (
                f'@task(after=["timely"], deadline_at_ms={cutoff}, '
                f'retry={{"delay_ms": {LATER_DELAY_MS}}})\n'
            ),
            "child": '@task(after=["earlier", "later"])\n',
        }
    )
    run = Run(
        journey, "yaml_retry" if yaml else "retry", LIVE.format(**declarations),
        manifest=LIVE_YAML.format(**policy) if yaml else None,
    )
    if yaml:
        # Prove planning is passive even when importing the Python would execute code.
        run.source.write_text(with_import_probe(run.exact.decode()), encoding="utf-8")
        static = json.loads(journey.command(
            "YAML deadline plan", [journey.flow, "plan", *run.authoring, "--json"], cwd=run.cwd,
        ))
        earlier = next(task for task in static["tasks"] if task["name"] == "earlier")
        require(
            earlier == {"name": "earlier", "inputs": {"value": "timely"},
                        "deadline_at_ms": cutoff, "retry": {"delay_ms": EARLIER_DELAY_MS}}
            and type(earlier["deadline_at_ms"]) is int,
            "static YAML plan changed the literal cutoff or retry",
        )
        require(run.snapshot() is None, "YAML planning initialized SQLite")
        check_effects(run.cwd, {})
        run.source.write_bytes(run.exact)

    # A run follows its retries to settlement: stop after the three first
    # attempts so the earlier retry stays scheduled across processes.
    first = run.invoke("run", "--workers", "2", "--max-attempts", "3", code=1)
    retained = facts(run.db)
    pins, attempts, receipts = retained
    require(
        [(row[2], row[5], row[6] is not None) for row in pins]
        == [
            ("child", None, False),
            ("earlier", cutoff, True),
            ("later", cutoff, True),
            ("timely", cutoff, False),
        ],
        "original cutoff or retry policy was not retained",
    )
    require(
        [(task, epoch, state) for task, epoch, state, _, _ in attempts]
        == [("earlier", 1, "failed"), ("later", 1, "failed"), ("timely", 1, "succeeded")],
        "expected exactly one classified failure per retry task and one timely acceptance",
    )
    require(
        [(task, status) for task, _, _, status in receipts if status == "succeeded"]
        == [("timely", "succeeded")],
        "missing timely receipt or unexpected retry success",
    )
    ended = {task: end for task, _, _, _, end in attempts}
    payload = json.loads(first)["tasks"]
    earlier = payload["earlier"].get("eligible_at_ms")
    # A retry that would come due after the cutoff is never scheduled: the
    # classified failure is final at once and its dependent cannot run. The
    # later delay always lands past the cutoff. Whether the earlier one does
    # depends only on when its failed attempt ended, which the store records;
    # a loaded host can end it late, so derive the exact expectation from that
    # instant rather than from scheduling luck.
    due = ended["earlier"] + EARLIER_DELAY_MS
    live_retry = due < cutoff
    final = {"state": "failed", "failure": "retryable"}
    if live_retry:
        require(
            type(earlier) is int and earlier == due,
            "retry eligibility was reset or truncated to the cutoff",
        )
    else:
        require(earlier is None, "a retry due after the cutoff was scheduled")
    pending = {
        "earlier": waiting(earlier) if live_retry else final,
        "later": final,
    }
    expected = {"timely": ("succeeded", False), "child": BLOCKED}
    initial = report(first, expected, timed=pending)
    require(
        report(run.inspect(), expected, timed=pending) == initial,
        "source-free inspect changed live state",
    )
    # An executing resume waits for the retry; a resume with no slots
    # verifies the exact plan and reports without work.
    require(
        report(run.invoke("resume", "--slots", "0"), expected, timed=pending) == initial,
        "early verifying resume changed live state or eligibility",
    )
    require(facts(run.db) == retained, "early verifying resume changed stored facts")
    effects = {"timely": 1, "earlier": 1, "later": 1}
    check_effects(run.cwd, effects)

    # No active RustFlow process when the earlier eligibility and cutoff pass.
    wait_until_eligible(cutoff, max_delay_ms=LIVE_MS)
    # Had the now-eligible retry dispatched, its body would return success.
    (run.cwd / "retry-ready").touch()
    # Inspection is passive: the cutoff is settled by the next claim.
    require(report(run.inspect(), expected, timed=pending) == initial,
            "source-free inspect settled the cutoff")

    # Valid drift must refuse before writes, even when the accepted input and
    # task declarations match, or the changed cutoff would allow a late retry.
    before = run.snapshot()
    cutoff_path = run.manifest if yaml else run.source
    edits = [
        (run.source, run.exact.replace(b'record("earlier")', b'record("edited")')),
        (cutoff_path, run.sources[cutoff_path].replace(str(cutoff).encode(), str(2**63 - 1).encode())),
    ]
    if yaml:
        edits.append((run.manifest, run.sources[run.manifest] + b"# comment-only edit\n"))
    for path, edited in edits:
        original = run.sources[path]
        require(edited != original, "source mutation did not apply")
        path.write_bytes(edited)
        stdout = run.invoke("resume", code=2, error="ENGINE_RESUME_MISMATCH")
        require(not stdout.strip(), "drift refusal returned a report")
        require(run.snapshot() == before, "drift refusal changed the store")
        check_effects(run.cwd, effects)
        path.write_bytes(original)

    timed = {"earlier": expired() if live_retry else final, "later": final}
    after = report(run.invoke("resume", "--workers", "2", code=1), expected, timed=timed)
    require(after["timely"] == initial["timely"], "cutoff changed timely accepted result")
    require(
        report(run.invoke("resume", "--workers", "2", code=1), expected, timed=timed)
        == after,
        "a second resume changed post-cutoff state",
    )
    require(
        report(run.inspect(), expected, timed=timed) == after,
        "source-free inspect did not preserve the exact cutoff",
    )
    require(facts(run.db)[1:] == retained[1:], "expiry ran an attempt or accepted work")
    check_effects(run.cwd, effects)


def check_interrupted(journey):
    cutoff = now_ms() + LIVE_MS
    run = Run(journey, "interrupted", INTERRUPTED.format(cutoff=cutoff, budget=20))
    # An uncertain child exchange may give exit 2. Inspect is authoritative;
    # do not require a report from the failed exchange.
    result = subprocess.run(
        [journey.flow, "run", run.source, *run.storage, "--workers", "2"],
        cwd=run.cwd,
        env=run.env,
        capture_output=True,
        timeout=30,
        check=False,
    )
    require(result.returncode == 1, f"unexpected interrupted run exit {result.returncode}")
    effects = {"interrupted": 1, "overrun": 1}
    check_effects(run.cwd, effects)
    wait_until_eligible(cutoff, max_delay_ms=LIVE_MS)
    # A body that exits without a reply is a final `child_protocol` failure;
    # a body still running at the cutoff has no accepted result either way.
    timed = {"interrupted": {"state": "failed", "failure": "child_protocol"}}
    expected = {"overrun": ("failed", NO_VALUE), "child": BLOCKED}
    final = report(run.inspect(), expected, timed=timed)
    retained = facts(run.db)
    require(
        len(retained[1]) == 2
        and not [row for row in retained[2] if row[3] == "succeeded"],
        "interrupted or overrun task unexpectedly had accepted work",
    )
    require(
        report(run.invoke("resume", code=1), expected, timed=timed) == final,
        "resume changed the final failures",
    )
    require(report(run.inspect(), expected, timed=timed) == final,
            "post-resume state did not persist")
    require(facts(run.db) == retained, "resume changed attempt history")
    check_effects(run.cwd, effects)


def check_artifact_backed(journey):
    """An artifact store is a value representation, not an execution route
    (stage 3): a passed cutoff settles exactly as without --artifact-root."""
    run = Run(journey, "artifact_past", ROOT_TASK)
    cas = run.cwd / "cas"
    cas.mkdir(mode=0o700)
    timed = {"work": expired()}
    first = report(run.invoke("run", "--artifact-root", cas, code=1), {}, timed=timed)
    retained = facts(run.db)
    require(
        len(retained[0]) == 1 and retained[1:] == ([], []),
        "an artifact-backed past deadline produced an attempt or receipt",
    )
    require(not list(cas.rglob("sha256/*/*")), "a past deadline wrote a store object")
    again = report(run.invoke("resume", "--artifact-root", cas, code=1), {}, timed=timed)
    require(again == first and facts(run.db) == retained,
            "artifact-backed resume changed the expired run")
    check_effects(run.cwd, {})


def check_preflight(journey, site_packages, parent):
    cwd, source = case(journey, "preflight")
    storage, env, snapshot = storage_for(journey, cwd, False)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    retained = parent.snapshot()
    materialize = ROOT_TASK.replace(
        "deadline_at_ms=1", 'deadline_at_ms=1, assets=["example:result"]'
    ).replace("return 42", 'return b"result"')
    assets = (
        ROOT_TASK
        + '\n\n@task(assets=["example:result"])\ndef asset():\n    return 42\n'
    )
    all_done = PAST.replace(
        '@task(after=["work"])', '@task(after=["work"], trigger_rule="all_done")', 1
    )

    def refuse(label, dag, verb, *args, environ=env, error="deadline_at_ms"):
        source.write_text(with_import_probe(PREAMBLE + dag), encoding="utf-8")
        stdout = journey.command(
            label,
            [journey.flow, verb, source, *args],
            cwd=cwd,
            env=environ,
            code=2,
            error=error,
        )
        require(not stdout.strip(), f"{label}: refusal returned a report")
        require(
            untouched_source(cwd, source, cas) and not list(cas.iterdir()),
            f"{label}: imported source, launched native code or wrote files",
        )
        require(
            snapshot() is None and parent.snapshot() == retained,
            f"{label}: created or changed SQLite state",
        )

    pg = {
        **env,
        DSN: f"host='{cwd / 'absent' / journey.secret}' user=postgres dbname=postgres",
    }
    with native_probe(site_packages):
        # Declaration refusals happen while authoring, before any native call.
        for literal in ("0", "-1", "True", "1.0", "'1'", "None", "1 + 1", str(2**63)):
            refuse(
                f"invalid deadline {literal}",
                ROOT_TASK.replace("=1)", f"={literal})"),
                "plan",
            )
        for verb in ("run", "resume"):
            refuse(
                f"PostgreSQL {verb} with loss_policy",
                ROOT_TASK.replace("deadline_at_ms=1", 'deadline_at_ms=1, loss_policy="retry_safe"'),
                verb, "--postgres", environ=pg,
            )
            refuse(f"asset declaration {verb}", assets, verb, *storage)
        refuse(
            "materialize", materialize, "materialize", *storage, "--artifact-root", cas
        )
        refuse(
            "materialize dry-run",
            materialize,
            "materialize",
            "--dry-run",
            "--asset",
            "example:result",
        )
    check_artifact_backed(journey)
    # Route refusals are native admission-table rows: the bundled engine checks
    # the request before launch, reports the code and leaves no state.
    refuse("linked resume", ROOT_TASK, "resume-linked", *storage, error="DEADLINE_REQUEST_SCOPE")
    for target in (["--dry-run"], storage):
        refuse(
            "rerun",
            PAST,
            "rerun",
            "--from-db",
            parent.db,
            "--task",
            "work",
            *target,
            error="DEADLINE_REQUEST_SCOPE",
        )

    # A deadline with retry on PostgreSQL, a deadline beside a trigger rule
    # and a direct native frame whose cutoff differs from the source are the
    # execution engine's plans now (stage 2): the frame is the plan.
    del all_done


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-deadline-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, None)  # Never launch PostgreSQL or Docker.
            journey.install(wheel)
            journey.sentinels += (SOURCE_SENTINEL, PATH_SENTINEL)
            site_packages = install_import_probe(journey)
            parent = check_past(journey, site_packages)
            check_live(journey)
            check_live(journey, yaml=True)
            check_interrupted(journey)
            check_preflight(journey, site_packages, parent)
    except (
        AssertionError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary deadline (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary deadline (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
