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

from flow_sdk.local import RetryTask, task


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
HELD = ("held", NO_VALUE)
PENDING = ("pending", NO_VALUE)


def expired(cutoff):
    return {"status": "deadline_expired", "deadline_at_ms": cutoff}


def report(stdout, expected, *, timed=None):
    # Keep the shared shape/type checks for all ordinary rows. Only the two
    # time-bearing variants may carry timestamps, and their rows must be exact.
    payload = json.loads(stdout)
    timed = timed or {}
    for name, row in timed.items():
        actual = payload["tasks"].pop(name, None)
        key = (
            "deadline_at_ms"
            if row["status"] == "deadline_expired"
            else "eligible_at_ms"
        )
        require(
            actual == row and type(actual[key]) is int,
            f"{name}: expected {row}, got {actual}",
        )
    return check_report(json.dumps(payload), expected) | timed


def facts(db):
    # Public reports omit native pins, attempt IDs, and receipts. Observe them
    # without manufacturing claims, modifying deadlines or starting a writer.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        return tuple(
            conn.execute(query).fetchall()
            for query in (
                "SELECT run, revision, task, definition, inputs, predecessors, "
                "deadline_at_ms, retry_delay_ms, retry_max, epoch "
                "FROM invocation ORDER BY task",
                "SELECT task, epoch, state, id FROM attempt ORDER BY task, epoch",
                "SELECT task, epoch, commit_id, digest, succeeded, bundle "
                "FROM accepted ORDER BY task",
                "SELECT task, epoch, failed_at_ms, eligible_at_ms "
                "FROM preview_retry_failure ORDER BY task, epoch",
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
    timed = {"work": expired(1)}
    report(run.invoke("run", code=1), expected, timed=timed)
    retained = facts(run.db)
    require(
        len(retained[0]) == 4 and retained[1:] == ([], [], []),
        "past deadline produced an attempt, receipt or retry",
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

    first = run.invoke("run", "--workers", "2", code=1)
    retained = facts(run.db)
    pins, attempts, receipts, failures = retained
    require(
        [(row[2], *row[6:]) for row in pins]
        == [
            ("child", None, None, None, 0),
            ("earlier", cutoff, EARLIER_DELAY_MS, 1, 1),
            ("later", cutoff, LATER_DELAY_MS, 1, 1),
            ("timely", cutoff, None, None, 1),
        ],
        "original cutoff, retry policy or invocation epochs were not retained",
    )
    require(
        [(task, epoch, state) for task, epoch, state, _ in attempts]
        == [
            ("earlier", 1, "retry_failed"),
            ("later", 1, "retry_failed"),
            ("timely", 1, "accepted"),
        ],
        "expected exactly one classified failure per retry task and one timely acceptance",
    )
    require(
        len(receipts) == 1
        and receipts[0][0] == "timely"
        and receipts[0][4] == 1
        and receipts[0][5] is not None,
        "missing timely receipt or unexpected retry receipt",
    )
    require(
        [(task, epoch, eligible - failed) for task, epoch, failed, eligible in failures]
        == [("earlier", 1, EARLIER_DELAY_MS), ("later", 1, LATER_DELAY_MS)],
        "retry eligibility was reset or truncated to the cutoff",
    )
    earlier, later = (row[3] for row in failures)
    require(now_ms() < earlier < cutoff < later, "fixture missed the live retry window")
    pending = {
        task: {"status": "retry_waiting", "eligible_at_ms": eligible}
        for task, _, _, eligible in failures
    }
    expected = {"timely": ("succeeded", False), "child": PENDING}
    initial = report(first, expected, timed=pending)
    require(
        report(run.inspect(), expected, timed=pending) == initial,
        "source-free inspect changed live status",
    )
    require(
        report(run.invoke("resume", code=1), expected, timed=pending) == initial,
        "early exact resume changed live status or eligibility",
    )
    require(now_ms() < earlier, "early resume consumed the live retry window")
    require(facts(run.db) == retained, "early exact resume changed stored facts")
    effects = {"timely": 1, "earlier": 1, "later": 1}
    check_effects(run.cwd, effects)

    # No active RustFlow process when the earlier eligibility and cutoff pass.
    # The other retry still has not reached its original eligibility.
    wait_until_eligible(cutoff, max_delay_ms=LIVE_MS)
    require(now_ms() < later, "fixture missed the precedence window after cutoff")
    # Had the now-eligible retry dispatched, its body would return success.
    (run.cwd / "retry-ready").touch()
    timed = dict.fromkeys(("earlier", "later"), expired(cutoff))
    expected["child"] = BLOCKED
    after = report(run.inspect(), expected, timed=timed)
    require(
        after["timely"] == initial["timely"], "cutoff changed timely accepted result"
    )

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
        stdout = run.invoke("resume", code=2, error="does not match")
        require(not stdout.strip(), "drift refusal returned a report")
        require(run.snapshot() == before, "drift refusal changed the store")
        check_effects(run.cwd, effects)
        path.write_bytes(original)

    resumed = report(
        run.invoke("resume", "--workers", "2", code=1), expected, timed=timed
    )
    require(resumed == after and now_ms() < later, "resume changed post-cutoff status")
    require(run.snapshot() == before, "post-cutoff resume wrote to SQLite")
    # A WAL writer reservation permits readers but rules out worker
    # registration. Exact idle resume must not need a writer even with two
    # requested workers. Retain the unlocked check above to detect writes.
    with closing(sqlite3.connect(run.db)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        locked = run.snapshot()
        require(
            report(run.invoke("resume", "--workers", "2", code=1), expected, timed=timed)
            == after,
            "reserved writer changed post-cutoff resume status",
        )
        require(run.snapshot() == locked, "reserved-writer resume changed SQLite state")
    require(
        report(run.inspect(), expected, timed=timed) == after,
        "source-free inspect did not preserve the exact cutoff",
    )
    require(facts(run.db) == retained, "expiry changed retry history, pins or receipts")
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
    require(
        result.returncode in (1, 2),
        f"unexpected interrupted run exit {result.returncode}",
    )
    effects = {"interrupted": 1, "overrun": 1}
    check_effects(run.cwd, effects)
    # The exchange is permitted to stop early to leave time for acceptance.
    wait_until_eligible(cutoff, max_delay_ms=LIVE_MS)
    expected = {"interrupted": HELD, "overrun": HELD, "child": BLOCKED}
    held = report(run.inspect(), expected)
    retained = facts(run.db)
    require(
        len(retained[1]) == 2 and retained[2:] == ([], []),
        "interrupted or overrun task unexpectedly had accepted work or a retry",
    )
    require(
        report(run.invoke("resume", code=1), expected) == held,
        "resume changed the hold",
    )
    require(report(run.inspect(), expected) == held, "post-resume hold did not persist")
    require(facts(run.db) == retained, "resume changed held attempt history")
    check_effects(run.cwd, effects)


def check_preflight(journey, site_packages, parent):
    cwd, source = case(journey, "preflight")
    storage, env, snapshot = storage_for(journey, cwd, False)
    placement = cwd / "placement.json"
    placement.write_text(json.dumps({"profiles": {"worker": {"capabilities": []}}}))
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
            set(cwd.iterdir()) == {source, placement, cas} and not list(cas.iterdir()),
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
    # Route refusals are native admission-table rows: the bundled engine checks
    # the request before launch, reports the code and leaves no state.
    for verb in ("run", "resume"):
        config = {"profiles": {"worker": {"capabilities": []}}}
        if verb == "resume":
            config["expected_revision"] = 1
        placement.write_text(json.dumps(config))
        refuse(
            f"PostgreSQL {verb} with retry",
            ROOT_TASK.replace("deadline_at_ms=1", 'deadline_at_ms=1, retry={"delay_ms": 1}'),
            verb, "--postgres", environ=pg, error="POSTGRES_DEADLINE_WITH_RETRY",
        )
        refuse(
            f"artifact {verb}", ROOT_TASK, verb, *storage, "--artifact-root", cas,
            error="DEADLINE_REQUEST_SCOPE",
        )
        refuse(
            f"placement {verb}", ROOT_TASK, verb, *storage, "--placement", placement,
            error="DEADLINE_REQUEST_SCOPE",
        )
        # A deadline beside a trigger rule is the execution engine's (stage 2);
        # the frozen old route refuses it natively.
        refuse(f"all_done co-plan {verb}", all_done, verb, *storage,
               error="DEADLINE_WITH_TRIGGER_RULE")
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

    # A direct native frame may not omit or extend the cutoff in source.
    native = site_packages / "flow_sdk/_bin/flow-local"
    dag = with_import_probe(PREAMBLE + ROOT_TASK)
    for fields in ({}, {"deadline_at_ms": 2**63 - 1}):
        frame = json.dumps({
            "version": 1,
            "source": dag,
            "tasks": [{"name": "work", "inputs": {}, **fields}],
        })
        result = subprocess.run(
            [native, "run", *storage, "--python", journey.flow.with_name("python"),
             "--workers", "1"],
            input=frame, cwd=cwd, env=env, text=True, capture_output=True,
            timeout=15, check=False,
        )
        require(
            result.returncode == 2 and not result.stdout
            and result.stderr == "flow-local: invalid version-1 ordinary DAG request\n",
            "native deadline mismatch was not refused",
        )
        require(
            set(cwd.iterdir()) == {source, placement, cas} and snapshot() is None,
            "native deadline mismatch left effects",
        )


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
