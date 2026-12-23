"""Prove installed scalar YAML retry admission and exact-source continuation."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require
from ordinary_retry import install_sqlite_venv, now_ms, pending, wait_until_eligible
from postgres_preview import Journey

SOURCE = '''\
from pathlib import Path

from flow_sdk.local import RetryTask


def effect(name):
    with Path("effects").open("a", encoding="utf-8") as out:
        out.write(name + "\\n")


def upstream():
    effect("upstream")
    return int(Path("seed").read_text())


def work(value):
    assert type(value) is int and value == 41
    effect("work")
    if not Path("ready").exists():
        raise RetryTask()
    return value + 1


def collect(value):
    assert type(value) is int and value == 42
    effect("collect")
    return False
'''
MANIFEST = """\
schema_version: 1
dag_id: classified
producers:
  upstream:
    callable: tasks.upstream
  work:
    callable: tasks.work
    inputs: {value: {task: upstream, output: result}}
  collect:
    callable: tasks.collect
    inputs: {value: {task: work, output: result}}
"""
SDK_RESUME = """\
import json
import sys

from flow_sdk.local import LocalRunIncomplete, resume

source, manifest, *storage = sys.argv[1:]
backend = {"postgres": True} if storage == ["--postgres"] else {"db": storage[1]}
try:
    report = resume(source, yaml=manifest, **backend)
except LocalRunIncomplete as incomplete:
    print(json.dumps(incomplete.report))
    raise SystemExit(1) from None
print(json.dumps(report))
"""

# The execution engine's pins, receipts and attempt history, read without
# writing. A failed attempt that was followed by a scheduled retry is one the
# invocation spent a retry on; its end is the anchor of the chosen delay.
QUERIES = (
    "SELECT run, revision, task, definition, inputs FROM {s}invocation ORDER BY task",
    "SELECT task, epoch, commit_id, status, outcome FROM {s}acceptance ORDER BY task",
    "SELECT task, epoch, state, id FROM {s}attempt ORDER BY task, epoch",
    "SELECT a.epoch, a.ended_at_ms FROM {s}attempt a JOIN {s}invocation i USING (run, task) "
    "WHERE a.task = 'work' AND a.state = 'failed' AND a.epoch <= i.retries_used ORDER BY a.epoch",
)
SQLITE_QUERIES = tuple(query.format(s="") for query in QUERIES)
PG_QUERIES = tuple(query.format(s="flow_native_v2.") for query in QUERIES)


def manifest_with_retry(clause):
    return MANIFEST.replace("    callable: tasks.work\n", f"    callable: tasks.work\n    retry: {clause}\n")


def check_effects(marker, work, *, collect=False):
    expected = "upstream\n" + "work\n" * work + ("collect\n" if collect else "")
    require(marker.read_text() == expected, "accepted predecessor, retry, or consumer repeated/skipped")


def check_retry(cwd, flow, storage, invoke, snapshot, rows, *, extended=False):
    source, manifest = cwd / "tasks.py", cwd / "dag.yaml"
    seed, marker = cwd / "seed", cwd / "effects"
    delay_ms = 4_000 if extended else 6_000
    count = 2 if extended else 1
    clause = f"{{delay_ms: {delay_ms}, max_retries: {count}, backoff: "
    clause += "exponential}" if extended else "fixed}"
    declaration = manifest_with_retry(clause).encode().replace(b"\n", b"\r\n")
    implementation = SOURCE.rstrip("\n").encode().replace(b"\n", b"\r\n")
    manifest.write_bytes(declaration)
    seed.write_text("41", encoding="utf-8")
    cli = [source, "--yaml", manifest, *storage]
    sdk = [flow.with_name("python"), "-I", "-c", SDK_RESUME, source, manifest, *storage]
    inspect = [flow, "inspect", *storage]
    accepted = {"upstream": ("succeeded", 41), "collect": ("pending", NO_VALUE)}

    # The import is syntactically admissible but would fail if planning
    # evaluated it. Both commands must still lower the complete declaration.
    source.write_bytes(b"from math import nonexistent_rustflow_member\r\n" + implementation)
    plan = json.loads(invoke("passive retry plan", [flow, "plan", source, "--yaml", manifest, "--json"]))
    work = next(task for task in plan["tasks"] if task["name"] == "work")
    policy = {"delay_ms": delay_ms}
    if extended:
        policy.update(max_retries=count, backoff="exponential")
    require(work["retry"] == policy, "static plan did not retain the literal retry policy")
    listing = json.loads(invoke("passive retry list", [flow, "list", source, "--yaml", manifest, "--json"]))
    require(
        [(task["name"], task["inputs"]) for task in listing["tasks"]]
        == [("collect", {"value": "work"}), ("upstream", {}), ("work", {"value": "upstream"})],
        "static listing lost scalar bindings",
    )
    require(not marker.exists() and rows() is None, "planning touched task bodies or the store")
    source.write_bytes(implementation)

    started = now_ms()
    # A run follows its retries to settlement: stop after the first attempts
    # of upstream and work so the retry stays scheduled across processes.
    stdout = invoke("run to first classified retry", [flow, "run", *cli, "--max-attempts", "2"],
                    code=1)
    previous_attempts, previous_failures = [], []
    # Re-evaluating upstream now would yield a different result.
    seed.write_text("7", encoding="utf-8")
    for epoch in range(1, count + 1):
        delay = delay_ms * 2 ** (epoch - 1)
        deadline = pending(stdout, "work", accepted, started, delay)
        first_report = json.loads(stdout)
        pins, receipts, attempts, failures = state = rows()
        if epoch == 1:
            require(len(pins) == 3 and len(receipts) == 1 and receipts[0][0] == "upstream",
                    "missing invocation pins or original upstream receipt")
            original_pins, original_receipt = pins, receipts[0]
        require((pins, receipts) == (original_pins, [original_receipt]), "pending retry changed retained pins")
        require(
            [(task, number) for task, number, _, _ in attempts]
            == [("upstream", 1), *(("work", number) for number in range(1, epoch + 1))]
            and (epoch == 1 or attempts[:-1] == previous_attempts)
            and attempts[-1][2] == "failed",
            "unexpected attempt count, epochs or classified state",
        )
        require(
            failures == [*previous_failures, (epoch, deadline - delay)],
            "chosen retry eligibility/count not retained",
        )
        previous_attempts, previous_failures = attempts, failures
        check_effects(marker, epoch)

        retained = snapshot()
        source.unlink()
        manifest.unlink()
        require(json.loads(invoke("source-free inspect", inspect)) == first_report,
                "source-free inspect changed pending eligibility or accepted result")
        require(snapshot() == retained, "source-free inspection wrote to the store")
        source.write_bytes(implementation)
        manifest.write_bytes(declaration)
        require(now_ms() < deadline, "setup consumed the early-reopen window")
        # An executing resume waits for the retry inside the process; a
        # resume with no slots verifies the exact plan and reports without work.
        require(
            json.loads(invoke("early verifying resume", [flow, "resume", *cli, "--slots", "0"]))
            == first_report,
            "early resume moved eligibility or ran pending work",
        )
        require(now_ms() < deadline, "early resume crossed the stored eligibility time")
        require(rows() == state, "early resume changed receipt or retry attempts")
        check_effects(marker, epoch)

        wait_until_eligible(deadline, max_delay_ms=delay)
        if epoch == 1:
            retained = snapshot()
            for path, changed, diagnostic in (
                (manifest, declaration + b"# comment-only edit\r\n", "resume"),
                (source, implementation + b"\r\n# comment-only edit", "resume"),
                (manifest, manifest_with_retry("{delay_ms: true}").encode(), "malformed"),
            ):
                path.write_bytes(changed)
                require(
                    not invoke(f"eligible {diagnostic} refusal ({path.name})", [flow, "resume", *cli], code=2),
                    "refusal emitted a partial run report",
                )
                require(snapshot() == retained and rows() == state, "refusal changed durable state")
                check_effects(marker, epoch)
                path.write_bytes(declaration if path == manifest else implementation)

        if epoch == count:
            (cwd / "ready").touch()
        started = now_ms()
        # Before the last retry, stop after one attempt so the next stays scheduled.
        reopen = sdk if epoch == count else [flow, "resume", *cli, "--max-attempts", "1"]
        stdout = invoke("eligible resume", reopen, code=0 if epoch == count else 1)

    expected = {"upstream": ("succeeded", 41), "work": ("succeeded", 42), "collect": ("succeeded", False)}
    check_report(stdout, expected)
    pins, receipts, attempts, failures = rows()
    require(pins == original_pins and len(receipts) == 3 and receipts[1] == original_receipt,
            "completion rewrote the original invocation or upstream receipt")
    require(
        [(task, number) for task, number, _, _ in attempts]
        == [("collect", 1), *(row[:2] for row in previous_attempts), ("work", count + 1)]
        and attempts[1:-1] == previous_attempts and failures == previous_failures,
        "completion changed the retry history or ran extra attempts",
    )
    check_effects(marker, count + 1, collect=True)
    retained = snapshot()
    require(json.loads(invoke("completed inspect", inspect)) == json.loads(stdout), "reopen changed completion")
    require(snapshot() == retained, "completed inspection wrote to the store")
    require(json.loads(invoke("resume completed run", [flow, "resume", *cli])) == json.loads(stdout),
            "completed resume changed the report")
    require(rows() == (pins, receipts, attempts, failures), "completed resume changed durable attempt history")
    check_effects(marker, count + 1, collect=True)


def check_terminal(cwd, flow, storage, invoke, snapshot, rows, *, exception, enabled):
    source, manifest = cwd / "tasks.py", cwd / "dag.yaml"
    source.write_text(SOURCE.replace("raise RetryTask()", exception), encoding="utf-8")
    manifest.write_text(manifest_with_retry("{delay_ms: 1}") if enabled else MANIFEST, encoding="utf-8")
    (cwd / "seed").write_text("41", encoding="utf-8")
    cli = [source, "--yaml", manifest, *storage]
    expected = {"upstream": ("succeeded", 41), "work": ("failed", NO_VALUE), "collect": ("blocked", NO_VALUE)}
    first = check_report(invoke("non-retryable run", [flow, "run", *cli], code=1), expected)
    state = rows()
    require(not state[3] and [row[:2] for row in state[2]] == [("upstream", 1), ("work", 1)],
            "terminal failure scheduled a retry")
    require(check_report(invoke("non-retryable resume", [flow, "resume", *cli], code=1), expected) == first,
            "terminal failure changed after reopen")
    require(rows() == state, "terminal reopen changed attempts or receipts")
    check_effects(cwd / "effects", 1)


def check_fresh_refusal(cwd, flow, storage, invoke, snapshot, rows, *, clause):
    source, manifest = cwd / "tasks.py", cwd / "dag.yaml"
    source.write_text(SOURCE, encoding="utf-8")
    manifest.write_text(manifest_with_retry(clause), encoding="utf-8")
    require(not invoke("fresh retry refusal", [flow, "run", source, "--yaml", manifest, *storage], code=2),
            "invalid retry emitted a partial run report")
    require(set(cwd.iterdir()) == {source, manifest} and rows() is None,
            "invalid policy created a store or task effects")


def cases(root, flow, configure):
    suite = [
        ("fixed", check_retry, {}),
        ("ordinary_error", check_terminal, {"exception": "raise ValueError()", "enabled": True}),
        ("no_opt_in", check_terminal, {"exception": "raise RetryTask()", "enabled": False}),
        ("subclass", check_terminal, {
            "exception": "class Derived(RetryTask): pass\n        raise Derived()", "enabled": True,
        }),
        ("malformed", check_fresh_refusal, {"clause": "{delay_ms: true}"}),
    ]
    # The engine runs the exact extended budget on both backends.
    suite.append(("extended", check_retry, {"extended": True}))
    for name, check, opts in suite:
        cwd = root / name
        cwd.mkdir()
        check(cwd, flow, *configure(cwd), **opts)


def check_sqlite(root, wheel):
    flow, env = install_sqlite_venv(root, wheel)

    def configure(cwd):
        db = cwd / "run.sqlite"

        def invoke(label, argv, *, code=0):
            return command(label, argv, cwd, env, code=code)

        def rows():
            if not db.exists():
                return None
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
                return tuple(con.execute(query).fetchall() for query in SQLITE_QUERIES)

        return ["--db", db], invoke, lambda: db_snapshot(db, ignore_empty_wal=True), rows

    cases(root, flow, configure)


def check_postgres(root, wheel, image):
    docker = shutil.which("docker")
    require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
    require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "use a shorter TMPDIR for PostgreSQL")
    journey = Journey(root, Path(docker).resolve())
    journey.install(wheel)

    def configure(cwd):
        db = "yaml_retry_" + cwd.name
        journey.sql("postgres", f"CREATE DATABASE {db}")

        def invoke(label, argv, *, code=0):
            return journey.command(label, argv, cwd=cwd, env=journey.flow_env(db), code=code)

        def rows():
            if not journey.sql(db, "SELECT to_regclass('flow_native_v2.invocation')").strip():
                return None
            results = []
            for query in PG_QUERIES:
                result = journey.sql(db, f"SELECT row_to_json(q) FROM ({query}) q")
                results.append([tuple(json.loads(line).values()) for line in result.splitlines()])
            return tuple(results)

        return ["--postgres"], invoke, lambda: journey.snapshot(db), rows

    with journey.server(image):
        cases(root, journey.flow, configure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use socket-only PostgreSQL 16")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-yr-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed YAML retry ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed YAML retry ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
