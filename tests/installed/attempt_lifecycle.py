"""Verify recorded attempt instants, worker hosts and bounded failure text.

An installed `flow` runs a three-task DAG on SQLite or on socket-only
PostgreSQL 16.4: `up` succeeds, `mid` fails once with a classified retry and
then definitively, and `down` never runs. `flow inspect --attempts` must show
coordinator instants, the configured node name and slot of every worker, the
worker-reported body times and usage, and redacted failure messages.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from time import sleep, time_ns

from local_preview import NO_VALUE, ROOT, check_report, command, db_snapshot, require
from ordinary_retry import install_sqlite_venv
from postgres_preview import Journey

DELAY_MS = 250
NODE = "journey-node-7"
SECRETS = ("hunter2", "bob:pw1", "s3cr3tvalue")

SOURCE = f"""\
from pathlib import Path

from flow_sdk.local import RetryTask, task


@task
def up():
    return 1


@task(inputs={{"up": "up"}}, retry={{"delay_ms": {DELAY_MS}}})
def mid(up):
    marker = Path("mid.attempts")
    first = not marker.exists()
    with marker.open("a", encoding="utf-8") as attempts:
        attempts.write("attempt\\n")
    if first:
        raise RetryTask("connect failed password=hunter2 at postgres://bob:pw1@db/x")
    raise ValueError("still broken\\n  token=s3cr3tvalue")


@task(inputs={{"mid": "mid"}})
def down(mid):
    Path("down.ran").touch()
    return mid
"""


def now_ms():
    return time_ns() // 1_000_000


def check_lifecycle(report, before, after, eligible):
    require(
        set(report) == {"version", "clock", "read_at_ms", "runs", "workers", "attempts"}
        and report["version"] == 1,
        f"unexpected lifecycle report shape: {sorted(report)}",
    )
    text = json.dumps(report)
    require(not any(secret in text for secret in SECRETS), "a secret reached the report")
    workers = {worker["incarnation"]: worker for worker in report["workers"]}
    require(len(workers) == 4, "expected two slots for each of run and resume")
    for worker in workers.values():
        require(worker["host"]["node"] == NODE, f"wrong node name: {worker['host']}")
        slot = worker["host"]["slot"]
        require(
            slot is not None and 0 <= slot["index"] < slot["count"] <= 2,
            f"missing or invalid worker slot: {worker}",
        )
        require(
            before <= worker["registered_at_ms"] <= after, "registration instant out of range"
        )
    # Run and resume each register slots 0 and 1 of their two-worker group.
    require(
        sorted(
            (w["logical_id"], w["host"]["slot"]["index"], w["host"]["slot"]["count"])
            for w in workers.values()
        )
        == [("local-worker-1", 0, 2)] * 2 + [("local-worker-2", 1, 2)] * 2,
        f"the two-worker run did not record slots 0 and 1 of 2: {report['workers']}",
    )
    attempts = {(a["invocation"]["task"], a["epoch"]): a for a in report["attempts"]}
    require(
        sorted(attempts) == [("mid", 1), ("mid", 2), ("up", 1)],
        f"unexpected attempts: {sorted(attempts)}",
    )
    for attempt in attempts.values():
        require(attempt["worker"] in workers, "attempt worker is not a registered worker")
        require(
            before <= attempt["ready_at_ms"] <= attempt["claimed_at_ms"]
            <= attempt["ended_at_ms"] <= after,
            f"coordinator instants out of order: {attempt}",
        )
        body = attempt["report"]
        require(body is not None, f"missing worker report: {attempt}")
        require(
            attempt["claimed_at_ms"] - 1000 <= body["started_at_ms"] <= body["finished_at_ms"]
            <= attempt["ended_at_ms"] + 1000,
            f"worker-reported body times implausible: {attempt}",
        )
        require(
            type(body["cpu_ms"]) is int and body["cpu_ms"] >= 0
            and type(body["peak_rss_bytes"]) is int and body["peak_rss_bytes"] > 1 << 20,
            f"missing usage: {body}",
        )
    up, first, second = attempts["up", 1], attempts["mid", 1], attempts["mid", 2]
    require(
        (up["status"], first["status"], second["status"])
        == ("succeeded", "retry_scheduled", "failed"),
        "unexpected attempt statuses",
    )
    require(up["report"]["failure_message"] is None, "success recorded failure text")
    require(first["ready_at_ms"] >= up["ended_at_ms"], "successor ready before predecessor end")
    # The retried attempt became ready at its stored retry eligibility.
    require(
        second["ready_at_ms"] == eligible
        # Eligibility is taken from the retry decision's own clock read,
        # which precedes the recorded end within the same transaction.
        and first["claimed_at_ms"] + DELAY_MS <= eligible <= first["ended_at_ms"] + DELAY_MS,
        f"retry ready {second['ready_at_ms']} is not its eligibility {eligible} "
        f"after claim {first['claimed_at_ms']} and end {first['ended_at_ms']}",
    )
    require(
        first["report"]["failure_message"]
        == "flow_sdk.local.RetryTask: connect failed password=[REDACTED] at "
        "postgres://[REDACTED]@db/x",
        f"unexpected retry message: {first['report']['failure_message']}",
    )
    require(
        second["report"]["failure_message"] == "ValueError: still broken token=[REDACTED]",
        f"unexpected failure message: {second['report']['failure_message']}",
    )
    (run,) = report["runs"]
    require(
        (run["invocations"], run["attempts"], run["running_attempts"]) == (3, 3, 0)
        and run["created_at_ms"] <= run["started_at_ms"] == up["claimed_at_ms"]
        and run["finished_at_ms"] == second["ended_at_ms"],
        f"unexpected run summary: {run}",
    )


def journey(cwd, flow, storage, invoke, snapshot):
    source = cwd / "dag.py"
    source.write_text(SOURCE, encoding="utf-8")
    before = now_ms() - 5
    first = invoke(
        "run with a classified retry", [flow, "run", source, *storage, "--workers", "2"], code=1
    )
    deadline = json.loads(first)["tasks"]["mid"].get("eligible_at_ms")
    require(type(deadline) is int, f"mid did not wait for a retry: {first}")
    sleep(max(0, deadline - now_ms() + 100) / 1000)
    expected = {
        "up": ("succeeded", 1),
        "mid": ("failed", NO_VALUE),
        "down": ("blocked", NO_VALUE),
    }
    resumed = check_report(
        invoke("resume to the definitive failure",
               [flow, "resume", source, *storage, "--workers", "2"], code=1),
        expected,
    )
    after = now_ms() + 5
    require(not (cwd / "down.ran").exists(), "the blocked successor ran")
    require((cwd / "mid.attempts").read_text() == "attempt\n" * 2, "expected two mid attempts")
    retained = snapshot()
    # The default report keeps its exact shape.
    require(
        check_report(invoke("default inspect", [flow, "inspect", *storage]), expected)
        == resumed,
        "default inspection changed",
    )
    report = json.loads(invoke("attempt inspect", [flow, "inspect", "--attempts", *storage]))
    require(snapshot() == retained, "attempt inspection wrote to the store")
    check_lifecycle(report, before, after, deadline)
    return report


def check_sqlite(root, wheel):
    flow, env = install_sqlite_venv(root, wheel)
    env = {**env, "RUSTFLOW_NODE_NAME": NODE}
    cwd = root / "sqlite"
    cwd.mkdir()
    db = cwd / "run.sqlite"

    def invoke(label, argv, *, code=0):
        return command(label, argv, cwd, env, code=code)

    return journey(cwd, flow, ["--db", db], invoke,
                   lambda: db_snapshot(db, ignore_empty_wal=True))


def check_postgres(root, wheel, image):
    docker = shutil.which("docker")
    require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
    require(
        len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
        "set TMPDIR to a shorter path for Unix sockets",
    )
    pg = Journey(root, Path(docker).resolve())
    pg.install(wheel)
    cwd = root / "postgres"
    cwd.mkdir()
    with pg.server(image):
        db = "attempt_lifecycle"
        pg.sql("postgres", f"CREATE DATABASE {db}")
        env = {**pg.flow_env(db), "RUSTFLOW_NODE_NAME": NODE}

        def invoke(label, argv, *, code=0):
            return pg.command(label, argv, cwd=cwd, env=env, code=code)

        return journey(cwd, pg.flow, ["--postgres"], invoke, lambda: pg.snapshot(db))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image")
    parser.add_argument("--report", type=Path, help="write the attempt report here")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-life-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                report = check_postgres(root, wheel, args.image)
            else:
                report = check_sqlite(root, wheel)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed attempt lifecycle ({backend}): {error}", file=sys.stderr)
        return 1
    if args.report is not None:
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"PASS installed attempt lifecycle ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
