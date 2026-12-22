"""Verify object-passing tasks with all_done joins and deadlines on an installed backend.

An unconfigured `flow run` graph that passes stored values runs on the
execution engine, which pins control-only `all_done` joins and absolute task
cutoffs in each invocation, in one plan and beside classified retries. The
join settles on a stored success and a definitive failure; a past cutoff
fails only its own task before any attempt (failure "deadline"), and an
`all_done` join after it then runs, because that failure is settled; a join
also settles after an output-codec failure; a retried producer commits one
value; and bounded runs, exact resume and source-free inspection repeat no
work. Every accepted cutoff task was accepted before its cutoff. Asset
declarations on object plans stay refused before any state.
"""

import argparse
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import time_ns

from local_preview import ROOT, require
from postgres_preview import Journey

SENTINEL = "R32_OBJECT_SCHEDULE_FAILURE_5E1A"

JOIN = f'''\
from pathlib import Path
from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(output_codec="json")
def produce():
    record("produce")
    return {{"rows": [1, 2, 3]}}


@task(inputs={{"rows": "produce"}}, output_codec="json")
def total(rows):
    record("total")
    return {{"sum": sum(rows["rows"])}}


@task(output_codec="json")
def broken():
    record("broken")
    raise ValueError("{SENTINEL}")


@task(after=["broken", "total"], trigger_rule="all_done", output_codec="json")
def summarize():
    record("summarize")
    return {{"joined": True}}


@task(inputs={{"summary": "summarize", "total": "total"}})
def after_join(summary, total):
    record("after_join")
    return summary["joined"] and total["sum"] == 6
'''

DEADLINES = '''\
from pathlib import Path
from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(output_codec="json", deadline_at_ms=FUTURE)
def produce():
    record("produce")
    return {"rows": [1, 2, 3]}


@task(inputs={"rows": "produce"}, output_codec="json")
def total(rows):
    record("total")
    return {"sum": sum(rows["rows"])}


@task(output_codec="json", deadline_at_ms=PAST)
def late():
    record("late")
    return {"late": True}
'''

# Joins, cutoffs and a retried producer in one plan, with trusted pickle and
# JSON objects. PostgreSQL keeps a cutoff task without retry, so the retried
# producer has none on either backend.
COMBINED = f'''\
from pathlib import Path
from flow_sdk.local import RetryTask, task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")
    return Path(name + ".effect").read_text(encoding="utf-8").count("\\n")


@task(output_codec="pickle", deadline_at_ms=FUTURE)
def produce():
    record("produce")
    return ({{"rows": [1, 2, 3]}}, b"\\x00\\xff")


@task(output_codec="json", retry={{"delay_ms": 1, "max_retries": 2}})
def flaky():
    if record("flaky") < 3:
        raise RetryTask()
    return {{"attempts": 3}}


@task(output_codec="json", deadline_at_ms=PAST)
def late():
    record("late")
    return {{"late": True}}


@task(inputs={{"rows": "produce", "flaky": "flaky"}}, output_codec="json")
def total(rows, flaky):
    record("total")
    assert rows[1] == b"\\x00\\xff"
    return {{"sum": sum(rows[0]["rows"]) + flaky["attempts"]}}


@task(output_codec="json")
def broken():
    record("broken")
    raise ValueError("{SENTINEL}")


# A managed-object stage failure: the encoded value exceeds its pinned limit.
@task(output_codec={{"id": "json", "max_bytes": 8}})
def oversized():
    record("oversized")
    return {{"rows": list(range(100))}}


@task(after=["broken", "flaky", "oversized", "total"], trigger_rule="all_done",
      output_codec="json", deadline_at_ms=FUTURE)
def summarize():
    record("summarize")
    return {{"joined": True}}


@task(after=["late", "produce"], trigger_rule="all_done")
def blocked():
    record("blocked")
    return True


@task(inputs={{"summary": "summarize", "total": "total"}})
def after_join(summary, total):
    record("after_join")
    return summary["joined"] and total["sum"] == 9
'''

ASSETS = '''\
from flow_sdk.local import task


@task(output_codec="json", assets=["ns:objects"])
def produce():
    return {"rows": [1]}
'''


def now_ms():
    return time_ns() // 1_000_000


def effects(cwd):
    return {
        path.stem: path.read_text(encoding="utf-8").count("\n")
        for path in sorted(cwd.glob("*.effect"))
    }


def statuses(report):
    return {name: task["state"] for name, task in report["tasks"].items()}


def stored(task):
    """A task's accepted value: its output descriptor (a declared-codec
    value is reported by digest, not decoded)."""
    output = task.get("outputs", {}).get("return")
    require(output and output["digest"].startswith("sha256:"), f"no accepted value: {task}")
    return output


class Backend:
    def __init__(self, journey, postgres):
        self.journey, self.postgres, self.count = journey, postgres, 0

    def storage(self, cwd, name):
        if not self.postgres:
            return ["--db", cwd / "run.sqlite"], self.journey.env
        self.count += 1
        db = f"object_schedule_{name}_{self.count}"
        self.journey.sql("postgres", f"CREATE DATABASE {db}")
        self.db = db
        return ["--postgres"], self.journey.flow_env(db)

    def rows(self, cwd, columns, table):
        if self.postgres:
            query = f"SELECT json_build_array({columns}) FROM flow_native_v2.{table}"
            return sorted(tuple(json.loads(line))
                          for line in self.journey.sql(self.db, query).splitlines())
        with closing(sqlite3.connect((cwd / "run.sqlite").as_uri() + "?mode=ro", uri=True)) as con:
            return sorted(con.execute(f"SELECT {columns} FROM {table}").fetchall())

    def native(self, cwd):
        """Durable invocation pins, attempts and acceptances."""
        return (
            self.rows(cwd, "task, state, epoch, deadline_at_ms", "invocation"),
            self.rows(cwd, "task, status, outcome, accepted_at_ms", "acceptance"),
            self.rows(cwd, "task, trigger_rule", "invocation"),
        )


def joins(rules):
    return [task for task, rule in rules if rule == "all_done"]


def cutoff_evidence(native):
    """Tasks accepted before their pinned cutoff; a cutoff that passed
    first leaves no acceptance."""
    pins = {task: deadline for task, _, _, deadline in native[0]}
    return {task: pins[task] is not None and accepted < pins[task]
            for task, _, _, accepted in native[1]}


def run_and_resume(journey, backend, name, source_text):
    cwd = journey.root / name
    cwd.mkdir()
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    source = cwd / "dag.py"
    source.write_text(source_text, encoding="utf-8")
    storage, env = backend.storage(cwd, name)
    argv = [source, *storage, "--artifact-root", cas, "--run-id", name]
    report = json.loads(journey.command(
        f"{name}: run", [journey.flow, "run", *argv, "--workers", "2"], cwd=cwd, env=env, code=1))
    require(report["route"] == "engine", f"{name}: not an engine run")
    retained, before = backend.native(cwd), effects(cwd)
    resumed = json.loads(journey.command(
        f"{name}: exact resume", [journey.flow, "resume", *argv], cwd=cwd, env=env, code=1))
    require(resumed == report, f"{name}: exact resume changed the report")
    require(backend.native(cwd) == retained and effects(cwd) == before,
            f"{name}: exact resume changed native state or repeated a body")
    source.unlink()
    inspect = [journey.flow, "inspect", *storage, "--run-id", name]
    inspected = json.loads(journey.command(f"{name}: source-free inspect", inspect, cwd=cwd, env=env))
    require(inspected == report, f"{name}: source-free inspection changed the report")
    return report, retained, before


def check_join(journey, backend):
    report, native, seen = run_and_resume(journey, backend, "join", JOIN)
    tasks = report["tasks"]
    require(statuses(report) == {
        "after_join": "succeeded", "broken": "failed", "produce": "succeeded",
        "summarize": "succeeded", "total": "succeeded",
    }, f"unexpected join statuses: {statuses(report)}")
    require(tasks["after_join"]["value"] is True, f"join consumer value: {tasks['after_join']}")
    contracts = {stored(tasks[name])["codec_contract"] for name in ("produce", "total", "summarize")}
    require(len(contracts) == 1, f"the JSON values do not share one codec contract: {contracts}")
    require(seen == {name: 1 for name in tasks}, f"each body runs exactly once: {seen}")
    rules = joins(native[2])
    require(rules == ["summarize"], f"unexpected join pin: {rules}")
    return {"join": statuses(report)}


def check_deadlines(journey, backend):
    start = now_ms()
    source = DEADLINES.replace("FUTURE", str(start + 600_000)).replace("PAST", str(start - 1_000))
    report, native, seen = run_and_resume(journey, backend, "deadlines", source)
    require(statuses(report) == {
        "late": "failed", "produce": "succeeded", "total": "succeeded",
    }, f"unexpected deadline statuses: {statuses(report)}")
    late = report["tasks"]["late"]
    require(late["failure"] == "deadline" and late["attempts"] == 0,
            f"expired task did not fail at its cutoff: {late}")
    require(seen == {"produce": 1, "total": 1}, f"a past cutoff ran a body: {seen}")
    pins = {task: deadline for task, _, _, deadline in native[0]}
    require(pins == {"late": start - 1_000, "produce": start + 600_000, "total": None},
            f"cutoffs were not pinned: {pins}")
    # The producer was accepted before its cutoff; total has none.
    require(cutoff_evidence(native) == {"produce": True, "total": False},
            f"unexpected cutoff evidence: {native[1]}")
    return {"deadlines": statuses(report)}


def check_combined(journey, backend):
    """Joins, cutoffs and retries in one plan across bounded runs and resume."""
    name = "combined"
    cwd = journey.root / name
    cwd.mkdir()
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    start = now_ms()
    source = cwd / "dag.py"
    source.write_text(
        COMBINED.replace("FUTURE", str(start + 600_000)).replace("PAST", str(start - 1_000)),
        encoding="utf-8",
    )
    storage, env = backend.storage(cwd, name)
    argv = [source, *storage, "--artifact-root", cas, "--run-id", name, "--trust-codecs"]
    # Each bounded command runs exactly one attempt and exits incomplete.
    bounded = json.loads(journey.command(
        f"{name}: bounded run", [journey.flow, "run", *argv, "--max-attempts", "1"],
        cwd=cwd, env=env, code=1))
    require(sum(effects(cwd).values()) == 1, f"{name}: bounded run ran {effects(cwd)}")
    # A cutoff is checked when the task is claimed: it never starts a body.
    require(bounded["tasks"]["late"]["attempts"] == 0 and "late" not in effects(cwd),
            f"{name}: past cutoff was admitted: {bounded['tasks']['late']}")
    for step in range(2):
        before = sum(effects(cwd).values())
        journey.command(
            f"{name}: bounded resume {step}", [journey.flow, "resume", *argv, "--max-attempts", "1"],
            cwd=cwd, env=env, code=1)
        require(sum(effects(cwd).values()) == before + 1,
                f"{name}: bounded resume {step} ran {effects(cwd)}")
    report = json.loads(journey.command(
        f"{name}: resume", [journey.flow, "resume", *argv], cwd=cwd, env=env, code=1))
    # A deadline failure is settled, so the all_done join after it runs.
    require(statuses(report) == {
        "after_join": "succeeded", "blocked": "succeeded", "broken": "failed",
        "flaky": "succeeded", "late": "failed", "oversized": "failed",
        "produce": "succeeded", "summarize": "succeeded", "total": "succeeded",
    }, f"unexpected combined statuses: {statuses(report)}")
    tasks = report["tasks"]
    require(tasks["late"]["failure"] == "deadline" and tasks["late"]["attempts"] == 0,
            f"{name}: past cutoff ran: {tasks['late']}")
    require(tasks["oversized"].get("failure_class") == "output_codec"
            and "max_bytes" in tasks["oversized"].get("failure_message", "")
            and "outputs" not in tasks["oversized"],
            f"{name}: oversized value was not an output-codec failure: {tasks['oversized']}")
    require(tasks["after_join"]["value"] is True, f"combined consumer value: {tasks['after_join']}")
    require(tasks["flaky"]["attempts"] == 3 and tasks["flaky"]["retries_used"] == 2,
            f"{name}: flaky retries: {tasks['flaky']}")
    json_contracts = {stored(tasks[task])["codec_contract"] for task in ("flaky", "total", "summarize")}
    require(len(json_contracts) == 1
            and stored(tasks["produce"])["codec_contract"] not in json_contracts,
            f"{name}: produce is not a pickle value beside JSON values")
    seen = effects(cwd)
    require(seen == {
        "after_join": 1, "blocked": 1, "broken": 1, "flaky": 3, "oversized": 1, "produce": 1,
        "summarize": 1, "total": 1,
    }, f"unexpected combined body runs: {seen}")
    retained = backend.native(cwd)
    pins = {task: (epoch, deadline) for task, _, epoch, deadline in retained[0]}
    require(pins["produce"][1] == pins["summarize"][1] == start + 600_000
            and pins["late"][1] == start - 1_000,
            f"{name}: cutoffs were not pinned: {pins}")
    require(joins(retained[2]) == ["blocked", "summarize"],
            f"{name}: unexpected join pins: {retained[2]}")
    require(pins["flaky"][0] == 3, f"{name}: flaky epochs: {pins}")
    cutoff = cutoff_evidence(retained)
    require(cutoff == {
        "after_join": False, "blocked": False, "broken": False, "flaky": False, "oversized": False,
        "produce": True, "summarize": True, "total": False,
    }, f"{name}: unexpected cutoff evidence: {retained[1]}")
    resumed = json.loads(journey.command(
        f"{name}: exact resume", [journey.flow, "resume", *argv], cwd=cwd, env=env, code=1))
    require(resumed == report, f"{name}: exact resume changed the report")
    require(backend.native(cwd) == retained and effects(cwd) == seen,
            f"{name}: exact resume changed native state or repeated a body")
    source.unlink()
    inspected = json.loads(journey.command(
        f"{name}: source-free inspect", [journey.flow, "inspect", *storage, "--run-id", name],
        cwd=cwd, env=env))
    require(inspected == report, f"{name}: source-free inspection changed the report")
    return {name: statuses(report)}


def check_assets_refused(journey, backend):
    cwd = journey.root / "assets"
    cwd.mkdir()
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    (cwd / "dag.py").write_text(ASSETS, encoding="utf-8")
    storage, env = backend.storage(cwd, "assets")
    out = journey.command(
        "object plan with assets refuses",
        [journey.flow, "run", cwd / "dag.py", *storage, "--artifact-root", cas],
        cwd=cwd, env=env, code=2, error="output_codec cannot share a plan with asset declarations",
    )
    require(not out.strip() and not list(cwd.glob("run.sqlite*")) and not list(cas.iterdir()),
            "refused object assets wrote state or a report")
    if backend.postgres:
        require(journey.sql(backend.db, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip() == "t",
                "refused object assets initialized PostgreSQL")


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
    label = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-object-schedule-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            require(not args.postgres or docker is not None, "Docker with cached PostgreSQL 16 is required")
            journey = Journey(root, docker)
            journey.sentinels += (SENTINEL,)
            journey.install(wheel)
            backend = Backend(journey, args.postgres)
            if args.postgres:
                with journey.server(args.image, expected_major=16):
                    result = {**check_join(journey, backend), **check_deadlines(journey, backend),
                              **check_combined(journey, backend)}
                    check_assets_refused(journey, backend)
            else:
                result = {**check_join(journey, backend), **check_deadlines(journey, backend),
                          **check_combined(journey, backend)}
                check_assets_refused(journey, backend)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed object schedule ({label}): {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    print(f"PASS installed object schedule ({label}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
