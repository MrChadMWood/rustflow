"""Schedules as project resources (PC-11, AU-04), from an exact installed wheel.

    python3 -B tests/installed/project_schedules.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with the
flows ``orders`` and ``load`` and the schedules ``nightly`` (cron in
America/New_York) and ``quarter`` (every 15m), whose target ``shared`` is a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment. Through the installed ``rflow``:

1. (PC11-1) ``rflow project plan`` creates both schedules; ``nightly`` shows
   the derived ``calendar`` compiled from the host's (or the wheel's
   ``tzdata``) zone data, with EST and EDT offsets, and ``quarter`` the
   builtin UTC table. After ``rflow project apply``, ``rflow schedules
   list`` and ``show`` report both ``active``, owned by the project, due at
   once, with no requests; planning again changes nothing;
2. (PC11-2) a changed cron makes ``rflow run --target shared orders`` refuse
   with ``PROJECT_NOT_APPLIED`` naming ``update schedule nightly``, writing
   nothing; ``--apply`` applies it and runs, and the schedule keeps its
   cursor; ``paused: true`` applies as ``paused`` with no due time;
3. (PC11-3) removing ``nightly``: ``--apply`` refuses (the plan retires
   schedule nightly), the plan shows ``retire``, the apply makes it
   ``retired``; with ``schedules.on-missing: warn`` a removal only warns
   ``AUTOMATION_MISSING``; declaring it again plans ``reactivate`` and the
   apply makes it ``active`` from that apply; a ``protect: true`` schedule
   fails the plan that would retire it with ``AUTOMATION_PROTECTED``;
4. (PC11-4) a schedule naming an undeclared flow is refused with
   ``AUTOMATION_TARGET_MISSING``, and one moved to another flow with
   ``AUTOMATION_CONFLICT``; ``rflow project plan --prune`` that retires flow
   ``load`` lists the schedule ``quarter`` targeting it, and retires it too;
5. (PC11-5) a second project that declares ``nightly`` on the same
   deployment is refused with ``RESOURCE_OWNED_ELSEWHERE``; with
   ``--take-ownership`` it plans ``adopt`` and the apply records the new
   owner while the cursor stays.

The worker ``rflow run --target`` starts evaluates both schedules (AU-02);
no step waits for a tick, and the cron of ``nightly`` falls outside the
journey's minutes, so its cursor is only moved by apply.
"""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_schedules"
DATABASE = "schedules"
PROJECT = """\
version: 1
name: {name}
default-target: shared
targets:
  shared:
    backend: {backend}
{extra}"""
FLOW = """\
from rflow.local import task


@task
def step():
    return 1
"""
NIGHTLY = """\
  nightly:
    flow: orders
    cron: '{cron}'
    timezone: America/New_York
{more}"""
QUARTER = """\
  quarter:
    flow: load
    every: 15m
    catchup: {mode: all, order: sequential, on-failure: skip, batch: 4}
"""
NOT_APPLIED = "PROJECT_NOT_APPLIED"


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "schedules"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        for flow in ("orders", "load"):
            (self.project / "flows" / f"{flow}.py").write_text(FLOW)
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            self.backend = f"{{sqlite: {json.dumps(str(self.database))}}}"

    def write(self, schedules, extra="", project=None, name="sales"):
        body = f"schedules:\n{schedules}" if schedules else "schedules: {}\n"
        (project or self.project).joinpath("rflow_project.yml").write_text(
            PROJECT.format(name=name, backend=self.backend, extra=body + extra))

    def command(self, label, *args, code=0, error=None, cwd=None):
        return self.journey.command(label, [self.journey.flow, *args],
                                    cwd=cwd or self.project, code=code, error=error,
                                    timeout=300)

    def plan(self, label, *flags, code=0, error=None, cwd=None):
        out = self.root / "plan.json"
        out.unlink(missing_ok=True)
        self.command(label, "project", "plan", "--out", out, "--json", *flags, code=code,
                     error=error, cwd=cwd)
        return json.loads(out.read_text()) if code == 0 else None

    def apply(self, label, *flags, cwd=None):
        plan = self.plan(f"{label}: plan", *flags, cwd=cwd)
        self.command(f"{label}: apply", "project", "apply", self.root / "plan.json", "--json",
                     cwd=cwd)
        return plan

    def schedules(self, *args, code=0, error=None):
        stdout = self.command(f"schedules {' '.join(args)}", "schedules", *args, "--target",
                              "shared", code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def show(self, name):
        return self.schedules("show", name)["schedule"]

    def run(self, label, *args, code=0, error=None):
        result = subprocess.run(
            [self.journey.flow, "run", "--target", "shared", *args], cwd=self.project,
            env=self.journey.env, capture_output=True, timeout=300, check=False)
        stdout, stderr = (data.decode("utf-8", errors="replace")
                          for data in (result.stdout, result.stderr))
        require(result.returncode == code,
                f"{label}: expected exit {code}, got {result.returncode}\n{stdout}\n{stderr}")
        if error is not None:
            require(error in stderr, f"{label}: expected {error}: {stderr}")
        return stderr

    def refused(self, label, *args, error=NOT_APPLIED):
        before = self.dump()
        stderr = self.run(label, *args, code=2, error=error)
        require(self.dump() == before, f"{label}: a refused run wrote rows")
        return stderr

    def dump(self):
        if self.postgres:
            return self.journey.command("pg_dump", [
                *self.journey.docker, "exec", self.journey.name, "pg_dump", "-h",
                "/run/rustflow", "-U", "postgres", "-d", DATABASE, "--data-only", "--schema",
                SCHEMA, "--no-owner"])
        connection = sqlite3.connect(self.database)
        try:
            return "\n".join(connection.iterdump())
        finally:
            connection.close()


def action(plan, kind, name):
    found = [a for a in plan["actions"] if a["kind"] == kind and a["name"] == name]
    require(len(found) == 1, f"no single action for {kind} {name}: {plan['actions']}")
    return found[0]


def value(entry, path):
    return next(v for v in entry["values"] if v["path"] == path)


def created(case):
    # 1. Planned with pinned calendars, applied, listed and shown.
    case.write(NIGHTLY.format(cron="0 2 * * *", more="") + QUARTER)
    case.command("deploy init", "deploy", "init", "--target", "shared")
    plan = case.apply("first apply")
    nightly = action(plan, "schedule", "nightly")
    require(nightly["action"] == "create", f"nightly: {nightly}")
    calendar = value(nightly, "calendar")
    require(calendar["origin"] == "derived" and calendar["source"].startswith("tzif:sha256:"),
            f"calendar provenance: {calendar}")
    offsets = {interval[2] for interval in calendar["value"]["intervals"]}
    require(offsets == {-18000, -14400}, f"New York offsets: {offsets}")
    utc = value(action(plan, "schedule", "quarter"), "calendar")
    require(utc["source"] == "builtin" and len(utc["value"]["intervals"]) == 1, f"utc: {utc}")
    listed = case.schedules("list")["schedules"]
    require([(s["name"], s["state"], s["flow"], s["managed_by"]) for s in listed]
            == [("nightly", "active", "orders", "project:sales"),
                ("quarter", "active", "load", "project:sales")], f"list: {listed}")
    shown = case.schedules("show", "nightly")
    require(shown["requests"] == [] and shown["open_requests"] == 0, f"show: {shown}")
    row = shown["schedule"]
    require(row["due_at_ms"] is not None and row["cursor"] is not None, f"row: {row}")
    case.schedules("show", "absent", code=2, error="SCHEDULE_NOT_FOUND")
    require(case.plan("plan again")["changes"] == 0, "a second plan changed something")
    return row


def changed(case, first):
    # 2. An unapplied schedule change is PROJECT_NOT_APPLIED; --apply applies it.
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="") + QUARTER)
    stderr = case.refused("run after a schedule edit", "orders")
    require("(update schedule nightly)" in stderr, f"schedule edit: {stderr}")
    stderr = case.run("run --apply", "orders", "--apply")
    require("applied update schedule nightly" in stderr, f"--apply: {stderr}")
    row = case.show("nightly")
    require(row["cursor"] == first["cursor"] and row["state"] == "active", f"updated: {row}")
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="    paused: true\n") + QUARTER)
    case.apply("pause")
    row = case.show("nightly")
    require(row["state"] == "paused" and row["due_at_ms"] is None, f"paused: {row}")
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="    paused: false\n") + QUARTER)
    case.apply("resume")
    require(case.show("nightly")["state"] == "active", "resume did not apply")


def retired(case):
    # 3. Removal retires (never through --apply), warn keeps, declaring again
    # reactivates, protect refuses.
    case.write(QUARTER)
    stderr = case.refused("run --apply that would retire", "orders", "--apply")
    require("the plan retires schedule nightly" in stderr, f"retire refusal: {stderr}")
    case.write("  on-missing: warn\n" + QUARTER)
    plan = case.plan("plan with on-missing warn")
    require([w["code"] for w in plan["warnings"]] == ["AUTOMATION_MISSING"], f"warn: {plan}")
    require(plan["changes"] == 0, f"warn planned a change: {plan}")
    case.write(QUARTER)
    plan = case.apply("retire")
    entry = action(plan, "schedule", "nightly")
    require(entry["action"] == "retire" and entry["open_requests"] == 0, f"retire: {entry}")
    row = case.show("nightly")
    require(row["state"] == "retired" and row["due_at_ms"] is None, f"retired: {row}")
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="    protect: true\n") + QUARTER)
    plan = case.apply("reactivate")
    require(action(plan, "schedule", "nightly")["action"] == "reactivate", f"reactivate: {plan}")
    row = case.show("nightly")
    require(row["state"] == "active" and row["revision"] == 1, f"reactivated: {row}")
    case.write(QUARTER)
    case.plan("plan retiring a protected schedule", code=2, error="AUTOMATION_PROTECTED")
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="") + QUARTER)
    case.apply("unprotect")


def targets(case):
    # 4. Targets are checked, never moved, and a retired flow lists its
    # schedules.
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="").replace("orders", "absent")
               + QUARTER)
    case.plan("plan naming an undeclared flow", code=2, error="AUTOMATION_TARGET_MISSING")
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="").replace("orders", "load")
               + QUARTER)
    case.plan("plan moving a schedule", code=2, error="AUTOMATION_CONFLICT")
    (case.project / "flows" / "load.py").unlink()
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more=""))
    plan = case.apply("prune load", "--prune")
    flow = action(plan, "flow", "load")
    require(flow["action"] == "retire"
            and [a["name"] for a in flow["automations"]] == ["quarter"], f"flow retire: {flow}")
    require(action(plan, "schedule", "quarter")["action"] == "retire", f"quarter: {plan}")
    require(case.show("quarter")["state"] == "retired", "quarter was not retired")


def adopted(case):
    # 5. Another project's schedule is refused, then adopted on request.
    before = case.show("nightly")
    other = case.root / "other"
    (other / "flows").mkdir(parents=True)
    (other / "flows" / "orders.py").write_text(FLOW)
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="    max-backlog: 4\n"),
               project=other, name="billing")
    case.plan("plan of another project", code=2, error="RESOURCE_OWNED_ELSEWHERE", cwd=other)
    plan = case.apply("adopt", "--take-ownership", cwd=other)
    entry = action(plan, "schedule", "nightly")
    require(entry["action"] == "adopt" and entry["managed_by"] == "project:sales",
            f"adopt: {entry}")
    row = case.show("nightly")
    require(row["managed_by"] == "project:billing" and row["cursor"] == before["cursor"],
            f"adopted: {row}")


def run(journey, postgres):
    case = Case(journey, postgres)
    first = created(case)
    changed(case, first)
    retired(case)
    targets(case)
    adopted(case)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-schedules-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                run(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed project schedules ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project schedules ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
