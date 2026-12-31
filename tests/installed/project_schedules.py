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
   builtin UTC table; each covers the pinned horizon (1 January of the
   current five-year period for fifteen years) with contiguous intervals,
   and ``nightly``'s source is the SHA-256 of the TZif file the installed
   interpreter finds. After ``rflow project apply``, ``rflow schedules
   list`` and ``show`` report both ``active``, owned by the project, due at
   once (due no later than the apply), with no requests; planning again
   changes nothing;
2. (PC11-2) a changed cron makes ``rflow run --target shared orders`` refuse
   with ``PROJECT_NOT_APPLIED`` naming ``update schedule nightly``, writing
   nothing; ``--apply`` applies it and runs, and the schedule keeps its
   cursor; ``paused: true`` applies as ``paused`` with no due time;
   (PC11-14) with ``paused: false`` an operator pause, and with ``paused:
   true`` an operator resume, plans ``drifted`` with the state's before and
   after (also printed), does not block ``rflow run --target``, and the
   apply restores the project's state; with ``paused`` unset neither is
   drift;
3. (PC11-3) removing ``nightly``: ``--apply`` refuses (the plan retires
   schedule nightly), the plan shows ``retire``, the apply makes it
   ``retired``; with ``schedules.on-missing: warn`` a removal only warns
   ``AUTOMATION_MISSING``; declaring it again plans ``reactivate`` and the
   apply makes it ``active`` from that apply; a ``protect: true`` schedule
   fails the plan that would retire it with ``AUTOMATION_PROTECTED``;
   ``hourly`` (every 1h, ``catchup: all``, two days behind, never
   evaluated) retired and declared again has its cursor at the
   reactivating apply and is due then; an automation worker's evaluation
   requests none of its missed ticks and moves it to the first tick after
   the apply;
4. (PC11-4) a schedule naming an undeclared flow is refused with
   ``AUTOMATION_TARGET_MISSING``, and one moved to another flow with
   ``AUTOMATION_CONFLICT``; ``rflow project plan --prune`` that retires flow
   ``load`` lists the schedule ``quarter`` targeting it, and retires it too;
   (PC11-16) ``0 0 30 2 *`` fails ``rflow project show`` with its line and
   ``AUTOMATION_CRON`` and the plan too; ``61 * * * *`` fails the plan
   naming ``schedules.bad.cron`` and the minute field; a ``start`` at the
   pinned calendar's end is ``AUTOMATION_START``, one second before it
   plans; no refused plan writes a row; a ``start`` in 2001 pins its
   calendar from 2000 through the same end, fifteen years after the
   current five-year period's start;
5. (PC11-5) a second project that declares ``nightly`` on the same
   deployment is refused with ``RESOURCE_OWNED_ELSEWHERE``; with
   ``--take-ownership`` it plans ``adopt`` and the apply records the new
   owner while the cursor stays.

The worker ``rflow run --target`` starts evaluates both schedules (AU-02);
no step waits for a tick, and the cron of ``nightly`` falls outside the
journey's minutes, so its cursor is only moved by apply.
"""

import argparse
import calendar
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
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
HOURLY = """\
  hourly:
    flow: orders
    every: 1h
    catchup: all
    start: '{start}'
"""
BAD = """\
  bad:
    flow: orders
    cron: '{cron}'
    start: '{start}'
"""
NOT_APPLIED = "PROJECT_NOT_APPLIED"
# The digest the plan pins: the first TZif file under zoneinfo.TZPATH, else
# the tzdata package, as the installed interpreter finds it.
TZIF_DIGEST = """\
import hashlib, sys, zoneinfo
from pathlib import Path
zone = sys.argv[1]
for directory in zoneinfo.TZPATH:
    candidate = Path(directory, *zone.split("/"))
    if candidate.is_file() and candidate.read_bytes().startswith(b"TZif"):
        data = candidate.read_bytes()
        break
else:
    from importlib import resources
    data = resources.files("tzdata.zoneinfo").joinpath(*zone.split("/")).read_bytes()
print(hashlib.sha256(data).hexdigest())
"""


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
                                    cwd=cwd or self.project, code=code, error=error)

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
            env=self.journey.env, capture_output=True, check=False)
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


def horizon(start_year=None):
    """The pinned horizon: 1 January of the current five-year period (or of
    an earlier start's) through 1 January fifteen years after the current
    period's, so an early start never pushes now outside it."""
    year = time.gmtime().tm_year
    current = year - year % 5
    first = current
    if start_year is not None:
        first = min(first, start_year - start_year % 5)
    return (calendar.timegm((first, 1, 1, 0, 0, 0)),
            calendar.timegm((current + 15, 1, 1, 0, 0, 0)))


def pinned(case, entry, zone, start_year=None):
    """The calendar covers the horizon with contiguous offset intervals."""
    start, end = horizon(start_year)
    value = entry["value"]
    intervals = value["intervals"]
    require((value["zone"], value["start_utc"], value["end_utc"]) == (zone, start, end)
            and intervals[0][0] == start and intervals[-1][1] == end
            and all(a[1] == b[0] for a, b in zip(intervals, intervals[1:])),
            f"{zone} horizon [{start}, {end}): {value['start_utc']}, {value['end_utc']}, "
            f"{intervals[:2]}..{intervals[-1:]}")
    if zone != "UTC":
        python = Path(case.journey.flow).parent / "python"
        digest = case.journey.command("host TZif digest", [python, "-c", TZIF_DIGEST, zone],
                                      cwd=case.root).strip()
        require(entry["source"] == f"tzif:sha256:{digest}",
                f"{zone} source {entry['source']} is not the host TZif {digest}")


def created(case):
    # 1. Planned with pinned calendars, applied, listed and shown.
    case.write(NIGHTLY.format(cron="0 2 * * *", more="") + QUARTER)
    case.command("deploy init", "deploy", "init", "--target", "shared")
    plan = case.apply("first apply")
    applied_ms = int(time.time() * 1000)
    nightly = action(plan, "schedule", "nightly")
    require(nightly["action"] == "create", f"nightly: {nightly}")
    calendar = value(nightly, "calendar")
    require(calendar["origin"] == "derived" and calendar["source"].startswith("tzif:sha256:"),
            f"calendar provenance: {calendar}")
    offsets = {interval[2] for interval in calendar["value"]["intervals"]}
    require(offsets == {-18000, -14400}, f"New York offsets: {offsets}")
    pinned(case, calendar, "America/New_York")
    utc = value(action(plan, "schedule", "quarter"), "calendar")
    require(utc["source"] == "builtin" and len(utc["value"]["intervals"]) == 1, f"utc: {utc}")
    pinned(case, utc, "UTC")
    listed = case.schedules("list")["schedules"]
    require([(s["name"], s["state"], s["flow"], s["managed_by"]) for s in listed]
            == [("nightly", "active", "orders", "project:sales"),
                ("quarter", "active", "load", "project:sales")], f"list: {listed}")
    shown = case.schedules("show", "nightly")
    require(shown["requests"] == [] and shown["open_requests"] == 0, f"show: {shown}")
    row = shown["schedule"]
    require(row["due_at_ms"] is not None and row["due_at_ms"] <= applied_ms
            and row["cursor"] is not None, f"not due at once: {row}")
    require(case.schedules("show", "quarter")["requests"] == [], "quarter has requests")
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


def drifted(case):
    # 2b. (PC11-14) An operator's pause or resume against the project's
    # `paused` is drift: planned with before and after, not blocking
    # `rflow run --target`, restored by the apply; with `paused` unset it is
    # not drift.
    for declared, operator, before, after in ((False, "pause", "paused", "active"),
                                              (True, "resume", "active", "paused")):
        more = f"    paused: {str(declared).lower()}\n"
        case.write(NIGHTLY.format(cron="30 3 * * 1-5", more=more) + QUARTER)
        case.apply(f"declare paused: {declared}")
        require(case.show("nightly")["state"] == after, f"declared {after}")
        case.schedules(operator, "nightly")
        plan = case.plan(f"plan after an operator {operator}")
        entry = action(plan, "schedule", "nightly")
        require(entry["action"] == "drifted"
                and entry["drift"] == {"state": {"before": before, "after": after}},
                f"drift: {entry}")
        printed = case.command(f"plan text after an operator {operator}", "project", "plan",
                               "--out", case.root / "drift.json")
        require(f"drifted schedule nightly (an operator left it {before}; the project sets "
                f"{after})" in printed, f"drift text: {printed}")
        case.run(f"run --target with drift after {operator}")
        require(case.show("nightly")["state"] == before, "a run restored the drift")
        case.apply(f"restore after {operator}")
        require(case.show("nightly")["state"] == after, f"the apply did not restore {after}")
    case.write(NIGHTLY.format(cron="30 3 * * 1-5", more="") + QUARTER)
    case.apply("unset paused")
    for operator in ("resume", "pause"):
        case.schedules(operator, "nightly")
        plan = case.plan(f"plan with paused unset after {operator}")
        require(plan["changes"] == 0 and action(plan, "schedule", "nightly")["action"] != "drifted",
                f"drift with paused unset: {plan['actions']}")
    case.schedules("resume", "nightly")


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
    # A schedule two days behind, never evaluated, retired and declared
    # again: due from the reactivating apply, its missed ticks never run.
    start = time.strftime("%Y-%m-%dT%H:00:00Z", time.gmtime(time.time() - 2 * 86400))
    declared = NIGHTLY.format(cron="30 3 * * 1-5", more="") + QUARTER
    case.write(declared + HOURLY.format(start=start))
    case.apply("create hourly")
    row = case.show("hourly")
    require(row["cursor"] == str(calendar.timegm(time.strptime(start, "%Y-%m-%dT%H:%M:%SZ"))
                                 * 1000 - 1), f"hourly from its start: {row}")
    case.write(declared)
    case.apply("retire hourly")
    require(case.show("hourly")["state"] == "retired", "hourly was not retired")
    case.write(declared + HOURLY.format(start=start))
    before_ms = int(time.time() * 1000)
    plan = case.apply("reactivate hourly")
    after_ms = int(time.time() * 1000)
    require(action(plan, "schedule", "hourly")["action"] == "reactivate", f"hourly: {plan}")
    row = case.show("hourly")
    require(row["state"] == "active" and before_ms <= int(row["cursor"]) <= after_ms
            and row["due_at_ms"] is not None, f"hourly not due from the apply: {row}")
    require(row["due_at_ms"] == int(row["cursor"]), f"hourly not due at once: {row}")
    # The worker's evaluation finds no tick between the apply and now: no
    # request, and its next tick is the first after the apply.
    case.command("evaluate hourly", "worker", "--target", "shared", "--role", "automation",
                 "--once", "--no-maintenance")
    shown = case.schedules("show", "hourly", "--limit", "100")
    evaluated = shown["schedule"]
    origin = calendar.timegm(time.strptime(start, "%Y-%m-%dT%H:%M:%SZ")) * 1000
    following = origin + ((int(row["cursor"]) - origin) // 3_600_000 + 1) * 3_600_000
    # (A tick after the apply that passed meanwhile is requested on time.)
    late = [r["key"] for r in shown["requests"]
            if calendar.timegm(time.strptime(r["key"], "%Y%m%dT%H%M%SZ")) * 1000 < following]
    require(evaluated["last_evaluated_at_ms"] is not None and late == []
            and evaluated["due_at_ms"] >= following, f"catch-up after reactivation: {shown}")
    case.write(declared)
    case.apply("retire hourly again")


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


def refused(case):
    # 4b. (PC11-16) Cron and start refusals before the store is touched.
    declared = NIGHTLY.format(cron="30 3 * * 1-5", more="")
    before = case.dump()
    case.write(declared + BAD.format(cron="0 0 30 2 *", start="2026-01-01T00:00:00Z"))
    line = next(n for n, text in enumerate(
        (case.project / "rflow_project.yml").read_text().splitlines(), 1) if "0 0 30 2" in text)
    case.command("show a cron that never matches", "project", "show", code=2,
                 error=f"rflow_project.yml:{line}: schedules.bad.cron: AUTOMATION_CRON: the "
                       "day-of-month and month fields never match a date")
    case.plan("plan a cron that never matches", code=2, error="AUTOMATION_CRON")
    case.write(declared + BAD.format(cron="61 * * * *", start="2026-01-01T00:00:00Z"))
    for expected in ("schedules.bad.cron", "AUTOMATION_CRON", 'the minute field "61"'):
        case.plan(f"plan an invalid minute ({expected})", code=2, error=expected)
    end = horizon()[1]
    at_end = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(end))
    case.write(declared + BAD.format(cron="0 2 * * *", start=at_end))
    for expected in ("AUTOMATION_START", "schedule bad", f"pinned calendar ({at_end})"):
        case.plan(f"plan a start at the calendar's end ({expected})", code=2, error=expected)
    require(case.dump() == before, "a refused plan wrote rows")
    # Just before the end is accepted; an earlier start widens the horizon
    # back to its own five-year period and keeps its end.
    just = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(end - 1))
    case.write(declared + BAD.format(cron="0 2 * * *", start=just))
    case.plan("plan a start before the calendar's end")
    case.write(declared + BAD.format(cron="0 2 * * *", start="2001-06-01T00:00:00Z"))
    plan = case.plan("plan an early start")
    pinned(case, value(action(plan, "schedule", "bad"), "calendar"), "UTC", start_year=2001)
    case.write(declared)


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
    drifted(case)
    retired(case)
    targets(case)
    refused(case)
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
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed project schedules ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project schedules ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
