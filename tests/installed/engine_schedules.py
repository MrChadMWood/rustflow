"""Missed schedule ticks from an exact installed wheel (S16, PC-11, AU-04).

    python3 -B tests/installed/engine_schedules.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with the
flows ``orders``, ``hours``, ``grid`` and ``civil`` and eleven schedules.
Eight have a ``start`` in the past (``spring``, ``autumn``, ``latest``,
``none``, ``deadline``, ``parts``, ``grid`` and ``history``), so the
deployment's first worker finds the ticks they missed while nothing ran (the
downtime); ``ahead`` and ``fall`` start the day before the next spring and
autumn clock change; and ``days`` is paused, so only an operator starts its
ticks. Its target ``shared`` is a SQLite deployment or (``--postgres``)
a disposable socket-only PostgreSQL 16.4 deployment. No step waits for a
tick: the installed engine reads the host's (SQLite) or the database's
(PostgreSQL) clock, and every expectation is computed from the ``through``
instant each evaluation records. Through the installed ``rflow``:

Year Y is the latest whose last Sundays of March and October in
Europe/Berlin (the clock changes, D and D') are past; ticks a later year
adds are left out of the expectations.

1. ``rflow project show`` lists each schedule's next ticks in UTC and its
   timezone; ``ahead`` (daily 02:30 in Europe/Berlin from the day before the
   next spring change) shows the gap mark and ``fall`` (the same from the
   day before the next autumn change) lists the change's 02:30 once, at its
   first occurrence (``civil_fold``, +02:00), between its neighbours, in
   ``project show --next`` and ``rflow schedules show --next``; after an
   operator skips ``fall``'s first tick ahead, ``show --next`` marks it
   ``skipped`` and lists it in ``skipped_ahead``; the project is planned and
   applied;
2. before any worker, ``rflow schedules skip spring --at INSTANT`` records
   the first of its missed ticks as skipped by an operator;
3. ``spring`` (cron ``30 2 D-1,D,D+1 3 *`` in Europe/Berlin, ``catchup:
   all``, ``max-backlog: 1``, from 1 March Y) is paged oldest first, one
   open request at a time: between ``rflow run --target shared`` rounds,
   ``rflow schedules pause`` and ``resume`` make it due again at once (a
   resumed schedule catches up from its cursor) instead of waiting out the
   backlog retry. The operator-skipped tick is ``recorded``, never run; D's
   02:30, inside the gap, runs once at its end (01:00Z, ``civil_gap``), the
   other at 02:30 of its offset; skipping a dispatched tick is refused with
   ``SCHEDULE_TICK_DISPATCHED``;
4. ``autumn`` (``30 2 D'-1,D',D'+1 10 *``, ``all``, from 1 October Y) runs D'
   02:30, in the fold, once at its first occurrence (00:30Z,
   ``civil_fold``, offset +02:00), between its neighbours;
5. ``latest`` (``every: 1h``, ``catchup: latest``) runs only the latest
   missed tick and coalesces the rest, and skipping a coalesced tick is
   refused with ``SCHEDULE_TICK_PASSED``; ``none`` (``catchup: none``) runs
   none and records them as missed; ``deadline`` (``all`` with
   ``start-deadline: 90m``) records the ticks older than 90 minutes as
   ``missed_deadline`` and runs the rest;
   ``parts`` (``every: 1h``, ``partitions: previous``) runs the latest tick
   of the flow ``hours``, whose asset is partitioned by the hourly UTC
   domain: its request and run select the hour before the tick, which the
   run pins; without ``partitions`` the plan is refused with
   ``SCHEDULE_PARTITION_REQUIRED``, and with ``partitions: current`` (the
   asset has no ``include-open``) with ``SCHEDULE_PARTITION_INVALID``
   naming ``include-open`` (PT-08, the S09 tick-to-partition clause). Its run's outcome is not checked until a partitioned body
   returns its partitions' outputs (PT-06b);
   ``grid`` (``every: 1h``, ``partitions: {hourly: previous, region:
   all}``) runs the latest tick of the flow ``grid``, whose asset is
   partitioned by ``multi(hour=hourly(), region=static(["us", "eu"]))``:
   the rules of both dimensions select the previous hour of each region,
   which its run writes; a rule naming only ``hourly`` is refused at plan
   with ``SCHEDULE_PARTITION_INVALID`` naming ``region``;
6. ``history`` (daily 00:00 UTC, ``catchup: latest``, ``start`` in 2009,
   long before the current five-year period) pins a calendar from 2005
   through fifteen years after the current period's start: the first
   ``rflow run --target`` pass requests and runs today's tick (the latest),
   coalescing every tick since 2009; ``rflow run orders --schedule history
   --tick 2024-02-29T00:00:00Z`` runs that leap-day tick; skipping its 2010
   tick is ``SCHEDULE_TICK_PASSED`` (computed, already coalesced), while
   ``ahead`` (no early ``start``) refuses a tick of the year before the
   current period with ``SCHEDULE_NOT_A_TICK`` naming its pinned range and
   saying to set the schedule's ``start`` earlier, in ``rflow schedules
   skip`` and ``rflow run --tick`` alike;
7. every other run a schedule started succeeded, ``rflow schedules show`` lists
   recent requests newest first and its evaluations, and ``ahead``'s next
   ticks carry the gap;
8. a daily tick's interval is its civil day: ``days`` (daily 00:00 in
   Europe/Berlin, ``paused``, so only an operator starts its ticks) and the
   flow ``civil``, whose task returns ``run_context().interval``. For each
   clock change of year Y, ``rflow run civil --schedule days --tick T`` of
   the midnight that ends the change's day gives the body, and ``rflow
   deploy inspect``'s context, the interval from the midnight before: 23
   hours in March, 25 in October. ``rflow backfills create civil --schedule
   days --from --to`` over the three days around each change (the day
   before, the change and the day after: the fewest that show the short or
   long day between two ordinary ones) has one member per civil midnight,
   none missing and none twice; ``rflow backfills wait`` runs it to the end
   and the three bodies read adjoining intervals of 24, 23 (or 25) and 24
   hours.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_engine_schedules"
DATABASE = "engine_schedules"
HOUR = 3600
PROJECT = """\
version: 1
name: sales
default-target: shared
targets:
  shared:
    backend: {backend}
schedules:
  spring:
    flow: orders
    cron: '30 2 {spring_days} 3 *'
    timezone: Europe/Berlin
    catchup: all
    max-backlog: 1
    start: '{year}-03-01T00:00:00Z'
  autumn:
    flow: orders
    cron: '30 2 {autumn_days} 10 *'
    timezone: Europe/Berlin
    catchup: all
    start: '{year}-10-01T00:00:00Z'
  ahead:
    flow: orders
    cron: '30 2 * * *'
    timezone: Europe/Berlin
    start: '{ahead}'
  fall:
    flow: orders
    cron: '30 2 * * *'
    timezone: Europe/Berlin
    start: '{fall}'
  latest:
    flow: orders
    every: 1h
    start: '{latest}'
  none:
    flow: orders
    every: 1h
    catchup: none
    start: '{none}'
  deadline:
    flow: orders
    every: 1h
    catchup: all
    start-deadline: 90m
    start: '{deadline}'
  parts:
    flow: hours
    every: 1h
{rule}    start: '{parts}'
  grid:
    flow: grid
    every: 1h
    partitions: {grid_rule}
    start: '{grid}'
  history:
    flow: orders
    cron: '0 0 * * *'
    start: '2009-06-01T00:00:00Z'
  days:
    flow: civil
    cron: '0 0 * * *'
    timezone: Europe/Berlin
    paused: true
    start: '{year}-01-01T00:00:00Z'
"""
FLOW = """\
from rflow.local import task


@task
def step():
    return 1
"""


HOURS = """\
from rflow.local import asset, hourly, task

hours = asset("sales:hours", partitions=hourly(), start="2024-01-01T00:00Z")


@task(assets=["sales:hours"], record_assets=True)
def load():
    return {"sales:hours": 1}
"""
RULE = "    partitions: previous\n"
# A multi domain of the hourly UTC domain and a static region.
GRID = """\
from rflow.local import asset, hourly, multi, partition_keys, static, task

grid = asset("sales:grid", partitions=multi(hour=hourly(), region=static(["us", "eu"])))


@task(assets=["sales:grid"], record_assets=True)
def tally():
    return {key: 1 for key in partition_keys(grid)}
"""
GRID_RULE = "{hourly: previous, region: all}"
CIVIL = """\
from rflow.local import run_context, task


@task
def boundary():
    return dict(run_context().interval)
"""


def hour_key(at_s):
    """The hourly UTC domain's key of the hour starting at ``at_s``."""
    return datetime.fromtimestamp(at_s, timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def rfc3339(at_s):
    return datetime.fromtimestamp(at_s, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def key(at_s):
    return datetime.fromtimestamp(at_s, timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def seconds(text):
    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ")
               .replace(tzinfo=timezone.utc).timestamp())


def fold_tick(day):
    """The autumn change's 02:30 in Europe/Berlin at its first occurrence
    (summer time, +02:00): 00:30Z."""
    return {"at": f"{day.isoformat()}T00:30:00Z", "key": f"{day:%Y%m%d}T003000Z",
            "local": f"{day.isoformat()}T02:30:00+02:00", "offset_s": 7200}


def last_sunday(year, month):
    """The day of the last Sunday of ``month``: Europe/Berlin's clock change."""
    return max(day for day in range(25, 32) if date(year, month, day).weekday() == 6)


def hourly(start_s, through_s):
    """The ``every: 1h`` ticks from ``start_s`` through ``through_s``."""
    first = -(-start_s // HOUR) * HOUR
    return list(range(first, through_s + 1, HOUR))


class Case:
    def __init__(self, journey, postgres):
        self.journey = journey
        self.root = journey.root / "engine-schedules"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        (self.project / "flows" / "orders.py").write_text(FLOW)
        (self.project / "flows" / "hours.py").write_text(HOURS)
        (self.project / "flows" / "grid.py").write_text(GRID)
        (self.project / "flows" / "civil.py").write_text(CIVIL)
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            backend = f"{{sqlite: {json.dumps(str(self.root / 'deployment.db'))}}}"
        # Minute-aligned starts in the past, half an hour off the hourly
        # ticks: no expectation sits on a boundary.
        now = int(time.time()) // 60 * 60
        self.starts = {"latest": now - 4 * HOUR - 1800, "none": now - 3 * HOUR - 1800,
                       "deadline": now - 4 * HOUR - 1800, "parts": now - 3 * HOUR - 1800,
                       "grid": now - 3 * HOUR - 1800}
        today = datetime.now(timezone.utc).date()
        self.year = today.year if today > date(today.year, 10, 31) else today.year - 1
        upcoming = today.year if today < date(today.year, 3, 24) else today.year + 1
        self.ahead = date(upcoming, 3, last_sunday(upcoming, 3)) - timedelta(days=1)
        upcoming = today.year if today < date(today.year, 10, 24) else today.year + 1
        self.fall = date(upcoming, 10, last_sunday(upcoming, 10)) - timedelta(days=1)
        # Three days around each change, the change among them.
        self.spring = self.civil(3, last_sunday(self.year, 3))
        self.autumn = self.civil(10, last_sunday(self.year, 10))
        days = lambda ticks: ",".join(str(t["day"]) for t in ticks)  # noqa: E731
        self.text = lambda rule, grid=GRID_RULE: PROJECT.format(  # noqa: E731
            backend=backend, year=self.year, spring_days=days(self.spring),
            autumn_days=days(self.autumn), ahead=f"{self.ahead.isoformat()}T00:00:00Z",
            fall=f"{self.fall.isoformat()}T00:00:00Z",
            rule=rule, grid_rule=grid,
            **{name: rfc3339(at) for name, at in self.starts.items()})
        (self.project / "rflow_project.yml").write_text(self.text(RULE))

    def civil(self, month, change):
        """The 02:30 Europe/Berlin ticks of three days around the clock
        change on day ``change`` of ``month``: UTC instant, key and civil
        rule. In March 02:30 of the change is in the gap and fires at its
        end (03:00 CEST); in October it is in the fold and fires at its
        first occurrence (02:30 CEST)."""
        days = [change - 1, change, change + 1] if change < 31 else [change - 2, change - 1,
                                                                     change]
        ticks = []
        for day in days:
            summer = (day > change) if month == 3 else (day <= change)
            hour, minute = (0, 30) if summer else (1, 30)
            rule = "exact"
            if day == change:
                rule = "civil_gap" if month == 3 else "civil_fold"
                hour, minute = (1, 0) if month == 3 else (0, 30)
            at = int(datetime(self.year, month, day, hour, minute,
                              tzinfo=timezone.utc).timestamp())
            ticks.append({"day": day, "at": rfc3339(at), "key": key(at), "civil": {
                "local": f"{self.year}-{month:02}-{day:02}T02:30:00",
                "offset_s": 7200 if summer or rule == "civil_gap" else 3600, "rule": rule}})
        return ticks

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def schedules(self, *args, code=0, error=None):
        stdout = self.command(f"schedules {' '.join(args)}", "schedules", *args, "--target",
                              "shared", code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def run(self, label):
        """One ``rflow run --target shared`` without a flow: the worker
        evaluates and dispatches due schedules and runs their ticks."""
        result = subprocess.run(
            [self.journey.flow, "run", "--target", "shared"], cwd=self.project,
            env=self.journey.env, capture_output=True, check=False)
        stderr = result.stderr.decode("utf-8", errors="replace")
        require(result.returncode == 0, f"{label}: exit {result.returncode}\n{stderr}")

    def run_state(self, run):
        stdout = self.command(f"inspect {run}", "deploy", "inspect", "--run-id", run,
                              "--target", "shared")
        return json.loads(stdout)

    def requests(self, name, year=True):
        """The schedule's requests by key: of year Y for the civil schedules;
        all of them for the hourly ones, whose ticks can fall in the next
        UTC year when the journey runs near midnight on 31 December."""
        listed = self.schedules("show", name, "--limit", "100")["requests"]
        return {r["key"]: r for r in listed
                if not year or r["key"].startswith(str(self.year))}

    def evaluations(self, name):
        return self.schedules("show", name)["evaluations"]


def project(case):
    # 1. Next ticks with the gap mark; plan and apply.
    shown = case.command("project show", "project", "show", "--next", "3")
    require("next ticks (UTC, then the schedule's timezone):" in shown, f"show: {shown}")
    listed = json.loads(case.command("project show --json", "project", "show", "--json",
                                     "--next", "3"))["next_ticks"]
    gap = [t for t in listed["spring"]["ticks"] if t["rule"] == "civil_gap"]
    require("  ahead (Europe/Berlin)" in shown and "(gap: " in shown, f"gap mark: {shown}")
    ticks = listed["ahead"]["ticks"]
    require([t["rule"] for t in ticks] == ["exact", "civil_gap", "exact"], f"ahead: {ticks}")
    gap = ticks[1]
    day = case.ahead + timedelta(days=1)
    require(gap["named"] == f"{day.isoformat()}T02:30:00"
            and gap["local"] == f"{day.isoformat()}T03:00:00+02:00"
            and gap["at"] == f"{day.isoformat()}T01:00:00Z", f"ahead gap: {gap}")
    # `fall` (daily 02:30 from the day before the next autumn change): the
    # change's 02:30 occurs twice and is listed once, at its first occurrence.
    ticks = listed["fall"]["ticks"]
    require([t["rule"] for t in ticks] == ["exact", "civil_fold", "exact"], f"fall: {ticks}")
    require(ticks[1] == fold_tick(case.fall + timedelta(days=1)) | {"rule": "civil_fold"},
            f"fall fold: {ticks[1]}")
    require("  fall (Europe/Berlin)" in shown and "(fold" in shown, f"fold mark: {shown}")
    case.command("deploy init", "deploy", "init", "--target", "shared")
    # A schedule of a partitioned flow names the partitions its ticks select.
    (case.project / "rflow_project.yml").write_text(case.text(""))
    case.command("plan without partitions", "project", "plan", "--out", case.root / "no.json",
                 code=2, error="SCHEDULE_PARTITION_REQUIRED")
    # `current` selects the open hour, which the asset does not include.
    (case.project / "rflow_project.yml").write_text(case.text("    partitions: current\n"))
    for expected in ("SCHEDULE_PARTITION_INVALID", "include-open"):
        case.command(f"plan with current ({expected})", "project", "plan", "--out",
                     case.root / "current.json", code=2, error=expected)
    # A multi domain is selected by a rule for each of its dimensions.
    (case.project / "rflow_project.yml").write_text(case.text(RULE, "{hourly: previous}"))
    for expected in ("SCHEDULE_PARTITION_INVALID", "region"):
        case.command(f"plan with one dimension ({expected})", "project", "plan", "--out",
                     case.root / "partial.json", code=2, error=expected)
    (case.project / "rflow_project.yml").write_text(case.text(RULE))
    plan = case.root / "plan.json"
    case.command("project plan", "project", "plan", "--out", plan)
    case.command("project apply", "project", "apply", plan)


def skipped(case):
    # 2. An operator skips a missed tick before any worker evaluated it.
    at = case.spring[0]["at"]
    entry = case.schedules("skip", "spring", "--at", at, "--reason", "data was late")
    request = entry["request"]
    require((request["state"], request["reason"], request["run"], entry["replayed"])
            == ("skipped", "operator", None, False), f"skip: {entry}")
    require(request["context"]["skip"]["reason"] == "data was late", f"skip context: {entry}")
    require(case.schedules("skip", "spring", "--at", at, "--reason", "again")["replayed"],
            "a second skip did not replay")
    case.schedules("skip", "spring", "--at", at.replace(":30:00Z", ":31:00Z"), "--reason", "x",
                   code=2, error="SCHEDULE_NOT_A_TICK")


def paged(case):
    # 3. One open request at a time; pause and resume make it due at once.
    through = seconds(case.spring[-1]["at"]) * 1000
    for round_ in range(8):
        case.run(f"round {round_}")
        if int(case.schedules("show", "spring")["schedule"]["cursor"]) >= through:
            break
        case.schedules("pause", "spring")
        resumed = case.schedules("resume", "spring")
        require(resumed["changed"] and resumed["schedule"]["due_at_ms"] is not None,
                f"resume: {resumed}")
    else:
        raise AssertionError("spring was not evaluated through its last missed tick")
    evaluations = case.evaluations("spring")
    for evaluation in evaluations:
        requested = evaluation["explanation"].get("requested", [])
        require(len(requested) <= 1, f"more than max-backlog open: {evaluation}")
    stops = {e["explanation"].get("stopped") for e in evaluations}
    require(stops & {"batch", "backlog"}, f"max-backlog never stopped a pass: {stops}")
    requests = case.requests("spring")
    require(sorted(requests) == [t["key"] for t in case.spring],
            f"spring requests: {sorted(requests)} for {case.spring}")
    skipped_, *ran = case.spring
    row = requests[skipped_["key"]]
    require((row["state"], row["reason"], row["run"]) == ("skipped", "operator", None),
            f"skipped tick: {row}")
    recorded = [e for e in evaluations if skipped_["key"] in e["explanation"].get("recorded", [])]
    require(len(recorded) == 1, f"the evaluator did not keep the operator's skip: {evaluations}")
    for tick in ran:
        row = requests[tick["key"]]
        require(row["state"] == "dispatched" and row["context"]["civil"] == tick["civil"],
                f"{tick}: {row}")
    require([t["civil"]["rule"] for t in ran].count("civil_gap") == 1, f"no gap: {ran}")
    dispatched = next(t for t in ran if t["civil"]["rule"] == "exact")
    case.schedules("skip", "spring", "--at", dispatched["at"], "--reason", "x", code=2,
                   error="SCHEDULE_TICK_DISPATCHED")
    return [requests[t["key"]]["run"] for t in ran]


def fold(case):
    # 4. The fold's tick runs once, at its first occurrence.
    requests = case.requests("autumn")
    require(sorted(requests) == [t["key"] for t in case.autumn],
            f"autumn requests: {sorted(requests)} for {case.autumn}")
    for tick in case.autumn:
        row = requests[tick["key"]]
        require(row["state"] == "dispatched" and row["context"]["civil"] == tick["civil"],
                f"{tick}: {row}")
    return [r["run"] for r in requests.values()]


def modes(case):
    # 5. latest, none and the start deadline, from each evaluation's through.
    runs = []
    first, = case.evaluations("latest")
    through = seconds(first["explanation"]["through"])
    ticks = hourly(case.starts["latest"], through)
    require(len(ticks) >= 4, f"latest missed too few ticks: {ticks}")
    require(first["explanation"]["requested"] == [key(ticks[-1])]
            and first["explanation"]["coalesced"] == {"from": rfc3339(ticks[0]),
                                                      "to": rfc3339(ticks[-2])},
            f"latest: {first}")
    requests = case.requests("latest", year=False)
    require(sorted(requests) == [key(ticks[-1])], f"latest rows: {sorted(requests)}")
    runs.append(requests[key(ticks[-1])]["run"])
    case.schedules("skip", "latest", "--at", rfc3339(ticks[0]), "--reason", "x", code=2,
                   error="SCHEDULE_TICK_PASSED")

    first, = case.evaluations("none")
    ticks = hourly(case.starts["none"], seconds(first["explanation"]["through"]))
    require(first["explanation"].get("missed") == {"from": rfc3339(ticks[0]),
                                                   "to": rfc3339(ticks[-1])}
            and first["explanation"].get("requested", []) == [], f"none: {first}")
    require(case.requests("none", year=False) == {}, "catchup none wrote requests")

    first = case.evaluations("deadline")[0]
    through = seconds(first["explanation"]["through"])
    ticks = hourly(case.starts["deadline"], through)
    late = [t for t in ticks if (through - t) * 1000 > 90 * 60_000]
    fresh = [t for t in ticks if t not in late]
    require(late and fresh, f"deadline ticks: {ticks}")
    require(first["explanation"].get("missed_deadline") == {"from": rfc3339(late[0]),
                                                            "to": rfc3339(late[-1])},
            f"deadline missed: {first}")
    requests = case.requests("deadline", year=False)
    require(sorted(requests) == [key(t) for t in fresh], f"deadline rows: {sorted(requests)}")
    runs.extend(r["run"] for r in requests.values())

    # The partitioned flow's latest tick selects the hour before it.
    first, = case.evaluations("parts")
    ticks = hourly(case.starts["parts"], seconds(first["explanation"]["through"]))
    tick = ticks[-1]
    selection = {"hourly": {"keys": [hour_key(tick - HOUR)]}}
    require(first["explanation"]["requested"] == [key(tick)]
            and first["explanation"]["partitions"] == {key(tick): selection},
            f"parts: {first}")
    request, = case.schedules("show", "parts")["requests"]
    require(request["key"] == key(tick), f"parts requests: {request}")
    require(request["state"] == "dispatched"
            and request["context"]["partitions"] == selection, f"parts request: {request}")
    state = case.run_state(request["run"])
    require(state["context"]["partitions"] == selection, f"parts run: {state}")
    explained = json.loads(case.command(
        "explain parts", "explain", "--run-id", request["run"], "--task", "load", "--target",
        "shared"))
    [output] = explained["partitions"]["outputs"]
    require(output["domain"] == "hourly"
            and [s["key"] for s in output["slices"]] == [hour_key(tick - HOUR)],
            f"parts explain: {explained['partitions']}")
    # The run's outcome is not checked: a partitioned task's body does not
    # yet return its per-partition outputs (PT-06b), so it fails.

    # The multi flow's latest tick selects the previous hour of each region.
    first, = case.evaluations("grid")
    tick = hourly(case.starts["grid"], seconds(first["explanation"]["through"]))[-1]
    selection = {"hourly": {"keys": [hour_key(tick - HOUR)]}, "region": "all"}
    request, = case.schedules("show", "grid")["requests"]
    require(request["key"] == key(tick) and request["state"] == "dispatched"
            and request["context"]["partitions"] == selection, f"grid request: {request}")
    explained = json.loads(case.command(
        "explain grid", "explain", "--run-id", request["run"], "--task", "tally", "--target",
        "shared"))
    [output] = explained["partitions"]["outputs"]
    hour = hour_key(tick - HOUR)
    require(output["domain"] == "hour.region"
            and sorted(s["key"] for s in output["slices"]) == [f"{hour}|eu", f"{hour}|us"],
            f"grid explain: {explained['partitions']}")
    runs.append(request["run"])
    return runs


def history(case):
    # 6. An early start widens the calendar back and keeps today inside.
    first = case.evaluations("history")[-1]
    through = seconds(first["explanation"]["through"])
    today = through // 86400 * 86400
    require(first["result"] == "requested"
            and first["explanation"]["requested"] == [key(today)]
            and first["explanation"]["coalesced"] == {"from": "2009-06-01T00:00:00Z",
                                                      "to": rfc3339(today - 86400)},
            f"history: {first}")
    shown = case.schedules("show", "history")
    plan = json.loads((case.root / "plan.json").read_text())
    entry, = [a for a in plan["actions"] if a["kind"] == "schedule" and a["name"] == "history"]
    calendar = next(v["value"] for v in entry["values"] if v["path"] == "calendar")
    year = datetime.now(timezone.utc).year
    period = year - year % 5
    require((calendar["start_utc"], calendar["end_utc"])
            == (seconds("2005-01-01T00:00:00Z"), seconds(f"{period + 15}-01-01T00:00:00Z")),
            f"history calendar: {calendar['start_utc']}, {calendar['end_utc']}")
    request = next(r for r in shown["requests"] if r["key"] == key(today))
    require(request["state"] == "dispatched", f"history request: {request}")
    runs = [request["run"]]
    case.command("history 2024 tick", "run", "--target", "shared", "orders", "--schedule",
                 "history", "--tick", "2024-02-29T00:00:00Z", "--run-id", "history-2024")
    state = case.run_state("history-2024")
    require(state["state"] == "succeeded"
            and state["context"]["schedule"] == "history"
            and state["context"]["scheduled_at"] == "2024-02-29T00:00:00Z"
            and state["context"]["interval"]["start"] == "2024-02-28T00:00:00Z",
            f"history-2024: {state}")
    case.schedules("skip", "history", "--at", "2010-06-01T00:00:00Z", "--reason", "x",
                   code=2, error="SCHEDULE_TICK_PASSED")
    # Without an early start a tick before the current period is refused,
    # naming the pinned range and the setting that extends it.
    old = f"{period - 1}-01-15T01:30:00Z"
    hint = (f"{old}: outside the pinned calendar horizon of schedule ahead "
            f"({period}-01-01T00:00:00Z to {period + 15}-01-01T00:00:00Z); set the "
            "schedule's start earlier in the project file")
    for expected in ("SCHEDULE_NOT_A_TICK", hint):
        case.schedules("skip", "ahead", "--at", old, "--reason", "x", code=2, error=expected)
        case.command(f"ahead old tick ({expected[:20]})", "run", "--target", "shared", "orders",
                     "--schedule", "ahead", "--tick", old, "--run-id", "ahead-old", code=2,
                     error=expected)
    return runs


def finished(case, runs):
    # 7. Every scheduled run succeeded; show lists recent requests and the
    # next ticks.
    for run in runs:
        state = case.run_state(run)
        require(state["state"] == "succeeded" and state["context"]["kind"] == "schedule",
                f"{run}: {state}")
    shown = case.schedules("show", "autumn")
    recent = [r["key"] for r in shown["recent_requests"]]
    require(recent == sorted(recent, reverse=True) and len(recent) >= 3, f"recent: {shown}")
    require(shown["evaluations"] and shown["evaluations"][0]["result"] == "requested",
            f"evaluations: {shown}")
    shown = case.schedules("show", "ahead", "--next", "3")
    rules = [t["rule"] for t in shown["next_ticks"]]
    day = case.ahead + timedelta(days=1)
    require(rules == ["exact", "civil_gap", "exact"]
            and shown["next_ticks"][1]["at"] == f"{day.isoformat()}T01:00:00Z", f"next: {shown}")
    # The fold among `fall`'s next ticks, and a tick an operator skipped
    # ahead is marked.
    first = f"{case.fall.isoformat()}T00:30:00Z"
    case.schedules("skip", "fall", "--at", first, "--reason", "planned outage")
    shown = case.schedules("show", "fall", "--next", "3")
    ticks = shown["next_ticks"]
    require([t["rule"] for t in ticks] == ["exact", "civil_fold", "exact"], f"fall: {shown}")
    fold = case.fall + timedelta(days=1)
    require({k: ticks[1][k] for k in ("at", "key", "local", "offset_s")} == fold_tick(fold),
            f"fall fold: {ticks[1]}")
    require(ticks[0]["at"] == first and ticks[0].get("skipped")
            and not ticks[1].get("skipped") and not ticks[2].get("skipped"),
            f"skipped mark: {ticks}")
    require([r["key"] for r in shown["skipped_ahead"]] == [ticks[0]["key"]],
            f"skipped ahead: {shown['skipped_ahead']}")


def civil_days(case):
    # 8. A daily tick's interval is its civil day, across both clock changes.
    for month, label, hours in ((3, "spring", 23), (10, "autumn", 25)):
        change = date(case.year, month, last_sunday(case.year, month))

        def midnight(day):
            """00:00 in Europe/Berlin on ``day``, in UTC seconds. The clock
            changes after midnight, so the change's own midnight still has
            the offset of the day before."""
            summer = day > change if month == 3 else day <= change
            return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
                       .timestamp()) - (7200 if summer else 3600)

        marks = [midnight(change + timedelta(days=n)) for n in (-1, 0, 1, 2)]
        intervals = [{"start": rfc3339(start), "end": rfc3339(end)}
                     for start, end in zip(marks, marks[1:])]
        require([(end - start) // HOUR for start, end in zip(marks, marks[1:])]
                == [24, hours, 24], f"{label}: the expected civil days are wrong: {marks}")
        # An operator's tick of the midnight that ends the change's day.
        run = f"days-{label}"
        case.command(f"{label} tick", "run", "--target", "shared", "civil", "--schedule",
                     "days", "--tick", intervals[1]["end"], "--run-id", run)
        state = case.run_state(run)
        require(state["state"] == "succeeded"
                and state["tasks"]["boundary"]["value"] == intervals[1]
                and state["context"]["interval"] == intervals[1]
                and state["context"]["scheduled_at"] == intervals[1]["end"],
                f"{run}: {state}")
        # A backfill of the three days around the change: one member per
        # civil midnight.
        name = f"fill-{label}"
        case.command(f"create {name}", "backfills", "create", "civil", "--schedule", "days",
                     "--from", (change - timedelta(days=1)).isoformat(),
                     "--to", (change + timedelta(days=2)).isoformat(),
                     "--reprocess", "all", "--name", name, "--target", "shared")
        case.command(f"wait {name}", "backfills", "wait", name, "--target", "shared")
        shown = json.loads(case.command(f"show {name}", "backfills", "show", name, "--limit",
                                        "100", "--target", "shared"))
        members = {r["key"]: r["run"] for r in shown["requests"]}
        require(shown["backfill"]["state"] == "completed"
                and shown["coverage"]["succeeded"] == 3
                and sorted(members) == [key(at) for at in marks[1:]],
                f"{name}: {shown['backfill']} {shown['coverage']} {sorted(members)}")
        for at, interval in zip(marks[1:], intervals):
            state = case.run_state(members[key(at)])
            require(state["state"] == "succeeded"
                    and state["tasks"]["boundary"]["value"] == interval
                    and state["context"]["interval"] == interval,
                    f"{name} member {key(at)}: {state}")


def run(journey, postgres):
    case = Case(journey, postgres)
    project(case)
    skipped(case)
    runs = paged(case)
    runs += fold(case)
    runs += modes(case)
    runs += history(case)
    finished(case, runs)
    civil_days(case)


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
        with tempfile.TemporaryDirectory(prefix="rf-engine-schedules-") as temp:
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
        print(f"FAIL installed engine schedules ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine schedules ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
