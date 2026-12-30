"""Mixed assets and partitions on the execution engine (R32-D, S09, S11),
from an exact installed wheel.

    python3 -B tests/installed/engine_partitions_d.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey applies one project to a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment, and drives it only through the installed ``rflow``
(``project plan``/``apply``, ``partitions add``/``retire``, ``run --target
--partition(s) [--dry-run]`` and ``inspect``). Every task body runs per
partition: it reads the slices its ports map to (``ASSET.data()``), names
its own partitions with ``partition_keys``/``partition_window`` and returns
one value (or ``EMPTY``) per partition. Each body writes what it received
to a witness file, so the oracles read what the body saw, not what the
engine claims:

1. (D) ``sales``: one task ``total`` reads many hourly slices (UTC hours)
   and an unpartitioned input (``fx:rates``), and produces four New York
   days of ``sales:daily`` and the whole ``sales:summary`` at once. Its day
   of 3 Nov 2024 (the fall-back day) is 25 hours, with both 01:00 local
   hours (05:00Z and 06:00Z) as distinct inputs; the other days are 24. The
   hourly producer reports the hours of 5 Nov ``EMPTY``, so ``total`` sees
   no value for that day and reports it ``EMPTY`` too. The dry run's
   requested coverage (four days, 97 hours) is distinct from the actual
   coverage: three day values and one empty day, 73 hour values and 24
   empty hours, each day's check verdict per partition and none on the
   empty day.
2. (D) ``audit``, an unpartitioned task in another run, reads the days and
   the summary: the empty day is absent (``Slices.empty``), not missing,
   and the values are the sums of the hours ``total`` saw.
3. (S09) The spring-forward day 10 Mar 2024 is 23 UTC hours with no 02:00
   local hour. ``weeks`` (Wednesday-start New York weeks) crosses a week
   boundary: two weeks read seven days each, split by ``within``;
   ``months`` reads leap February as 29 days, and ``anchors`` (``monthly(
   day=31)``) clamps its anchor to each short month's last day.
4. (D) ``stores``: a dynamic domain; ``partitions add`` members, a run of
   ``all`` produces each (one ``EMPTY``), then a new revision adds and
   retires members and a fresh run of ``all`` produces exactly the new
   membership while the first run's records are unchanged.
5. (D, S11) ``geo_sales`` lands a sparse date x region selection (four of
   the 16 tuples of two days); ``regions`` maps one date x area partition
   by a static rename (``americas`` -> ``us``, ``ca``) and a two-day time
   window (``missing="allow"``): it reads exactly the three landed tuples
   and lists the one absent tuple as missing, never a Cartesian expansion
   (no ``de``/``fr`` tuple, no other area).
6. ``partial``: a body that returns only one of its two requested
   partitions fails with ``output_codec`` and records nothing.
7. (D) ``ported``, a YAML flow: a plain function's parameters are input
   ports declared in the producer's ``inputs`` (``{asset: KEY, mapping,
   missing}``). It reads the hours of three days (both DST hours of the
   fall-back day), the unpartitioned rates and the previous day of
   ``sales:daily`` (``{window: {offset: -1}}``, ``missing: allow``): the
   recorded days and the one missing day, and it records the same day
   values ``total`` did. A bad ``mapping`` is refused by ``project plan``
   with ``PARTITION_MAPPING_INVALID`` naming the YAML file and line.
8. (R32-M4-01) ``captions``: a plain task with ``retry`` and
   ``loss_policy="retry_safe"`` (no recorded asset) iterates
   ``partition_keys("sources")`` and ``partition_keys(archive)``, retried
   once by ``RetryTask``; for ``--partitions sources=all`` it reads the
   members pinned at submission and for ``--partition beta`` that key, in
   both attempts, and the recording task ``index`` produces exactly the same
   keys.
"""

import argparse
import calendar
import json
import os
import shutil
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo

from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "partitioned task bodies",
    "interpreters": "3.14",
    "summary": (
        "a body runs for its run's partitions on the execution engine, reading its input "
        "ports' slices and returning per-partition values and EMPTY: "
        "hourly-to-daily windows across both DST days, weekly and monthly rollups, dynamic "
        "membership, a sparse multi-dimensional static rename, a YAML producer's input "
        "ports and a plain retrying task reading its run's resolved partitions, on SQLite "
        "and PostgreSQL, "
        "driven through the installed `rflow run --partition(s)` and `inspect`."
    ),
    "lanes": {
        "engine_partitions_d": (),
        "postgres-engine_partitions_d": ("--postgres",),
    },
}

DATABASE = "mixed"
SCHEMA = "rf_mixed"
NEW_YORK = ZoneInfo("America/New_York")
DAILY = "daily.America.New_York"
WEEKLY = "weekly.America.New_York.wednesday"
MONTHLY = "monthly.America.New_York"
ANCHORED = "monthly.America.New_York.day31"
PROJECT = """\
version: 1
name: mixed
default-target: shared
targets:
  shared:
    backend: {backend}
"""
HEADER = """\
import json
import os

from rflow.local import (
    EMPTY, AssetResult, asset, daily, dimensions, dynamic, hourly, monthly, multi,
    partition_keys, partition_window, static, task, weekly, window,
)

WITNESS = {witness!r}


def witness(name, value):
    with open(os.path.join(WITNESS, name + ".jsonl"), "a", encoding="utf-8") as sink:
        sink.write(json.dumps(value, sort_keys=True) + "\\n")


def bounds(asset, key):
    return [moment.isoformat() for moment in partition_window(asset, key)]


hours = asset("sales:hourly", partitions=hourly(), start="2024-01-01T00:00Z")
days = asset("sales:daily", partitions=daily("America/New_York"), start="2024-01-01")
rates = asset("fx:rates")
summary = asset("sales:summary")
"""
FLOWS = {
    "sales": """
@task(assets=["fx:rates"], record_assets=True)
def load_rates():
    return {"usd": 2}


@task(assets=["sales:hourly"], record_assets=True)
def load_hours():
    # The hours of 5 Nov 2024 (New York) have no data.
    return {
        key: EMPTY if "2024-11-05T05:00Z" <= key < "2024-11-06T05:00Z" else int(key[11:13]) + 1
        for key in partition_keys(hours)
    }


@task(assets=["sales:daily", "sales:summary"], record_assets=True,
      checks={"positive": "sales:daily"})
def total(hourly=hours.data(), rates=rates.data()):
    by_day = {}
    for day in partition_keys(days):
        inside = hourly.within(day)
        witness("total", {"day": day, "window": bounds(days, day), "hours": dict(inside),
                          "empty": list(inside.empty), "missing": list(inside.missing)})
        by_day[day] = sum(inside.values()) * rates["usd"] if inside else EMPTY
    values = [value for value in by_day.values() if value is not EMPTY]
    return AssetResult({"sales:daily": by_day, "sales:summary": sum(values)},
                       checks={"positive": True})
""",
    "audit": """
@task()
def audit(daily=days.data(), total=summary.data()):
    witness("audit", {"days": dict(daily), "empty": list(daily.empty),
                      "missing": list(daily.missing), "summary": total})
    return len(daily)
""",
    "spring": """
spring_days = asset("sales:spring", partitions=daily("America/New_York"), start="2024-01-01")


@task(assets=["sales:spring"], record_assets=True)
def spring(hourly=hours.data(missing="allow")):
    out = {}
    for day in partition_keys(spring_days):
        inside = hourly.within(day)
        witness("spring", {"day": day, "window": bounds(spring_days, day),
                           "hours": list(inside.missing)})
        out[day] = len(inside.missing)
    return out
""",
    "weeks": """
weeks = asset("sales:weekly", partitions=weekly("America/New_York", week_start="wednesday"),
              start="2024-01-03")


@task(assets=["sales:weekly"], record_assets=True)
def week(daily=days.data(missing="allow")):
    out = {}
    for key in partition_keys(weeks):
        inside = daily.within(key)
        witness("weeks", {"week": key, "window": bounds(weeks, key), "values": dict(inside),
                          "empty": list(inside.empty), "missing": list(inside.missing)})
        out[key] = sum(inside.values())
    return out
""",
    "months": """
months = asset("sales:monthly", partitions=monthly("America/New_York"), start="2024-01")


@task(assets=["sales:monthly"], record_assets=True)
def month(daily=days.data(missing="allow")):
    out = {}
    for key in partition_keys(months):
        inside = daily.within(key)
        witness("months", {"month": key, "window": bounds(months, key),
                           "days": sorted([*inside, *inside.empty, *inside.missing])})
        out[key] = len(inside)
    return out
""",
    "anchors": """
anchored = asset("sales:anchored", partitions=monthly("America/New_York", day=31),
                 start="2024-01")


@task(assets=["sales:anchored"], record_assets=True)
def anchor():
    for key in partition_keys(anchored):
        witness("anchors", {"month": key, "window": bounds(anchored, key)})
    return {key: key for key in partition_keys(anchored)}
""",
    "stores": """
stores = asset("geo:stores", partitions=dynamic("stores"))


@task(assets=["geo:stores"], record_assets=True)
def per_store():
    keys = partition_keys(stores)
    witness("stores", keys)
    return {key: EMPTY if key == "closed" else key.upper() for key in keys}
""",
    "geo_sales": """
geo = asset("geo:sales", partitions=multi(date=daily(), region=static(["us", "ca", "de", "fr"])),
            start="2024-11-01")


@task(assets=["geo:sales"], record_assets=True)
def land():
    keys = partition_keys(geo)
    witness("land", keys)
    return {key: 10 for key in keys}
""",
    "regions": """
geo = asset("geo:sales", partitions=multi(date=daily(), region=static(["us", "ca", "de", "fr"])),
            start="2024-11-01")
areas = asset("geo:areas", partitions=multi(date=daily(), area=static(["americas", "europe"])),
              start="2024-11-01")


@task(assets=["geo:areas"], record_assets=True)
def roll(sales=geo.data(missing="allow", mapping=dimensions(
        date=window(span=2),
        region=("area", {"americas": ["us", "ca"], "europe": ["de", "fr"]})))):
    witness("regions", {"out": list(partition_keys(areas)), "in": dict(sales),
                        "missing": list(sales.missing)})
    return {key: sum(sales.values()) for key in partition_keys(areas)}
""",
    "partial": """
partial_days = asset("sales:partial", partitions=daily("America/New_York"), start="2024-01-01")


@task(assets=["sales:partial"], record_assets=True)
def partial():
    return {partition_keys(partial_days)[0]: 1}
""",
    "captions": """
from rflow.local import RetryTask, run_context

archive = asset("captions:archive", partitions=dynamic("sources"))


@task(retry={"delay_ms": 10, "max_retries": 2}, loss_policy="retry_safe")
def discover():
    keys = list(partition_keys("sources"))
    witness("discover", {"keys": keys, "asset": list(partition_keys(archive)),
                         "request": run_context().as_dict()["partitions"]})
    flag = os.path.join(WITNESS, "discover.retry")
    if os.path.exists(flag):
        os.unlink(flag)
        raise RetryTask("the first attempt asks for another")
    return keys


@task(inputs={"found": "discover"}, assets=["captions:archive"], record_assets=True)
def index(found):
    keys = list(partition_keys(archive))
    witness("index", {"keys": keys, "found": found})
    return {key: key.upper() for key in keys}
""",
}

# 7. A YAML flow whose producer reads assets through input ports.
PORTED_YAML = """\
schema_version: 1
dag_id: ported
assets:
  sales:hourly: {partitions: hourly, start: "2024-01-01T00:00Z"}
  sales:daily: {partitions: {daily: {timezone: America/New_York}}, start: "2024-01-01"}
  sales:ported: {partitions: {daily: {timezone: America/New_York}}, start: "2024-01-01"}
producers:
  ported:
    callable: tasks.ported
    record_assets: [sales:ported]
    inputs:
      hourly: {asset: sales:hourly}
      rates: {asset: fx:rates}
      before: {asset: sales:daily, mapping: {window: {offset: -1}}, missing: allow}
"""
PORTED_TASKS = """\
import json
import os

from rflow.local import EMPTY, partition_keys


def ported(hourly, rates, before, witness={witness!r}):
    out = {{}}
    for day in partition_keys("sales:ported"):
        inside = hourly.within(day)
        out[day] = sum(inside.values()) * rates["usd"] if inside else EMPTY
    with open(os.path.join(witness, "ported.jsonl"), "a", encoding="utf-8") as sink:
        sink.write(json.dumps({{"hours": sorted(hourly), "rates": rates, "before": dict(before),
                               "missing": list(before.missing)}}, sort_keys=True) + "\\n")
    return out
"""


def hour_keys(day):
    """The UTC hour keys of New York ``day`` (``YYYY-MM-DD``) and its window."""
    start = datetime.fromisoformat(day).replace(tzinfo=NEW_YORK)
    end = (start + timedelta(days=1)).replace(tzinfo=NEW_YORK)
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    keys, moment = [], start
    while moment < end:
        keys.append(moment.strftime("%Y-%m-%dT%H:00Z"))
        moment += timedelta(hours=1)
    return keys, [start.isoformat(), end.isoformat()]


def local_midnight(year, month, day):
    return datetime(year, month, day, tzinfo=NEW_YORK).astimezone(timezone.utc).isoformat()


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "mixed"
        self.project = self.root / "project"
        self.witness = self.root / "witness"
        (self.project / "flows").mkdir(parents=True)
        self.witness.mkdir()
        for name, body in FLOWS.items():
            (self.project / "flows" / f"{name}.py").write_text(
                HEADER.format(witness=str(self.witness)) + body)
        (self.project / "flows" / "ported").mkdir()
        (self.project / "flows" / "ported" / "dag.yml").write_text(PORTED_YAML)
        (self.project / "flows" / "ported" / "tasks.py").write_text(
            PORTED_TASKS.format(witness=str(self.witness)))
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            backend = f"{{sqlite: {json.dumps(str(self.root / 'deployment.db'))}}}"
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))

    def rflow(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def apply(self):
        out = self.root / "plan.json"
        out.unlink(missing_ok=True)
        self.rflow("project plan", "project", "plan", "--out", out, "--json")
        self.rflow("project apply", "project", "apply", out, "--json")

    def run(self, flow, run, *selection, code=0):
        self.rflow(f"run {run}", "run", "--target", "shared", flow, "--run-id", run, *selection,
                   code=code)
        return json.loads(self.rflow(f"inspect {run}", "inspect", "--target", "shared",
                                     "--run-id", run))

    def dry_run(self, flow, *selection):
        return json.loads(self.rflow(f"dry run {flow}", "run", "--target", "shared", flow,
                                     *selection, "--dry-run"))

    def seen(self, name):
        path = self.witness / f"{name}.jsonl"
        lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
        path.unlink(missing_ok=True)
        return [json.loads(line) for line in lines]


def slices_of(report, task, asset):
    return report["tasks"][task]["materializations"][asset]["partitions"]


def mixed(case):
    # 1. Many hours and an unpartitioned input into several days and a
    # second asset, in one task; requested is not actual coverage.
    days = ["2024-11-02", "2024-11-03", "2024-11-04", "2024-11-05"]
    selection = ("--partitions", f"{DAILY}=2024-11-02..2024-11-05")
    dry = case.dry_run("sales", *selection)
    total = dry["tasks"]["total"]
    outputs = {port["asset"]: port for port in total["outputs"]}
    inputs = {port["parameter"]: port for port in total["inputs"]}
    require([s["key"] for s in outputs["sales:daily"]["slices"]] == days
            and outputs["sales:daily"]["states"] == {"required": 4}
            and outputs["sales:summary"]["slices"] == [{"key": "", "state": "required"}]
            and inputs["hourly"]["count"] == 97 and inputs["hourly"]["states"] == {"required": 97}
            and inputs["rates"]["mapping"] == {"kind": "whole"}, f"dry run: {total}")
    require(dry["tasks"]["load_hours"]["outputs"][0]["count"] == 97, "dry run: hourly outputs")
    report = case.run("sales", "mixed-1", *selection)
    require(report["state"] == "succeeded", f"sales: {report['state']}")
    seen = {entry["day"]: entry for entry in case.seen("total")}
    require(sorted(seen) == days, f"total saw {sorted(seen)}")
    expected = {}
    for day in days:
        keys, bounds = hour_keys(day)
        entry = seen[day]
        quiet = day == "2024-11-05"
        require(entry["window"] == bounds, f"{day}: window {entry['window']} != {bounds}")
        require(sorted(entry["hours"]) == ([] if quiet else keys)
                and sorted(entry["empty"]) == (keys if quiet else []) and entry["missing"] == [],
                f"{day}: hours {sorted(entry['hours'])} empty {entry['empty']}")
        if not quiet:
            require(entry["hours"] == {key: int(key[11:13]) + 1 for key in keys},
                    f"{day}: hour values")
            expected[day] = sum(entry["hours"].values()) * 2
    fall = seen["2024-11-03"]["hours"]
    require(len(fall) == 25 and "2024-11-03T05:00Z" in fall and "2024-11-03T06:00Z" in fall,
            "the fall-back day is 25 hours with both 01:00 local hours")
    require(all(len(seen[day]["hours"]) == 24 for day in days[:1] + days[2:3]),
            "the other days are 24 hours")
    daily = slices_of(report, "total", "sales:daily")
    require(sorted(daily) == days, f"daily records: {sorted(daily)}")
    for day in days:
        row = daily[day]
        if day == "2024-11-05":
            require(row["coverage"] == "empty" and row["checks"] == {} and "slot" not in row,
                    f"empty day: {row}")
        else:
            require(row["coverage"] == "value" and row["partition"] == day
                    and row["slot"].endswith("@" + day)
                    and row["checks"] == {"positive": {"severity": "error", "verdict": "pass"}},
                    f"{day}: {row}")
    summary = report["tasks"]["total"]["materializations"]["sales:summary"]
    require(summary["coverage"] == "value" and "partitions" not in summary, f"summary: {summary}")
    hourly = slices_of(report, "load_hours", "sales:hourly")
    coverage = [row["coverage"] for row in hourly.values()]
    require(len(hourly) == 97 and coverage.count("value") == 73 and coverage.count("empty") == 24,
            f"hourly coverage: {len(hourly)} rows")

    # 2. Another run reads the days and the summary: the empty day is
    # absent, not missing.
    report = case.run("audit", "audit-1", *selection)
    require(report["state"] == "succeeded", f"audit: {report['state']}")
    [audit] = case.seen("audit")
    require(audit == {"days": expected, "empty": ["2024-11-05"], "missing": [],
                      "summary": sum(expected.values())}, f"audit saw {audit}")


def calendars(case):
    # 3. The spring-forward day, a week boundary, leap February and
    # short-month anchors.
    report = case.run("spring", "spring-1", "--partition", f"{DAILY}=2024-03-10")
    require(report["state"] == "succeeded", f"spring: {report['state']}")
    [spring] = case.seen("spring")
    keys, bounds = hour_keys("2024-03-10")
    require(len(keys) == 23 and spring["window"] == bounds and spring["hours"] == keys
            and "2024-03-10T07:00Z" in keys
            and bounds == ["2024-03-10T05:00:00+00:00", "2024-03-11T04:00:00+00:00"],
            f"spring day: {spring}")

    report = case.run("weeks", "weeks-1", "--partitions", f"{WEEKLY}=2024-10-30..2024-11-06")
    require(report["state"] == "succeeded", f"weeks: {report['state']}")
    weeks = {entry["week"]: entry for entry in case.seen("weeks")}
    require(sorted(weeks) == ["2024-10-30", "2024-11-06"], f"weeks: {sorted(weeks)}")
    first, second = weeks["2024-10-30"], weeks["2024-11-06"]
    require(first["window"] == [local_midnight(2024, 10, 30), local_midnight(2024, 11, 6)]
            and second["window"] == [local_midnight(2024, 11, 6), local_midnight(2024, 11, 13)],
            f"week windows: {first['window']} {second['window']}")
    require(sorted(first["values"]) == ["2024-11-02", "2024-11-03", "2024-11-04"]
            and first["empty"] == ["2024-11-05"]
            and first["missing"] == ["2024-10-30", "2024-10-31", "2024-11-01"]
            and second["values"] == {} and len(second["missing"]) == 7
            and second["missing"][0] == "2024-11-06", f"week boundary: {weeks}")

    report = case.run("months", "months-1", "--partitions", f"{MONTHLY}=2024-02..2024-04")
    require(report["state"] == "succeeded", f"months: {report['state']}")
    months = {entry["month"]: entry for entry in case.seen("months")}
    for month, length in (("2024-02", 29), ("2024-03", 31), ("2024-04", 30)):
        year, number = map(int, month.split("-"))
        require(calendar.monthrange(year, number)[1] == length, "calendar oracle")
        entry = months[month]
        require(len(entry["days"]) == length
                and entry["days"][0] == f"{month}-01" and entry["days"][-1] == f"{month}-{length}"
                and entry["window"][0] == local_midnight(year, number, 1),
                f"{month}: {len(entry['days'])} days, window {entry['window']}")

    report = case.run("anchors", "anchors-1", "--partitions", f"{ANCHORED}=2024-01..2024-04")
    require(report["state"] == "succeeded", f"anchors: {report['state']}")
    anchors = {entry["month"]: entry["window"] for entry in case.seen("anchors")}
    for month in ("2024-01", "2024-02", "2024-03", "2024-04"):
        year, number = map(int, month.split("-"))
        after = (year, number + 1) if number < 12 else (year + 1, 1)
        start = local_midnight(year, number, min(31, calendar.monthrange(year, number)[1]))
        end = local_midnight(*after, min(31, calendar.monthrange(*after)[1]))
        require(anchors[month] == [start, end], f"anchor {month}: {anchors[month]}")


def membership(case):
    # 4. Dynamic membership: each run produces its pinned revision's keys.
    case.rflow("add stores", "partitions", "add", "stores", "north", "closed", "south",
               "--target", "shared")
    report = case.run("stores", "stores-1", "--partitions", "stores=all")
    require(report["state"] == "succeeded", f"stores: {report['state']}")
    require(case.seen("stores") == [["north", "closed", "south"]], "first membership")
    first = slices_of(report, "per_store", "geo:stores")
    require({key: row["coverage"] for key, row in first.items()}
            == {"north": "value", "closed": "empty", "south": "value"}, f"stores: {first}")
    case.rflow("retire south", "partitions", "retire", "stores", "south", "--reason", "sold",
               "--target", "shared")
    case.rflow("add east", "partitions", "add", "stores", "east", "--target", "shared")
    report = case.run("stores", "stores-2", "--partitions", "stores=all")
    require(case.seen("stores") == [["north", "closed", "east"]], "second membership")
    require(sorted(slices_of(report, "per_store", "geo:stores")) == ["closed", "east", "north"],
            "second run's records")
    again = json.loads(case.rflow("inspect stores-1", "inspect", "--target", "shared",
                                  "--run-id", "stores-1"))
    require(slices_of(again, "per_store", "geo:stores") == first,
            "the first run's records are unchanged")


def sparse(case):
    # 5. A sparse date x region selection, read through a static rename and
    # a time window: exactly the landed tuples, no Cartesian expansion.
    landed = ["2024-11-02|us", "2024-11-03|us", "2024-11-03|ca", "2024-11-03|de"]
    selection = [part for key in landed for part in ("--partition", f"date.region={key}")]
    report = case.run("geo_sales", "geo-1", *selection)
    require(report["state"] == "succeeded", f"geo_sales: {report['state']}")
    require([sorted(keys) for keys in case.seen("land")] == [sorted(landed)], "landed tuples")
    require(sorted(slices_of(report, "land", "geo:sales")) == sorted(landed), "landed records")
    dry = case.dry_run("regions", "--partition", "date.area=2024-11-03|americas")
    [port] = dry["tasks"]["roll"]["inputs"]
    require(sorted(s["key"] for s in port["slices"])
            == ["2024-11-02|ca", "2024-11-02|us", "2024-11-03|ca", "2024-11-03|us"],
            f"mapped slices: {port['slices']}")
    report = case.run("regions", "regions-1", "--partition", "date.area=2024-11-03|americas")
    require(report["state"] == "succeeded", f"regions: {report['state']}")
    [seen] = case.seen("regions")
    require(seen == {"out": ["2024-11-03|americas"],
                     "in": {"2024-11-02|us": 10, "2024-11-03|ca": 10, "2024-11-03|us": 10},
                     "missing": ["2024-11-02|ca"]}, f"regions saw {seen}")
    require(sorted(slices_of(report, "roll", "geo:areas")) == ["2024-11-03|americas"],
            "one area record")


def partial(case):
    # 6. A body that does not cover its requested partitions records nothing.
    report = case.run("partial", "partial-1", "--partitions", f"{DAILY}=2024-12-01..2024-12-02",
                      code=1)
    task = report["tasks"]["partial"]
    require(task["state"] == "failed" and task.get("failure_class") == "output_codec"
            and "partitions 2024-12-02 are not returned" in task.get("failure_message", "")
            and "materializations" not in task, f"partial: {task}")


def ported(case):
    # 7. A YAML producer's input ports read what the Python ones do.
    days = ["2024-11-02", "2024-11-03", "2024-11-04"]
    selection = ("--partitions", f"{DAILY}=2024-11-02..2024-11-04")
    dry = case.dry_run("ported", *selection)
    inputs = {port["parameter"]: port for port in dry["tasks"]["ported"]["inputs"]}
    before = inputs["before"]
    require(sorted(inputs) == ["before", "hourly", "rates"]
            and inputs["hourly"]["count"] == 73 and inputs["rates"]["mapping"] == {"kind": "whole"}
            and before["mapping"] == {"kind": "window", "offset": -1, "span": 1}
            and [s["key"] for s in before["slices"]] == ["2024-11-01", "2024-11-02", "2024-11-03"],
            f"ported dry run: {inputs}")
    report = case.run("ported", "ported-1", *selection)
    require(report["state"] == "succeeded", f"ported: {report['state']}")
    [seen] = case.seen("ported")
    hours = sorted(key for day in days for key in hour_keys(day)[0])
    value = {day: sum(int(key[11:13]) + 1 for key in hour_keys(day)[0]) * 2 for day in days}
    require(seen == {"hours": hours, "rates": {"usd": 2},
                     "before": {day: value[day] for day in days[:2]},
                     "missing": ["2024-11-01"]}, f"ported saw {seen}")
    rows = slices_of(report, "ported", "sales:ported")
    require(sorted(rows) == days and all(rows[day]["coverage"] == "value" for day in days),
            f"ported records: {rows}")
    audit = json.loads(case.rflow("inspect mixed-1", "inspect", "--target", "shared",
                                  "--run-id", "mixed-1"))
    require({day: slices_of(audit, "total", "sales:daily")[day]["digest"] for day in days}
            == {day: rows[day]["digest"] for day in days},
            "the YAML producer records the day values the Python one did")
    # A bad mapping is refused when the project is planned, at its line.
    dag = case.project / "flows" / "ported" / "dag.yml"
    dag.write_text(PORTED_YAML.replace("{offset: -1}", "{span: 0}"))
    case.rflow("plan bad mapping", "project", "plan", "--out", case.root / "bad.json",
               code=2, error="flows/ported/dag.yml:8: PARTITION_MAPPING_INVALID")
    dag.write_text(PORTED_YAML)


def selection(case):
    # 8. A plain retrying task reads the run's resolved partitions.
    case.rflow("add sources", "partitions", "add", "sources", "alpha", "beta",
               "--target", "shared")
    for run, selection, keys, request in (
        ("captions-all", ("--partitions", "sources=all"), ["alpha", "beta"],
         {"sources": "all"}),
        ("captions-beta", ("--partition", "beta"), ["beta"], {"sources": {"keys": ["beta"]}}),
    ):
        (case.witness / "discover.retry").touch()
        report = case.run("captions", run, *selection)
        require(report["state"] == "succeeded", f"{run}: {report['state']}")
        require(not (case.witness / "discover.retry").exists(), f"{run}: discover never retried")
        seen = {"keys": keys, "asset": keys, "request": request}
        require(case.seen("discover") == [seen, seen], f"{run}: discover saw another selection")
        require(case.seen("index") == [{"keys": keys, "found": keys}],
                f"{run}: index produced other keys")
        require(sorted(slices_of(report, "index", "captions:archive")) == keys,
                f"{run}: records")


def run(journey, postgres):
    case = Case(journey, postgres)
    case.rflow("deploy init", "deploy", "init", "--target", "shared")
    case.apply()
    mixed(case)
    calendars(case)
    membership(case)
    sparse(case)
    partial(case)
    ported(case)
    selection(case)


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
        with tempfile.TemporaryDirectory(prefix="rf-mixed-") as temp:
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
        print(f"FAIL installed mixed partitions ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed mixed partitions ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
