"""The BI devops calendar, history and native backfill, from an exact installed wheel.

    python3 -B tests/installed/bi_devops_history.py WHEEL [--postgres]

A standing regression of a user's proof of concept (W13; names synthetic).
A fresh venv installs only the wheel; one project on a SQLite file or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 schema that the
first ``rflow run --target shared --apply`` creates (``create-schema``).
``probe.boundary`` returns ``run_context().interval``. Two daily schedules
at midnight in America/Los_Angeles: ``nightly`` (``start`` 1 January 2024)
and ``legacy`` (``start`` 1 June 2009). ``ops6`` is the six-operation graph
of ``bi_devops_support.py``.

1. ``calendar``: ticks submitted with ``rflow deploy submit --schedule
   nightly --tick`` carry their civil day: 23 hours across the spring
   change, 25 across the fall one, 24 on the 2028 leap day; the task's
   interval and ``deploy inspect``'s context agree.
2. ``historical``: the 2024 leap day tick is inside ``nightly``'s calendar
   because of its start, and so is a schedule backfill of fourteen 2024
   ticks across that leap day and the spring change, which one ``rflow
   backfills wait`` takes to the end (exit 0, every member succeeded, each
   interval its civil day).
3. ``early start``: ``legacy``'s first evaluation requests the latest tick
   before now and coalesces the rest since 2009, and its run succeeds.
4. ``native``: ``rflow backfills create ops6 --keys FILE --order
   sequential`` over seven days and one ``rflow backfills wait``: exit 0,
   seven members succeeded, each member run's audit complete with its key,
   one member after another in key order, no polling.

Every wait is the exit of a process this journey started.
"""

import json
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from bi_devops_support import TARGET, Deployment, check_run, main
from local_preview import require

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "bi devops",
    "interpreters": "release",
    "summary": (
        "the user's BI devops calendar and history, on SQLite and PostgreSQL: Pacific daily "
        "ticks across both DST changes and two leap days, 2024 ticks and a 2024 schedule "
        "backfill inside the calendar a start extends, an early start that still fires "
        "today, and a sequential key backfill of the six-operation graph that rflow "
        "backfills wait takes to the end; the lane's SDK reads run_context()'s interval and "
        "key in every body."
    ),
    "lanes": {
        "bi_devops_history": (),
        "postgres-bi_devops_history": ("--postgres",),
    },
}

ZONE = "America/Los_Angeles"
SCHEDULES = f"""\
schedules:
  nightly:
    flow: probe
    cron: '0 0 * * *'
    timezone: {ZONE}
    catchup: latest
    start: '2024-01-01T00:00:00Z'
  legacy:
    flow: probe
    cron: '0 0 * * *'
    timezone: {ZONE}
    start: '2009-06-01T00:00:00Z'
"""
PROBE = """\
from rflow.local import run_context, task


@task
def boundary():
    return dict(run_context().interval)
"""
# tick (the end of its civil day) -> the day's start, in UTC.
WINDOWS = {
    "spring": ("2026-03-08T08:00:00Z", "2026-03-09T07:00:00Z"),
    "fall": ("2026-11-01T07:00:00Z", "2026-11-02T08:00:00Z"),
    "leap": ("2028-02-29T08:00:00Z", "2028-03-01T08:00:00Z"),
    "historic": ("2024-02-29T08:00:00Z", "2024-03-01T08:00:00Z"),
}
DAYS = [f"2024-01-{n:02}" for n in range(1, 8)]


def instant(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def rfc3339(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def midnights(first, last):
    """Every Los Angeles midnight from the civil day of ``first`` to
    ``last``, in UTC, from the host's zone data (the plan pins the same)."""
    zone, found = ZoneInfo(ZONE), []
    day = first.astimezone(zone).date()
    while True:
        moment = datetime(day.year, day.month, day.day, tzinfo=zone)
        if moment > last:
            return found
        if moment >= first:
            found.append(moment.astimezone(timezone.utc))
        day += timedelta(days=1)


def calendar(case):
    for run, (_, end) in WINDOWS.items():
        reply = case.json("deploy", "submit", "--flow", "probe", "--run-id", run,
                          "--schedule", "nightly", "--tick", end)
        require(reply["run"] == run, f"submit {run}: {reply}")
    case.run("drain the ticks")
    for run, (start, end) in WINDOWS.items():
        report = case.inspect(run)
        require(report["state"] == "succeeded"
                and report["tasks"]["boundary"]["value"] == {"start": start, "end": end},
                f"{run}: {report}")
        context = report["context"]
        require(context["interval"] == {"start": start, "end": end}
                and context["scheduled_at"] == end, f"{run} context: {context}")


def historical(case):
    case.json("backfills", "create", "probe", "--schedule", "nightly", "--from", "2024-02-27",
              "--to", "2024-03-12", "--reprocess", "all", "--name", "history")
    out = case.command("backfills wait history", "backfills", "wait", "history", "--target",
                       TARGET)
    last = json.loads(out.splitlines()[-1])
    require(last.get("event", last.get("kind")) in ("backfill", None) and "backfill" in last,
            f"backfills wait: {last}")
    ticks = midnights(instant("2024-02-27T00:00:00Z"), instant("2024-03-12T00:00:00Z"))
    shown = case.json("backfills", "show", "history", "--limit", "100")
    require(shown["backfill"]["state"] == "completed"
            and shown["coverage"]["succeeded"] == len(ticks) == 14,
            f"history: {shown['backfill']} {shown['coverage']}")
    members = {r["key"]: r for r in shown["requests"]}
    for tick in ticks:
        # A member's key is its tick in the compact UTC form.
        key, end = tick.strftime("%Y%m%dT%H%M%SZ"), rfc3339(tick)
        require(key in members, f"no member {key}: {sorted(members)}")
        start = rfc3339(midnights(tick - timedelta(hours=26), tick)[-2])
        value = case.inspect(members[key]["run"])["tasks"]["boundary"]["value"]
        require(value == {"start": start, "end": end}, f"member {key}: {value}")
    hours = {rfc3339(t): (t - prev).total_seconds() / 3600
             for prev, t in zip([ticks[0] - timedelta(days=1), *ticks], ticks)}
    require(hours["2024-03-01T08:00:00Z"] == 24 and hours["2024-03-11T07:00:00Z"] == 23,
            f"civil days: {hours}")


def early_start(case):
    first = case.json("schedules", "show", "legacy")["evaluations"][-1]
    through = instant(first["explanation"]["through"])
    latest = midnights(through - timedelta(days=2), through)[-1]
    key = latest.strftime("%Y%m%dT%H%M%SZ")
    require(first["result"] == "requested"
            and first["explanation"]["requested"] == [key]
            and first["explanation"]["coalesced"]["from"] == "2009-06-01T07:00:00Z",
            f"legacy: {first}")
    shown = case.json("schedules", "show", "legacy")
    [request] = [r for r in shown["requests"] if r["key"] == key]
    require(case.inspect(request["run"])["state"] == "succeeded", f"legacy run: {request}")


def native(case):
    (case.project / "days.txt").write_text("\n".join(DAYS) + "\n")
    case.json("backfills", "create", "ops6", "--keys", "days.txt", "--order", "sequential",
              "--name", "native")
    case.command("backfills wait native", "backfills", "wait", "native", "--target", TARGET)
    shown = case.json("backfills", "show", "native")
    require(shown["backfill"]["state"] == "completed"
            and shown["coverage"]["succeeded"] == len(DAYS), f"native: {shown}")
    members = {r["key"]: r["run"] for r in shown["requests"]}
    require(sorted(members) == DAYS, f"members: {members}")
    marks = case.marks()
    spans = []
    for day in DAYS:
        at = check_run(marks, "ops6", members[day], day)
        spans.append((min(at.values()), max(at.values())))
    for (_, end), (start, _) in zip(spans, spans[1:]):
        require(end < start, f"sequential members overlapped: {spans}")


def body(journey, postgres):
    case = Deployment(journey, postgres, "bihistory", {"probe": PROBE}, extra=SCHEDULES,
                      graphs=("ops6",))
    try:
        calendar(case)
        historical(case)
        early_start(case)
        native(case)
    finally:
        case.stop_started()


if __name__ == "__main__":
    raise SystemExit(main(__doc__, "BI devops history", body))
