"""Automatic backfill policies (AU-10) from an exact installed wheel.

    python3 -B tests/installed/engine_backfill_policy.py WHEEL [--postgres]

A fresh venv installs only the wheel; the deployment is SQLite or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 one. Days are
counted from ``T``, the UTC midnight at the start of the journey. Through
the installed ``rflow``, ``rflow project`` and ``rflow worker`` only:

1. (R32-AU10-1, R32-AU10-2, R32-AU10-3, R32-AU10-4) the flow ``orders``
   (``load``, retry-safe, then ``publish``, marked ``backfill: false``, then
   ``notify``) has a
   daily schedule from ``T-10d`` under ``catchup: latest`` and a
   ``backfill:`` block with the fixed lookback ``T-6d``. Two workers start
   at once with short leases: the schedule runs only ``T`` (whose ``load``
   fails), and the policy ``daily.fill`` starts one backfill over the six
   coalesced ticks ``T-6d`` .. ``T-1d``; both workers are SIGKILLed while
   the first member's body runs. A third worker re-dispatches the lost
   retry-safe attempt and completes the campaign: exactly one policy
   backfill, started by ``policy daily.fill``; each of the six members ran
   once and ``publish`` was ``skipped: not_selected`` in every one; the
   member ``T-3d`` failed and the scheduled tick ``T`` failed, and neither
   was run again by later workers; no tick before the lookback ran;
   ``rflow schedules show daily`` reports the policy through ``T-1d`` or
   later, with one backfill started; ``rflow triggers list`` is empty;
2. (R32-AU10-5) the flow ``ledger`` (hold loss policy) with a schedule from
   ``T-3d`` and a rolling ``lookback: 3d``, ``order: sequential``: the
   worker running the policy backfill's first member ``T-2d`` is SIGKILLed
   inside its body and the attempt is held; idle workers admit nothing past
   it (``T-1d`` is not admitted) and never dispatch it again; only ``rflow
   recovery resolve --action authorise-repeat`` releases it, and the
   campaign completes with both members succeeded.
3. (R32-PT09-5, AU-12) the flow ``sales`` writes the daily asset
   ``sales:daily``; its schedule ``nightly`` from ``T-5d`` selects the
   previous day and runs only ``T`` (``catchup: latest``), whose day fails,
   and its ``backfill:`` block has the fixed lookback ``T-5d``. Before any
   worker runs, ``T-4d`` is recorded by ``rflow run --partition`` and a run
   of ``T-3d`` is submitted, whose body then waits. The policy starts one partition campaign
   (``reprocess: missing``) of ``T-5d`` only, stopping before ``T-3d`` in
   progress; once that body is released, a second campaign of ``T-2d``
   only. ``T-1d``, failed by the schedule, is never filled and stays
   ``missing``; every day's body ran once.
4. (AU-12, a multi domain) the flow ``captions`` writes ``captions:raw``,
   partitioned by ``multi(source=dynamic("sources"), month=monthly())``,
   with the sources ``alpha`` and ``beta``. Its schedule ``monthly`` selects
   the multi domain through a rule for each dimension, ``partitions:
   {monthly: previous, sources: all}``: a rule naming only ``monthly`` is
   refused at plan with ``SCHEDULE_PARTITION_INVALID`` naming ``sources``.
   Its run of ``T`` selects ``alpha|M-1`` and ``beta|M-1`` (``M`` the month
   of ``T``) and fails. With the fixed lookback at the first day of
   ``M-3`` (the schedule's start), the policy ``monthly.fill`` fills each source's months ``M-3``
   and ``M-2`` (``reprocess: missing``) and never the failed ``M-1``. A new
   source ``gamma`` is then caught up along time, ``M-3`` to ``M-1``, at
   the policy's next evaluation (the journey re-applies a changed
   ``max-members`` so it is due at once instead of at the next tick);
   every filled key's body ran once and ``rflow partitions status`` reads
   each current, the failed ones missing.

5. (R32-AU10-1, R32-AU10-2, R32-AU10-6) the flow ``tally`` (``count``,
   then ``report``, marked ``backfill: false``) and the flow ``capped``
   (``max-active-runs: 1``, ``on-limit: skip``). Eight malformed blocks are
   refused at load with the project file's line (a missing lookback, an
   unknown task, every task excluded, ``max-active: 0``, an opt-in, an
   exclusion without the block, ``max-members: 4097``, a malformed
   lookback), and so is a schedule of the flow named with 42 characters,
   too long for its policy's backfill names. The schedule ``tally`` (from ``T-6d``,
   ``catchup: all``, ``start-deadline: 2d``) is applied ``paused: true``:
   its policy is never evaluated. ``rflow schedules skip`` records
   ``T-3d`` and ``T-1d``; resumed, ``T-6d`` .. ``T-2d`` are past the start
   deadline and the tick ``T`` is cancelled before its dispatch (the worker
   then running excludes ``count``). ``capped``'s schedule
   (from ``T-2d``, ``catchup: latest``) meets a manual run at the limit:
   its tick ``T`` is skipped ``run_limit``. The policy ``tally.fill`` fills
   ``T-5d`` .. ``T-1d`` (late and operator-skipped, never ``T-6d`` before
   the lookback nor the cancelled ``T``), ``report`` skipped in each;
   ``capped.fill`` fills ``T-1d`` and ``T``. A changed block plans only
   ``update condition tally.fill``; a removed block retires
   ``capped.fill``; ``rflow triggers pause tally.fill`` is refused. With
   ``--postgres`` (R32-AU10-3), a database-side gate at COMMIT on the
   ``automation`` table (``engine_commit_gate.py``) holds the policy
   evaluation that inserts a new schedule's backfill; its worker is
   SIGKILLed while it waits: a lost commit stores neither the backfill nor
   the policy's cursor, a lost acknowledgement both, and the next worker
   starts exactly one backfill.

6. (R32-AU08-5) the flow ``keep`` runs three operator backfills over
   listed keys: ``early`` (``k1``, ``k2``) completes; ``live`` (``k1`` ..
   ``k4``, ``--reprocess failed``, sequential, ``on-failure: wait``) reads
   ``early`` as its prior, records ``k1`` and ``k2`` already succeeded and
   stays live behind its failed ``k3``; ``dropped`` (created after ``live``)
   is cancelled after its failed ``k6``. A schedule ``keeper`` of ``keep``
   runs its tick and is removed from the project (retired). With
   ``retention.runs.keep-last: 1``, ``retention.automation.evaluations.
   keep-last: 0`` and ``requests.keep-for: 30d``, once ``--job
   retention.runs`` removed every member and tick run, ``rflow retention
   explain-automation`` keeps ``live``'s requests (``live_backfill``) and
   ``early``'s (``backfill_source``) and reports ``dropped``'s and
   ``keeper``'s due; ``--job retention.automation`` removes ``dropped``'s
   and ``keeper``'s requests, members, evaluations and rows, and none of
   ``live``'s or ``early``'s requests.

7. (R32-AU10-5) a held write scope blocks a policy member like any run: the
   flow ``vault`` declares the once-only target ``wh:vault``; a manual run
   of it loses its worker inside the body and is held with the scope's
   reservation held. A schedule ``vaultd`` from ``T-2d`` (``catchup:
   latest``) with ``lookback: 2d`` is then applied: the policy's backfill
   members and the scheduled tick's run start no body through idle
   workers, and ``tasks explain`` gives each ``scope_reserved`` held by the
   manual run. After ``authorise-repeat`` the manual run's body runs once
   more and succeeds; its once admission keeps the others waiting
   (``once_admitted``).

Step 1 also creates ``rflow backfills create orders --reprocess failed``,
which alone runs the failed member ``T-3d`` again (R32-AU10-2), and
repairs that member once its tick loads (``rflow backfills repair``):
``publish`` and its dependant ``notify`` stay ``skipped: not_selected``
(R32-AU10-4).
"""

import argparse
import json
import sys
import time
from pathlib import Path

from engine_backfill import Case, Worker, execute, key
from local_preview import ROOT, require

DAY = 86400
ORDERS = """\
import time
from pathlib import Path

from rflow.local import run_context, task

FAIL = {fail!r}
STALL = {stall!r}
MARKER = Path({marker!r})
# Once HEALED exists the broken ticks load (a repair, step 1).
HEALED = Path({healed!r})


@task(loss_policy="retry_safe")
def load():
    current = run_context().key
    if current == STALL and not MARKER.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    if current in FAIL and not HEALED.exists():
        raise ValueError(f"{{current}} is broken")
    return current


@task(after=["load"])
def publish():
    return 1


@task(after=["publish"])
def notify():
    return 1
"""
# Only the first member stalls, and only while STALL exists.
LEDGER = """\
import time
from pathlib import Path

from rflow.local import run_context, task

FIRST = {first!r}
STALL = Path({stall!r})
MARKER = Path({marker!r})


@task
def post():
    if run_context().key == FIRST and STALL.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    return 1
"""
# A daily asset. The body fails for FAIL; for STALL it waits, while the
# file STALLED exists, until RELEASE exists.
SALES = """\
import time
from pathlib import Path

from rflow.local import asset, daily, partition_keys, task

FAIL = {fail!r}
STALL = {stall!r}
STALLED = Path({stalled!r})
RELEASE = Path({release!r})
SEEN = Path({seen!r})
sales = asset("sales:daily", partitions=daily(), start={start!r})


@task(assets=["sales:daily"], record_assets=True)
def tally():
    keys = partition_keys(sales)
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(",".join(keys) + "\\n")
    if FAIL in keys:
        raise ValueError(f"{{FAIL}} is broken")
    if STALL in keys and STALLED.exists():
        STALLED.write_text("started")
        while not RELEASE.exists():
            time.sleep(0.05)
    return {{key: 1 for key in keys}}
"""


# A multi domain of dynamic sources by month; the body fails for the
# multi keys listed in BROKEN.
CAPTIONS = """\
from pathlib import Path

from rflow.local import asset, dynamic, monthly, multi, partition_keys, task

BROKEN = {broken!r}
SEEN = Path({seen!r})
raw = asset("captions:raw", partitions=multi(source=dynamic("sources"), month=monthly()))


@task(assets=["captions:raw"], record_assets=True)
def captions():
    keys = partition_keys(raw)
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(",".join(keys) + "\\n")
    if set(keys) & set(BROKEN):
        raise ValueError("a broken source month")
    return {{key: 1 for key in keys}}
"""


def day(at_s):
    return time.strftime("%Y-%m-%d", time.gmtime(at_s))


def instant(at_s):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at_s))


def month(at_s, back):
    """The monthly key ``back`` months before the month of ``at_s``."""
    year, number = time.gmtime(at_s)[:2]
    index = year * 12 + number - 1 - back
    return f"{index // 12:04}-{index % 12 + 1:02}"


def project(case, ledger, sales=False, captions=None, extra=("", "")):
    t = case.t
    text = (f"schedules:\n  daily:\n    flow: orders\n    every: 1d\n"
            f"    start: '{instant(t - 10 * DAY)}'\n")
    settings = (f"flows:\n  settings:\n    orders:\n      backfill:\n"
                f"        lookback: '{day(t - 6 * DAY)}'\n"
                f"      tasks:\n        publish: {{backfill: false}}\n")
    if ledger:
        text += (f"  ledgerd:\n    flow: ledger\n    every: 1d\n"
                 f"    start: '{instant(t - 3 * DAY)}'\n")
        settings += ("    ledger:\n      backfill:\n        lookback: 3d\n"
                     "        order: sequential\n        max-active: 1\n")
    if sales:
        text += (f"  nightly:\n    flow: sales\n    every: 1d\n"
                 f"    start: '{instant(t - 5 * DAY)}'\n    partitions: previous\n")
        settings += f"    sales:\n      backfill:\n        lookback: '{day(t - 5 * DAY)}'\n"
    if captions:
        rule, members = captions
        text += (f"  monthly:\n    flow: captions\n    every: 1d\n"
                 f"    start: '{month(t, 3)}-01T00:00:00Z'\n    partitions: {rule}\n")
        settings += (f"    captions:\n      backfill:\n"
                     f"        lookback: '{month(t, 3)}-01'\n        max-members: {members}\n")
    text += extra[0]
    settings += extra[1]
    path = case.project / "rflow_project.yml"
    base = path.read_text().split("schedules:")[0]
    path.write_text(base + text + settings)


def policy_backfills(case):
    return [b for b in case.backfills("list")["backfills"]
            if b["started_by"].startswith("policy ")]


def inspect(case, run):
    return case.flow("deploy", "inspect", "--run-id", run)


def gaps(case):
    # 1. Fixed lookback, coalesced ticks, a failed tick, two killed workers.
    t = case.t
    marker = case.root / "orders.started"
    first = key(t - 6 * DAY)
    healed = case.root / "orders.healed"
    case.flow_file("orders", ORDERS.format(fail=[key(t), key(t - 3 * DAY)], stall=first,
                                           marker=str(marker), healed=str(healed)))
    project(case, ledger=False)
    case.flow("deploy", "init")
    case.apply()
    doomed = [Worker(case, name, "--lease-ms", "1000") for name in ("first", "second")]
    case.wait("the first member's body", marker.exists, *doomed)
    for worker in doomed:
        worker.kill()
    require(case.count("automation", "kind = 'backfill'") == 1,
            "not exactly one backfill when the workers were killed")
    Worker(case, "finish", "--idle-exit", "15").exited()
    (started,) = policy_backfills(case)
    name = f"daily.fill-{first}"
    require(started["name"] == name and started["started_by"] == "policy daily.fill",
            f"policy backfill: {started}")
    shown = case.show(name)
    members = [key(t - n * DAY) for n in range(6, 0, -1)]
    require([(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(k, "failed" if k == key(t - 3 * DAY) else "succeeded") for k in members],
            f"members: {shown['requests']}")
    require(shown["backfill"]["state"] == "completed", f"campaign: {shown['backfill']}")
    for request in shown["requests"]:
        require(request["run"] == f"{name}:{request['key']}"
                and request["context"]["exclude"] == ["publish"],
                f"member: {request}")
        tasks = inspect(case, request["run"])["tasks"]
        require(tasks["publish"]["state"] == "skipped" and tasks["notify"]["state"] == "skipped",
                f"{request['run']}: {tasks}")
    scheduled = inspect(case, f"daily:{key(t)}")
    require(scheduled["state"] == "failed", f"the scheduled tick: {scheduled}")
    # Later workers start nothing more: the failed tick and the failed
    # member are never run again, and no tick before the lookback runs.
    Worker(case, "later", "--idle-exit", "15").exited()
    require(len(policy_backfills(case)) == 1, "a second policy backfill")
    require(case.count("run", "flow = 'orders'") == 7,
            "runs other than the scheduled tick and six members")
    for n in range(7, 11):
        require(case.count("run", f"run LIKE '%{key(t - n * DAY)}%'") == 0,
                f"a tick before the lookback ran: {key(t - n * DAY)}")
    show = case.flow("schedules", "show", "daily", "--json")["backfill"]
    require(show["policy"]["name"] == "daily.fill" and show["started"] == 1
            and show["through"] >= instant(t - DAY), f"schedules show: {show}")
    require(case.flow("triggers", "list", "--json")["triggers"] == [], "a policy is a trigger")
    # Only the operator's --reprocess failed runs the failed member again
    # (R32-AU10-2): the other ticks succeeded and are passed over.
    case.backfills("create", "orders", "--schedule", "daily", "--from", instant(t - 6 * DAY),
                   "--to", instant(t), "--reprocess", "failed", "--name", "refill")
    Worker(case, "refill", "--idle-exit", "15").exited()
    refill = case.show("refill")
    again = [r for r in refill["requests"] if r["run"]]
    require([r["key"] for r in again] == [key(t - 3 * DAY)]
            and refill["backfill"]["state"] == "completed", f"--reprocess failed: {refill}")
    require(case.count("run", "flow = 'orders'") == 8, "--reprocess failed ran other ticks")
    # A repair of the policy's failed member keeps the exclusion
    # (R32-AU10-4): load runs again, publish and its dependant notify stay
    # skipped.
    healed.write_text("healed")
    repair = case.backfills("repair", name, key(t - 3 * DAY))
    require(repair["parent"] == f"{name}:{key(t - 3 * DAY)}", f"repair: {repair}")
    Worker(case, "repair", "--idle-exit", "15").exited()
    repaired = inspect(case, repair["run"])
    tasks = repaired["tasks"]
    require(repaired["state"] == "succeeded" and tasks["load"]["state"] == "succeeded"
            and tasks["publish"]["state"] == "skipped" and tasks["notify"]["state"] == "skipped",
            f"the repaired member: {repaired}")
    print("gaps: two killed evaluating workers left one policy backfill of the six coalesced "
          "ticks inside the lookback; publish and notify skipped, also in a repair; failed "
          "ticks never re-run but by --reprocess failed")


def held(case):
    # 2. A rolling lookback; a held member is never passed.
    t = case.t
    first = key(t - 2 * DAY)
    stall, marker = case.root / "ledger.stall", case.root / "ledger.started"
    stall.write_text("")
    case.flow_file("ledger", LEDGER.format(first=first, stall=str(stall), marker=str(marker)))
    project(case, ledger=True)
    case.apply()
    name = f"ledgerd.fill-{first}"
    run = f"{name}:{first}"

    def holds():
        return [h for h in case.flow("recovery", "list")["holds"] if h["run"] == run]

    doomed = Worker(case, "ledger-doomed", "--lease-ms", "1000")
    case.wait("the first ledger body", lambda: marker.exists() or holds(), doomed)
    doomed.kill()
    stall.unlink()
    recovered = []

    def recover():
        found = holds()
        if found:
            return found
        recovered.append(Worker(case, f"ledger-recover{len(recovered)}", "--idle-exit", "1"))
        recovered[-1].exited()
        return None

    (hold,) = case.wait("the hold", recover)
    Worker(case, "ledger-idle", "--idle-exit", "15").exited()
    shown = case.show(name)
    require([(r["key"], r["state"], r["outcome"]) for r in shown["requests"]]
            == [(first, "dispatched", None)], f"passed the hold: {shown['requests']}")
    require(inspect(case, run)["tasks"]["post"]["state"].startswith("held"), "not held")
    case.flow("recovery", "resolve", "--run", run, "--task", "post",
              "--epoch", str(hold["epoch"]), "--action", "authorise-repeat",
              "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
              "--explanation", "the killed post wrote nothing outside the run")
    Worker(case, "ledger-resolved", "--idle-exit", "15").exited()
    shown = case.show(name)
    require([(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(first, "succeeded"), (key(t - DAY), "succeeded")],
            f"after the resolution: {shown['requests']}")
    require(shown["backfill"]["state"] == "completed", f"campaign: {shown['backfill']}")
    print("held: the policy backfill's held member blocked the campaign until authorise-repeat")


def partitioned(case):
    # 3. AU-12: partition gaps; a failed or in-progress partition is none.
    t = case.t
    days = {n: day(t - n * DAY) for n in range(1, 6)}
    stalled, release = case.root / "sales.stalled", case.root / "sales.release"
    seen = case.root / "sales.seen"
    case.flow_file("sales", SALES.format(fail=days[1], stall=days[3], stalled=str(stalled),
                                         release=str(release), seen=str(seen),
                                         start=day(t - 30 * DAY)))
    case.apply()

    def target(*args):
        return case.journey.command(
            f"rflow {' '.join(str(a) for a in args[:2])}",
            [case.journey.flow, *args, "--target", "shared"],
            cwd=case.project, env=case.env)

    # Before the schedule and its policy exist: T-4d recorded, T-3d submitted.
    target("run", "sales", "--run-id", "seed-sales", "--partition", days[4])
    stalled.write_text("")
    target("deploy", "submit", "--flow", "sales", "--run-id", "working", "--partition",
           days[3])
    project(case, ledger=True, sales=True)
    case.apply()

    def campaigns():
        return [b for b in policy_backfills(case) if b["started_by"] == "policy nightly.fill"]

    def completed(n):
        if n == 1:
            # The worker holds T-3d, so it never exits: an evaluation that
            # examined partitions without starting a campaign is a failure.
            policy = case.flow("schedules", "show", "nightly", "--json")["backfill"]
            cursor = json.loads(policy["policy"]["cursor"] or "{}")
            examined = any((e.get("explanation") or {}).get("examined")
                           for e in policy["evaluations"])
            require(cursor.get("started") or not examined, f"no campaign started: {policy}")
        found = campaigns()
        return len(found) == n and all(b["state"] == "completed" for b in found) and found

    worker = Worker(case, "sales", "--slots", "2", "--idle-exit", "15")
    case.wait("the held T-3d body", lambda: stalled.read_text() == "started", worker)
    (first,) = case.wait("the first partition campaign", lambda: completed(1), worker)
    scheduled = inspect(case, f"nightly:{key(t)}")
    require(scheduled["state"] == "failed", f"the scheduled run of T-1d: {scheduled}")
    shown = case.show(first["name"])
    values = shown["backfill"]["values"]
    require(values["membership.selection"] == {"keys": [days[5]]}
            and values["reprocess"] == "missing"
            and [r["key"] for r in shown["requests"]] == [days[5]]
            and shown["requests"][0]["outcome"] == "succeeded",
            f"the first campaign: {values} {shown['requests']}")
    release.touch()
    found = case.wait("the second partition campaign", lambda: completed(2), worker)
    second = next(b for b in found if b["name"] != first["name"])
    shown = case.show(second["name"])
    require(shown["backfill"]["values"]["membership.selection"] == {"keys": [days[2]]}
            and [(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(days[2], "succeeded")], f"the second campaign: {shown}")
    worker.exited()
    require(len(campaigns()) == 2, f"a third campaign: {campaigns()}")
    status = json.loads(target("partitions", "status", "sales:daily", "--partitions",
                               f"{days[5]}..{days[1]}"))
    found = {s["key"]: s["status"] for s in status["slices"]}
    require(found == {days[5]: "current", days[4]: "current", days[3]: "current",
                      days[2]: "current", days[1]: "missing"}, f"status: {status}")
    require(sorted(seen.read_text().splitlines()) == sorted(days.values()),
            f"bodies ran: {seen.read_text()}")
    print("partitioned: the policy filled T-5d, stopped before T-3d in progress, then filled "
          "T-2d; the scheduled T-1d failed and was never filled")


def multi(case):
    # 4. AU-12 over a multi domain: per-dimension rules, a new member.
    t = case.t
    months = {n: month(t, n) for n in (1, 2, 3)}
    seen = case.root / "captions.seen"
    failed = [f"alpha|{months[1]}", f"beta|{months[1]}"]
    case.flow_file("captions", CAPTIONS.format(broken=failed, seen=str(seen)))
    case.apply()

    def target(*args, code=0, error=None):
        return case.journey.command(
            f"rflow {' '.join(str(a) for a in args[:2])}",
            [case.journey.flow, *args, "--target", "shared"],
            cwd=case.project, env=case.env, code=code, error=error)

    target("partitions", "add", "sources", "alpha", "beta")
    # A rule must name every dimension of the multi domain.
    project(case, ledger=True, sales=True, captions=("{monthly: previous}", 64))
    for expected in ("SCHEDULE_PARTITION_INVALID", "sources"):
        target("project", "plan", "--out", case.root / "partial.json", code=2, error=expected)
    rule = "{monthly: previous, sources: all}"
    project(case, ledger=True, sales=True, captions=(rule, 64))
    case.apply()

    def campaigns():
        return [b for b in policy_backfills(case) if b["started_by"] == "policy monthly.fill"]

    def filled(names):
        keys = []
        for name in names:
            shown = case.show(name)
            values = shown["backfill"]["values"]
            require(values["reprocess"] == "missing"
                    and values["membership.domain"] == "source.month"
                    and all(r["outcome"] == "succeeded" for r in shown["requests"]),
                    f"{name}: {values} {shown['requests']}")
            keys += values["membership.selection"]["keys"]
        return sorted(keys)

    workers = []

    def until(what, expected):
        # A policy evaluation the last worker's idle exit left due runs in
        # the next one.
        def done():
            found = campaigns()
            if all(b["state"] == "completed" for b in found) and sorted(
                    k for b in found for k in b["values"]["membership.selection"]["keys"]
            ) == expected:
                return found
            workers.append(Worker(case, f"captions{len(workers)}", "--idle-exit", "15"))
            workers[-1].exited()
            return None
        return case.wait(what, done)

    first_keys = sorted(f"{s}|{months[n]}" for s in ("alpha", "beta") for n in (2, 3))
    until("the first fills", first_keys)
    request = case.flow("schedules", "show", "monthly", "--json")["requests"][0]
    selection = {"monthly": {"keys": [months[1]]}, "sources": "all"}
    state = inspect(case, request["run"])
    require(request["key"] == key(t) and request["context"]["partitions"] == selection
            and state["state"] == "failed", f"the scheduled run: {request} {state}")
    explained = json.loads(target("explain", "--run-id", request["run"], "--task", "captions"))
    [output] = explained["partitions"]["outputs"]
    require(output["domain"] == "source.month"
            and [s["key"] for s in output["slices"]] == failed,
            f"the scheduled run's output: {explained['partitions']}")
    first = [b["name"] for b in campaigns()]
    require(filled(first) == first_keys, f"the first fills: {campaigns()}")

    target("partitions", "add", "sources", "gamma")
    case.captions = (rule, 32)
    project(case, ledger=True, sales=True, captions=case.captions)
    case.apply()
    gamma = [f"gamma|{months[n]}" for n in (3, 2, 1)]
    until("the new source's fills", sorted(first_keys + gamma))
    later = [b["name"] for b in campaigns() if b["name"] not in first]
    require(filled(later) == gamma, f"the new source's fills: {campaigns()}")
    # Later workers start nothing more.
    Worker(case, "captions-later", "--idle-exit", "15").exited()
    require(len(campaigns()) == len(first) + len(later), f"another fill: {campaigns()}")
    span = f"alpha|{months[3]}..alpha|{months[1]}"
    status = {}
    for source in ("alpha", "beta", "gamma"):
        listed = json.loads(target("partitions", "status", "captions:raw", "--partitions",
                                   span.replace("alpha", source)))
        status.update({s["key"]: s["status"] for s in listed["slices"]})
    require(status == {f"{s}|{months[n]}": "missing" if f"{s}|{months[n]}" in failed
                       else "current" for s in ("alpha", "beta", "gamma") for n in (1, 2, 3)},
            f"status: {status}")
    ran = sorted(k for line in seen.read_text().splitlines() for k in line.split(","))
    require(ran == sorted(failed + filled(first) + filled(later)), f"bodies ran: {ran}")
    print("multi: monthly selected source.month through a rule for each dimension; its "
          "policy filled each source's missing months but never the failed one, then "
          "caught the new source up along time")


# Step 5: the flow tally (count, then report, marked backfill: false) and
# the flow capped, which admits one active run and skips the next.
TALLY = """\
from rflow.local import task


@task
def count():
    return 1


@task(after=["count"])
def report():
    return 1
"""


CAPPED = """\
import time
from pathlib import Path

from rflow.local import task

HOLD = Path({hold!r})


@task
def cap():
    if HOLD.exists():
        HOLD.write_text("started")
        while HOLD.exists():
            time.sleep(0.05)
    return 1
"""
# Load refusals of the backfill: block (R32-AU10-4, R32-AU10-6), each with
# the project file's line: the settings replacing tally's block.
POLICY_REFUSALS = (
    ("a missing lookback", "      backfill: {max-active: 2}\n", "lookback is required"),
    ("an unknown task", "      backfill: {lookback: 3d}\n      tasks:\n"
     "        nothere: {backfill: false}\n", "names no task of flow tally"),
    ("every task excluded", "      backfill: {lookback: 3d}\n      tasks:\n"
     "        count: {backfill: false}\n        report: {backfill: false}\n",
     "every task opts out"),
    ("out-of-range bounds", "      backfill: {lookback: 3d, max-active: 0}\n",
     "max-active must be a positive integer"),
    ("an opt-in", "      backfill: {lookback: 3d}\n      tasks:\n"
     "        report: {backfill: true}\n", "accepts only false"),
    ("an exclusion without the block", "      tasks:\n        report: {backfill: false}\n",
     "applies only with flows.settings.tally.backfill"),
    ("too many members", "      backfill: {lookback: 3d, max-members: 4097}\n",
     "max-members must be at most 4096"),
    ("a malformed lookback", "      backfill: {lookback: yesterday}\n",
     "must be a date YYYY-MM-DD"),
)
# A schedule name whose policy and backfill names would be too long.
LONG_SCHEDULE = "s" * 42


def ticks(case):
    """Step 5 (R32-AU10-1, R32-AU10-2, R32-AU10-3, R32-AU10-6): late,
    operator-skipped and run-limit ticks are gaps, a cancelled tick is not;
    a paused schedule pauses its policy; plan refusals; the block's change
    and removal; on PostgreSQL, a lost evaluation commit and
    acknowledgement."""
    t = case.t
    hold = case.root / "capped.hold"
    case.flow_file("tally", TALLY)
    case.flow_file("capped", CAPPED.format(hold=str(hold)))
    lookback = {"tally": day(t - 5 * DAY), "capped": day(t - DAY)}

    def write(paused, capped, tally_block=None, extra_schedules="", capped_block=True):
        schedules = (f"  tally:\n    flow: tally\n    every: 1d\n"
                     f"    start: '{instant(t - 6 * DAY)}'\n"
                     f"    catchup: all\n    start-deadline: 2d\n    paused: {paused}\n")
        block = tally_block or (f"      backfill: {{lookback: '{lookback['tally']}'}}\n"
                                "      tasks:\n        report: {backfill: false}\n")
        settings = "    tally:\n" + block
        settings += "    capped:\n      max-active-runs: 1\n      on-limit: skip\n"
        if capped:
            schedules += (f"  capped:\n    flow: capped\n    every: 1d\n"
                          f"    start: '{instant(t - 2 * DAY)}'\n    catchup: latest\n")
            if capped_block:
                settings += f"      backfill: {{lookback: '{lookback['capped']}'}}\n"
        project(case, ledger=True, sales=True, captions=case.captions,
                extra=(schedules + extra_schedules, settings))

    def plan(label, code=0, error=None):
        return case.journey.command(
            f"project plan {label}", [case.journey.flow, "project", "plan", "--out",
                                      case.root / f"ticks-{label.replace(' ', '-')}.json"],
            cwd=case.project, env=case.env, code=code, error=error)

    # Refusals at load, each naming the project file's line.
    for label, block, words in POLICY_REFUSALS:
        write("true", False, tally_block=block)
        for expected in ("rflow_project.yml:", words):
            plan(label, code=2, error=expected)
    write("true", False, extra_schedules=f"  {LONG_SCHEDULE}:\n    flow: tally\n    every: 1d\n")
    for expected in ("rflow_project.yml:", "a name of at most 41 characters"):
        plan("a long schedule name", code=2, error=expected)
    write("true", False)
    planned = plan("created")
    require("create condition tally.fill" in planned, f"plan: {planned}")
    case.apply()

    def policy(schedule):
        return case.flow("schedules", "show", schedule, "--json")["backfill"]

    # capped's flow runs one manual run that waits: its schedule's tick
    # will meet the run limit. This worker never runs tally's count, so
    # tally's tick T is cancelled before its dispatch.
    hold.write_text("")
    case.flow("deploy", "submit", "--flow", "capped", "--run-id", "cap-manual")
    worker = Worker(case, "ticks", "--slots", "4", "--idle-exit", "15", "--exclude-task", "count")
    case.wait("the manual capped run", lambda: hold.read_text() == "started", worker)
    # Paused, the schedule's policy is paused too: never evaluated.
    paused = policy("tally")
    require(paused["evaluations"] == [] and paused["started"] == 0, f"paused policy: {paused}")
    for n in (1, 3):
        case.flow("schedules", "skip", "tally", "--at", instant(t - n * DAY), "--reason",
                  "the source was down")
    def requested(schedule):
        rows = case.flow("schedules", "show", schedule, "--json")["requests"]
        return {r["key"]: (r["state"], r.get("reason")) for r in rows}

    # Resumed, and capped's schedule applied: T is requested and cancelled
    # before its dispatch; T-6d .. T-2d are past the start deadline; T-3d
    # and T-1d skipped by the operator.
    write("false", True)
    case.apply()
    case.wait("tally's tick T", lambda: requested("tally").get(key(t), ("",))[0]
              == "dispatched", worker)
    cancelled = case.flow("deploy", "cancel", "--run-id", f"tally:{key(t)}")
    require(set(cancelled.get("tasks", {}).values()) == {"cancelled_before_dispatch"},
            f"tally's T: {cancelled}")

    def campaign(schedule):
        found = [b for b in policy_backfills(case) if b["started_by"] == f"policy {schedule}.fill"]
        return found if found and all(b["state"] == "completed" for b in found) else None

    # capped's tick T was skipped at the run limit (on-limit: skip).
    case.wait("capped's tick at the run limit", lambda: requested("capped").get(key(t))
              == ("skipped", "run_limit"), worker)
    hold.unlink()
    ticks_of = {"tally": [key(t - n * DAY) for n in range(5, 0, -1)],
                "capped": [key(t - DAY), key(t)]}

    def members(schedule):
        """Each completed campaign's members, once they cover the gaps: the
        policy may have examined capped's T while it was still pending,
        and then fills it with a second campaign."""
        found = sorted(campaign(schedule) or [], key=lambda b: b["name"])
        shown = [(b["name"], case.show(b["name"])) for b in found]
        rows = sorted(r["key"] for _, one in shown for r in one["requests"])
        return shown if rows == ticks_of[schedule] else None

    # A policy that met an outstanding tick is due again a minute later; a
    # worker that idled out meanwhile is replaced until the fill is there.
    workers = [worker]

    def fill(schedule):
        found = members(schedule)
        if not found and workers[-1].process.poll() is not None:
            workers.append(Worker(case, f"ticks-{len(workers)}", "--slots", "4",
                                  "--idle-exit", "15"))
        return found

    def filled(schedule):
        try:
            return case.wait(f"{schedule}'s policy backfill", lambda: fill(schedule))
        except AssertionError as error:
            found = [(b["name"], b["state"], b["started_by"],
                      sorted((r["key"], r["outcome"]) for r in case.show(b["name"])["requests"]))
                     for b in policy_backfills(case)]
            raise AssertionError(f"{error}: backfills {found}; {schedule}'s ticks "
                                 f"{requested(schedule)}; its policy {policy(schedule)}") from None

    (tally,) = filled("tally")
    capped = filled("capped")
    for one in workers:
        one.exited()
    Worker(case, "ticks-later", "--idle-exit", "15").exited()
    require(len(campaign("tally")) == 1 and len(campaign("capped")) == len(capped),
            "a further fill")
    for schedule, shown in (("tally", [tally]), ("capped", capped)):
        require(shown[0][0] == f"{schedule}.fill-{ticks_of[schedule][0]}"
                and all(one["backfill"]["values"]["reprocess"] == "missing"
                        and all(r["outcome"] == "succeeded" for r in one["requests"])
                        for _, one in shown), f"{schedule}: {shown}")
    tally = {"name": tally[0]}
    # Under catchup: all the ticks past the start deadline are one range of
    # the evaluation's explanation, never request rows.
    states = requested("tally")
    require(states.get(key(t - DAY)) == ("skipped", "operator")
            and states.get(key(t - 3 * DAY)) == ("skipped", "operator")
            and key(t - 4 * DAY) not in states and key(t - 5 * DAY) not in states,
            f"tally's ticks: {states}")
    shown = case.flow("schedules", "show", "tally", "--json")["evaluations"]
    require(any((e["explanation"] or {}).get("missed_deadline") for e in shown),
            f"tally's evaluations: {shown}")
    require(inspect(case, f"tally:{key(t)}")["state"] == "cancelled", "T was not cancelled")
    require(case.count("run", f"run LIKE '%{key(t - 6 * DAY)}%' AND flow = 'tally'") == 0,
            "a tick before the lookback ran")
    for member in ticks_of["tally"]:
        tasks = inspect(case, f"{tally['name']}:{member}")["tasks"]
        require(tasks["count"]["state"] == "succeeded" and tasks["report"]["state"] == "skipped",
                f"{member}: {tasks}")

    # The block changed: only its policy is planned; removed: retired.
    write("false", True, tally_block=(f"      backfill: {{lookback: '{lookback['tally']}', "
                                      "max-active: 2}\n      tasks:\n"
                                      "        report: {backfill: false}\n"))
    planned = plan("changed")
    changes = [line for line in planned.splitlines()
               if line.startswith(("create ", "update ", "retire ", "reactivate "))]
    require(changes == ["update condition tally.fill"], f"a changed block planned: {planned}")
    case.apply()
    write("false", True, capped_block=False)
    planned = plan("removed")
    require("retire condition capped.fill" in planned, f"plan: {planned}")
    case.apply()
    retired = policy("capped")
    require(retired["policy"]["state"] == "retired", f"capped's policy: {retired}")
    require(case.flow("triggers", "list", "--json")["triggers"] == [], "a policy is a trigger")
    case.flow("triggers", "pause", "tally.fill", code=2)
    if case.postgres:
        lost(case, write)
    print("ticks: late (past the start deadline), operator-skipped and run-limit ticks "
          "filled, a cancelled tick not, nothing before the lookback; paused schedule, paused policy; refusals with their "
          "line; a changed block plans only the policy, a removed one retires it")


def lost(case, write):
    """PostgreSQL (R32-AU10-3): the policy's evaluation transaction, which
    inserts its backfill, is held at COMMIT and its worker SIGKILLed."""
    from engine_commit_gate import CommitGate
    from engine_backfill import DATABASE, SCHEMA
    t = case.t
    names = []
    for schedule, how in (("lostc", "commit"), ("losta", "acknowledgement")):
        names.append(schedule)
        extra = "".join(f"  {name}:\n    flow: tally\n    every: 1d\n"
                        f"    start: '{instant(t - 3 * DAY)}'\n" for name in names)
        write("false", True, extra_schedules=extra, capped_block=False)
        case.apply()

        def started():
            return [b for b in policy_backfills(case)
                    if b["started_by"] == f"policy {schedule}.fill"]

        gate = CommitGate(case.journey, DATABASE, SCHEMA, "automation")
        try:
            evaluator = Worker(case, f"{schedule}-automation", "--role", "automation")
            pid = gate.waiting(f"{schedule}.fill at COMMIT", evaluator.process)
            evaluator.kill()
            if how == "commit":
                gate.lose_commit(pid)
            else:
                gate.lose_acknowledgement(pid)
        finally:
            gate.close()
        through = case.flow("schedules", "show", schedule, "--json")["backfill"]
        if how == "commit":
            require(started() == [] and through["started"] == 0,
                    f"{schedule}: a lost commit stored {started()} {through}")
        else:
            require(len(started()) == 1 and through["started"] == 1,
                    f"{schedule}: a lost acknowledgement stored {started()} {through}")
        Worker(case, f"{schedule}-after", "--idle-exit", "15").exited()
        found = started()
        require(len(found) == 1 and found[0]["state"] == "completed"
                and found[0]["name"] == f"{schedule}.fill-{key(t - 3 * DAY)}",
                f"{schedule}: after the lost {how}: {found}")
    print("lost: a lost evaluation commit stored neither the backfill nor the cursor, a lost "
          "acknowledgement both; the next worker started nothing twice")


KEEP = """\
from rflow.local import run_context, task

FAIL = {fail!r}


@task
def work():
    if run_context().key in FAIL:
        raise RuntimeError("the member fails on purpose")
    return 1
"""
RETENTION = """\
retention:
  runs: {keep-last: 1}
  automation:
    evaluations: {keep-last: 0}
    requests: {keep-for: 30d}
"""
ENDED = ("completed", "cancelled", "retired")


def ended(case):
    """Step 6 (R32-AU08-5): a live backfill keeps every request and those
    of the earlier backfill it reads as a reprocess source; a cancelled
    backfill and a retired schedule lose their requests, members and row
    once their runs are gone."""
    case.flow_file("keep", KEEP.format(fail=["k3", "k6"]))
    case.apply()

    def create(name, *keys, extra=()):
        listed = case.root / f"keys-{name}.txt"
        listed.write_text("".join(f"{k}\n" for k in keys))
        case.backfills("create", "keep", "--keys", str(listed), "--name", name, *extra)
        Worker(case, name, "--idle-exit", "15").exited()
        return case.show(name)

    def outcomes(shown):
        return [(r["key"], r["state"], r["outcome"]) for r in shown["requests"]]

    early = create("early", "k1", "k2", extra=("--reprocess", "all"))
    require(early["backfill"]["state"] == "completed"
            and [(k, o) for k, _, o in outcomes(early)] == [("k1", "succeeded"),
                                                              ("k2", "succeeded")],
            f"early: {early}")
    # live reads early as a prior: k1 and k2 already succeeded there; its
    # failed k3 holds k4 back (sequential, on-failure wait), so it stays live.
    sequential = ("--order", "sequential", "--on-failure", "wait")
    live = create("live", "k1", "k2", "k3", "k4", extra=("--reprocess", "failed", *sequential))
    require(live["backfill"]["state"] not in ENDED
            and live["backfill"]["values"]["prior"] == ["early"]
            and [(k, o) for k, _, o in outcomes(live)] == [("k1", None), ("k2", None),
                                                             ("k3", "failed")],
            f"live: {live}")
    # dropped is created after live, so live never reads it; it is
    # cancelled once its first member failed.
    dropped = create("dropped", "k6", "k7", extra=("--reprocess", "all", *sequential))
    require([(k, o) for k, _, o in outcomes(dropped)] == [("k6", "failed")],
            f"dropped: {dropped}")
    case.backfills("cancel", "dropped", "--reason", "the journey ends it")
    require(case.show("dropped")["backfill"]["state"] == "cancelled", "dropped not cancelled")
    members = case.count("automation_member", "automation = 'dropped'")
    require(members == 2, f"dropped lists {members} members")
    # A schedule of keep runs its latest tick and is then removed from the
    # project: retired (schedules.on-missing: retire by default).
    path = case.project / "rflow_project.yml"
    before = path.read_text()
    keeper = (f"  keeper:\n    flow: keep\n    every: 1d\n"
              f"    start: '{instant(case.t - DAY)}'\n")
    path.write_text(before.replace("schedules:\n", "schedules:\n" + keeper, 1)
                    if "schedules:\n" in before else before + "schedules:\n" + keeper)
    case.apply()
    Worker(case, "keeper", "--idle-exit", "15").exited()
    ticks = case.flow("schedules", "show", "keeper", "--json")["requests"]
    require(ticks and all(r["run"] and inspect(case, r["run"])["state"] == "succeeded"
                          for r in ticks), f"keeper's ticks: {ticks}")
    path.write_text(before)
    case.apply()
    shown = case.flow("schedules", "show", "keeper", "--json")
    require(shown["schedule"]["state"] == "retired", f"keeper: {shown['schedule']}")
    # The flow's newest run: every member and tick run is older, so
    # retention.runs (keep-last 1) removes them.
    case.flow("deploy", "submit", "--flow", "keep", "--run-id", "keep-newest")
    Worker(case, "keep-newest", "--idle-exit", "15").exited()
    path.write_text(before + RETENTION)
    case.apply()

    def reasons(name):
        report = case.flow("retention", "explain-automation", name, "--json")
        return {r["key"]: (r["state"], r["reason"]) for r in report["requests"]}

    def exists(run):
        return case.count("run", f"run = '{run}'") == 1

    removed = case.flow("maintenance", "run", "--job", "retention.runs", "--json")
    [job] = removed["jobs"]
    for run in ("early:k1", "early:k2", "live:k3", "dropped:k6", *(r["run"] for r in ticks)):
        require(not exists(run), f"retention.runs kept {run}: {job}")
    require(exists("keep-newest"), "retention.runs removed the newest run")
    require(reasons("live") == {k: ("kept", "live_backfill") for k in ("k1", "k2", "k3")},
            f"live: {reasons('live')}")
    require(reasons("early") == {k: ("kept", "backfill_source") for k in ("k1", "k2")},
            f"early: {reasons('early')}")
    require(reasons("dropped") == {"k6": ("due", None)}, f"dropped: {reasons('dropped')}")
    require(reasons("keeper") == {r["key"]: ("due", None) for r in ticks},
            f"keeper: {reasons('keeper')}")
    removed = case.flow("maintenance", "run", "--job", "retention.automation", "--json")
    [job] = removed["jobs"]
    items = job["removed"]
    require({"request:dropped:k6", "automation:dropped", "automation:keeper",
             *(f"request:keeper:{r['key']}" for r in ticks)} <= set(items),
            f"retention.automation kept dropped or keeper: {items}")
    for name in ("dropped", "keeper"):
        require(case.count("automation", f"name = '{name}'") == 0
                and case.count("automation_member", f"automation = '{name}'") == 0
                and case.count("automation_request", f"automation = '{name}'") == 0
                and case.count("automation_evaluation", f"automation = '{name}'") == 0,
                f"{name}'s rows stayed")
    require(not any(item.startswith(("request:live:", "request:early:", "automation:live",
                                     "automation:early")) for item in items),
            f"retention.automation removed a live backfill's or its source's record: {items}")
    require(outcomes(case.show("live")) == outcomes(live)
            and outcomes(case.show("early")) == outcomes(early),
            "a live backfill's or its source's requests changed")
    case.backfills("show", "dropped", code=2, error="BACKFILL_NOT_FOUND")
    print("ended: a live backfill kept its requests and its prior's (backfill_source); a "
          "cancelled backfill and a retired schedule lost their requests, members, "
          "evaluations and row once their runs were gone")



# A once-only target; only an attempt that starts while STALL exists stalls.
VAULT = """\
import time
from pathlib import Path

from rflow.local import task

STALL = Path({stall!r})
MARKER = Path({marker!r})
BODIES = Path({bodies!r})


@task(once={{"asset": "wh:vault"}})
def store():
    with BODIES.open("a", encoding="utf-8") as bodies:
        bodies.write("store\\n")
    if STALL.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    return 1
"""


def scoped(case):
    """Step 7 (R32-AU10-5): a policy member waits on a held scope."""
    t = case.t
    marker, stall = case.root / "vault.started", case.root / "vault.stall"
    bodies = case.root / "vault.bodies"
    case.flow_file("vault", VAULT.format(stall=str(stall), marker=str(marker),
                                         bodies=str(bodies)))
    case.apply()
    stall.write_text("")
    case.flow("deploy", "submit", "--flow", "vault", "--run-id", "vault-manual")
    hold = case.lose("vault-manual", "store", marker, stall, "vault-doomed")
    project(case, ledger=True, extra=(
        f"  vaultd:\n    flow: vault\n    every: 1d\n    start: '{instant(t - 2 * DAY)}'\n"
        "    catchup: latest\n",
        "    vault:\n      backfill:\n        lookback: 2d\n"))
    case.apply()
    Worker(case, "vault-idle", "--idle-exit", "15").exited()
    require(bodies.read_text().count("store") == 1, "a body ran past the held scope")
    found = [b for b in policy_backfills(case) if b["started_by"] == "policy vaultd.fill"]
    require(len(found) == 1, f"policy backfills: {policy_backfills(case)}")
    members = [r["run"] for r in case.show(found[0]["name"])["requests"] if r["run"]]
    ticks = [r["run"] for r in case.flow("schedules", "show", "vaultd", "--json")["requests"]
             if r["run"]]
    waiting = members + ticks
    require(members and ticks and case.count("run", "flow = 'vault'") == 1 + len(waiting),
            f"vault runs: members {members}, ticks {ticks}")
    for run in waiting:
        state = inspect(case, run)["tasks"]["store"]["state"]
        require(state == "ready", f"{run}: store is {state}")
    for run, waits in case.waits(waiting, "store", "vault-explain").items():
        require(all(w["reason"] == "scope_reserved" and w["held"] and w["run"] == "vault-manual"
                    for w in waits), f"{run}: {waits}")
    # Only the resolution releases the hold; the once admission then stays.
    case.flow("recovery", "resolve", "--run", "vault-manual", "--task", "store",
              "--epoch", str(hold["epoch"]), "--action", "authorise-repeat",
              "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
              "--explanation", "the killed store wrote nothing to the vault")
    Worker(case, "vault-resolved", "--idle-exit", "15").exited()
    require(inspect(case, "vault-manual")["state"] == "succeeded", "the manual run did not end")
    for run, waits in case.waits(waiting, "store", "vault-once").items():
        require(all(w["reason"] == "once_admitted" and w["run"] == "vault-manual"
                    for w in waits), f"once admitted: {run} {waits}")
    require(bodies.read_text().count("store") == 2, f"bodies: {bodies.read_text()}")
    print(f"scoped: the held wh:vault scope blocked the policy members {members} and the tick "
          f"{ticks}; after authorise-repeat the manual run completed and they wait once_admitted")

def run(journey, postgres):
    case = Case(journey, postgres, "policy")
    case.t = int(time.time()) // DAY * DAY
    try:
        gaps(case)
        held(case)
        partitioned(case)
        multi(case)
        ticks(case)
        ended(case)
        scoped(case)
    finally:
        case.stop_all()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    args.wheel = args.wheel.resolve()
    if args.wheel.suffix != ".whl" or not args.wheel.is_file() or args.wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    return execute(args, "backfill policies", run)


if __name__ == "__main__":
    raise SystemExit(main())
