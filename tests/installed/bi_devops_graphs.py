"""The BI devops graphs as written, from an exact installed wheel.

    python3 -B tests/installed/bi_devops_graphs.py WHEEL [--postgres]

A standing regression of a user's proof of concept (W13; shapes and caps in
``bi_devops_support.py``, every name synthetic). A fresh venv installs only
the wheel; one project holds the five graph flows (6, 18, 78, 84 and 636
operations), two fan-in probes and a wide flow, and its target is a SQLite
file or (``--postgres``) a schema of a disposable socket-only PostgreSQL
16.4 that ``create-schema: true`` lets the first ``rflow run --target
shared --apply`` create. No workaround of the original suite is used: no
barrier tasks, no submission windows, no polling.

1. ``direct``: the first ``run --apply`` applies all five flows as written,
   ``finish`` of ``ops636`` taking 636 inputs, and ``rflow plan`` of that
   file reports them.
2. ``fan_in``: ``fan64`` and ``fan65``, a ``finish`` after 64 and 65 roots,
   the second also taking the 65 values as inputs and summing them in one
   65-term expression; both runs succeed.
3. ``daily``: one run of each flow for one day (``--param day=``), and a
   repeated submission that replays. One ``rflow run --target shared
   --slots 4 --max-items 10`` claims ten tasks, then two concurrent ``rflow
   run --target shared --slots 8`` claim the rest; every run succeeds, the
   audit shows every task once, after its parent and before ``finish``, and
   a last ``rflow run`` exits idle with nothing pending.
4. ``restricted``: one run of 520 roots and ``z``: ``rflow run --allow-task
   z`` claims ``z`` behind 520 ready tasks it may not run; the run is
   then cancelled.
5. ``queue``: ``ops6`` runs (start, six operations, finish, under its
   two-slot cap and one active run) queued until 33, then 65, then 90 are
   unfinished; at each depth two ``rflow run --target shared --slots 4
   --max-items 6`` one after the other each claim six tasks, and the second
   one's ``pending`` counts the waiting runs' ready work with nothing held.
   Two concurrent unbounded workers then drain the backlog: every run
   succeeds, one after another in creation order, and ``pending`` is zero on
   the last exit and in ``rflow deploy status``.

Every wait is the exit of a process this journey started.
"""

import json

from bi_devops_support import (
    IDLE,
    SHAPES,
    TARGET,
    Deployment,
    check_run,
    main,
    tasks_of,
)
from local_preview import require

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "bi devops",
    "interpreters": "release",
    "summary": (
        "the user's BI devops graphs as written, on SQLite and PostgreSQL: five flows of 6 to "
        "636 operations under their task caps applied with no barrier tasks, a 636-input "
        "finish, 64- and 65-way fan-in, one day of all five drained by bounded and concurrent "
        "workers, a worker allowed one task behind 520 it may not run, and queues of 33, 65 "
        "and 90 waiting runs that keep progressing; the lane's SDK lowers the generated "
        "flows and runs every body."
    ),
    "lanes": {
        "bi_devops_graphs": (),
        "postgres-bi_devops_graphs": ("--postgres",),
    },
}

DAY = "2026-12-30"
DEPTHS = (33, 65, 90)
ROOTS = 520


def fan(width, inputs):
    names = [f"r{n:02}" for n in range(width)]
    source = ["from rflow.local import task\n"]
    source += [f"\n@task\ndef {name}():\n    return {n}\n" for n, name in enumerate(names)]
    if inputs:
        source.append(f"\n@task(inputs={{{', '.join(f'{n!r}: {n!r}' for n in names)}}})\n"
                      f"def finish({', '.join(names)}):\n    return {' + '.join(names)}\n")
    else:
        source.append(f"\n@task(after={names!r})\ndef finish():\n    return {width}\n")
    return "".join(source)


WIDE = "from rflow.local import task\n" + "".join(
    f"\n@task\ndef m{n:03}():\n    return {n}\n" for n in range(ROOTS)
) + "\n@task\ndef z():\n    return 0\n"


def direct(case):
    for flow in SHAPES:
        require(f"applied create flow {flow}" in case.applied, f"{flow}: {case.applied}")
    listed = json.loads(case.command("plan ops636", "plan", "flows/ops636.py"))
    (finish,) = [task for task in listed["tasks"] if task["name"] == "finish"]
    require(len(finish["inputs"]) == 637, f"plan ops636 finish: {len(finish['inputs'])} inputs")


def fan_in(case):
    for flow, total in (("fan64", 64), ("fan65", sum(range(65)))):
        out = case.command(f"run {flow}", "run", "--target", TARGET, flow, "--run-id", flow,
                           "--slots", "8")
        report = case.inspect(flow)
        require(report["state"] == "succeeded" and report["tasks"]["finish"]["value"] == total,
                f"{flow}: {report['state']} {report['tasks'].get('finish')}\n{out[-2000:]}")


def daily(case):
    runs = {flow: f"{flow}-{DAY}" for flow in SHAPES}
    replies = {flow: case.submit(flow, run, day=DAY) for flow, run in runs.items()}
    # The same run id and parameters again: a replay, not a second run.
    replay = case.submit("ops6", runs["ops6"], day=DAY)
    require(replay["created_at_ms"] == replies["ops6"]["created_at_ms"]
            and sum(run["flow"] == "ops6" for run in case.runs()) == 1,
            f"repeated submission: {replay}")
    total = sum(len(tasks_of(flow)) for flow in SHAPES)
    bounded = case.run("bounded", "--slots", "4", "--max-items", "10")
    require(bounded["claimed"] == 10 and bounded["exit"] == "bounded", f"bounded: {bounded}")
    claims = [event["claimed"] for event in case.workers(2, "--slots", "8")]
    require(sum(claims) == total - 10, f"claims {claims} of {total - 10}")
    marks = case.marks()
    for flow, run in runs.items():
        require(case.inspect(run)["state"] == "succeeded", f"{run} did not succeed")
        check_run(marks, flow, run, DAY)
    require(len([m for m in marks if m[1] in runs.values()]) == total,
            "a task of the day ran twice")
    idle = case.run("idle")
    require(idle["claimed"] == 0 and idle["pending"] == IDLE, f"idle: {idle}")


def restricted(case):
    case.submit("wide", "wide")
    only = case.run("only z", "--allow-task", "z")
    require(only["claimed"] == 1, f"the worker allowed z claimed {only['claimed']}: {only}")
    tasks = case.inspect("wide")["tasks"]
    require(tasks["z"]["state"] == "succeeded", f"z: {tasks['z']}")
    ready = [name for name, task in tasks.items() if task["state"] == "ready"]
    require(len(ready) == ROOTS, f"{len(ready)} of the {ROOTS} roots stayed ready")
    case.json("deploy", "cancel", "--run-id", "wide")
    require(case.inspect("wide")["state"] == "cancelled", "wide was not cancelled")


def queue(case):
    submitted = []

    def unfinished():
        return [run for run in case.runs() if run["flow"] == "ops6"
                and run["state"] not in ("succeeded", "failed", "cancelled")]

    for depth in DEPTHS:
        for _ in range(depth - len(unfinished())):
            run = f"q{len(submitted):03}"
            reply = case.submit("ops6", run, day=f"2024-{1 + len(submitted) // 28:02}-"
                                                  f"{1 + len(submitted) % 28:02}")
            # Every run but the first finds an earlier one unfinished and waits.
            require(reply["run_limit"]["waiting"] is bool(submitted), f"submit {run}: {reply}")
            submitted.append(run)
        require(len(unfinished()) == depth, f"{len(unfinished())} unfinished, not {depth}")
        first = case.run(f"first bounded at {depth}", "--slots", "4", "--max-items", "6")
        second = case.run(f"second bounded at {depth}", "--slots", "4", "--max-items", "6")
        require(first["claimed"] == 6 and second["claimed"] == 6,
                f"at {depth}: claimed {first['claimed']} and {second['claimed']}")
        pending = second["pending"]
        require(pending["ready"] >= depth - 3 and pending["held"] == 0
                and pending["blocked_runs"] == 0 and pending["oldest_ready_at_ms"] is not None,
                f"pending at {depth}: {pending}")
    drained = case.workers(2, "--slots", "4")
    require(sum(event["claimed"] for event in drained) > 0, f"drain: {drained}")
    last = case.run("after the drain")
    require(last["claimed"] == 0 and last["pending"] == IDLE,
            f"after the drain: {last}")
    status = case.json("deploy", "status")
    require(status["pending"] == IDLE, f"deploy status pending: {status['pending']}")
    marks = case.marks()
    for run in submitted:
        require(case.inspect(run)["state"] == "succeeded", f"{run} did not succeed")
    # One run after another, in creation order.
    spans = {}
    for index, (flow, run, *_rest) in enumerate(marks):
        if flow == "ops6" and run in submitted:
            spans.setdefault(run, [index, index])[1] = index
    order = sorted(spans, key=lambda run: spans[run][0])
    require(order == submitted, f"runs out of creation order: {order[:5]}")
    for earlier, later in zip(submitted, submitted[1:]):
        require(spans[earlier][1] < spans[later][0], f"{earlier} overlapped {later}")
    for n, run in enumerate(submitted):
        check_run(marks, "ops6", run, f"2024-{1 + n // 28:02}-{1 + n % 28:02}")


def body(journey, postgres):
    flows = {"fan64": fan(64, False), "fan65": fan(65, True), "wide": WIDE}
    case = Deployment(journey, postgres, "bigraphs", flows, graphs=tuple(SHAPES))
    try:
        for step in (direct, fan_in, daily, restricted, queue):
            case.step(step)
    finally:
        case.stop_started()


if __name__ == "__main__":
    raise SystemExit(main(__doc__, "BI devops graphs", body))
