"""WP16: shared, affinity and owned execution compared on a shared deployment.

Run under ``tests/postgres_shared_deployment_fixture.sh``:

    tests/postgres_shared_deployment_fixture.sh \\
        python3 -B tests/installed/shared_deployment_modes.py WHEEL [--rounds N] [--out FILE]

One installed wheel, one PostgreSQL deployment over verified TLS and two
``rflow worker`` processes (``w1``, ``w2``; two slots each) that stay up for
every sample. A skewed DAG (a hot group of eight 0.6 s bodies, a cold group
of four 0.15 s bodies and a sink that takes all twelve values) runs under
three policies published as successive generations of the same deployment:

- ``shared``: no route; either worker claims any task;
- ``affinity``: the hot group prefers ``w1`` and the cold group ``w2``
  (``prefer`` with a fallback of ``--fallback-ms``), hard-eligible for both;
- ``owned``: the hot and cold groups are owned domains of ``w1`` and ``w2``.

Treatments run back to back in each round, in an order rotated every round.
A final ``owned-takeover`` sample drains the hot owner while its group runs,
assigns the domain to a fresh worker ``w3`` and measures the handoff on the
database clock (drain request to the first hot body on ``w3``).

Every sample requires the exact sink value, one accepted attempt per task at
epoch 1, and each mode's constraint (owned: every domain task on its owner;
affinity: preferred unless the fallback passed, counted). It reports, from
the deployment's own attempt and acceptance rows (database clock): makespan,
ready-to-start queue age p50/p95 per group, per-worker task counts and busy
time, preference fallbacks and the takeover time. Durability is the same for
every sample (one server, its settings recorded); no timing threshold is
enforced.
"""

import argparse
import json
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from local_preview import ROOT, require
from shared_deployment_workers import (
    TIMEOUT, Node, admin_sql, env_var, flow_json, wait_for, write_profile,
)

HOT = [f"hot_{i:02}" for i in range(8)]
COLD = [f"cold_{i:02}" for i in range(4)]
VALUE = sum(range(8)) * 10 + sum(range(4))
MODES = ("shared", "affinity", "owned")


def source():
    lines = ["import time", "from rflow.local import task", ""]
    for i, name in enumerate(HOT):
        lines += ["", "@task()", f"def {name}():", "    time.sleep(0.6)", f"    return {i * 10}", ""]
    for i, name in enumerate(COLD):
        lines += ["", "@task()", f"def {name}():", "    time.sleep(0.15)", f"    return {i}", ""]
    inputs = ", ".join(f'"{name}": "{name}"' for name in HOT + COLD)
    lines += ["", f"@task(inputs={{{inputs}}})", f"def sink({', '.join(HOT + COLD)}):",
              f"    return {' + '.join(HOT + COLD)}", ""]
    return "\n".join(lines)


def policy(mode, fallback_ms):
    spec = {"groups": {"hot": {"tasks": HOT}, "cold": {"tasks": COLD}}}
    if mode == "affinity":
        spec["group_routes"] = {
            "hot": {"prefer": {"workers": ["w1"], "fallback_after_ms": fallback_ms}},
            "cold": {"prefer": {"workers": ["w2"], "fallback_after_ms": fallback_ms}},
        }
    elif mode.startswith("owned"):
        spec["domains"] = {"hot": {"members": {"tasks": HOT}},
                           "cold": {"members": {"tasks": COLD}}}
    return spec


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(fraction * (len(ordered) - 1)))]


def sample(run, names):
    """Database-clock timings of one settled run."""
    created = int(admin_sql(f"SELECT created_at_ms FROM rf_team.run WHERE run = '{run}'")[0][0])
    rows = admin_sql(
        "SELECT a.task, a.epoch, a.worker_incarnation, a.started_at_ms, a.ended_at_ms, "
        "c.accepted_at_ms FROM rf_team.attempt a JOIN rf_team.acceptance c ON c.attempt = a.id "
        f"WHERE a.run = '{run}' ORDER BY a.task"
    )
    tasks = {task: {"epoch": int(epoch), "worker": names.get(worker, worker),
                    "started": int(started), "ended": int(ended), "accepted": int(accepted)}
             for task, epoch, worker, started, ended, accepted in rows}
    require(set(tasks) == set(HOT + COLD + ["sink"]), f"{run}: accepted tasks {sorted(tasks)}")
    all_attempts = admin_sql(f"SELECT count(*) FROM rf_team.attempt WHERE run = '{run}'")
    ready = {task: created for task in HOT + COLD}
    ready["sink"] = max(tasks[task]["accepted"] for task in HOT + COLD)
    age = {task: tasks[task]["started"] - ready[task] for task in tasks}
    busy = {}
    for row in tasks.values():
        busy[row["worker"]] = busy.get(row["worker"], 0) + row["ended"] - row["started"]
    return tasks, {
        "makespan_ms": max(row["accepted"] for row in tasks.values()) - created,
        "attempts": int(all_attempts[0][0]),
        "queue_age_ms": {
            group: {"p50": percentile([age[t] for t in members], 0.5),
                    "p95": percentile([age[t] for t in members], 0.95)}
            for group, members in (("hot", HOT), ("cold", COLD), ("sink", ["sink"]))
        },
        "group_completion_ms": {
            group: max(tasks[t]["accepted"] for t in members) - created
            for group, members in (("hot", HOT), ("cold", COLD))
        },
        "tasks_per_worker": {
            worker: sum(1 for row in tasks.values() if row["worker"] == worker)
            for worker in sorted({row["worker"] for row in tasks.values()})
        },
        "busy_ms_per_worker": dict(sorted(busy.items())),
    }


def journey(root, wheel, rounds, fallback_ms):
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], check=True, timeout=TIMEOUT)
    subprocess.run(
        [venv / "bin/python", "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--quiet", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
        check=True, timeout=TIMEOUT,
    )
    flow = str(venv / "bin/rflow")
    profiles = root / "profiles"
    profiles.mkdir(mode=0o700)
    write_profile(profiles / "team.json", backend="postgres",
                  url=env_var("RUSTFLOW_TEST_POSTGRES_TLS_URL"),
                  password_file=env_var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE"),
                  schema="rf_team", namespace="team")
    env = {"PATH": f"{venv / 'bin'}:/usr/bin:/bin", "HOME": str(root),
           "RUSTFLOW_PROFILE_DIR": str(profiles)}
    cwd = root / "operator"
    cwd.mkdir()

    def run_flow(*args, **kwargs):
        return flow_json(flow, env, cwd, *args, "--backend", "team", **kwargs)

    dag = root / "dag.py"
    dag.write_text(source())
    require(run_flow("deploy", "init")["created"], "init")
    durability = dict(admin_sql(
        "SELECT name, setting FROM pg_settings WHERE name IN "
        "('fsync', 'synchronous_commit', 'full_page_writes', 'wal_level') ORDER BY name"
    ))
    nodes = []

    def start(name):
        node = Node(flow, env, root / f"{name}-{len(nodes)}", name, "--slots", "2")
        nodes.append(node)
        return node

    workers = {"w1": start("w1"), "w2": start("w2")}
    names = {node.incarnation: name for name, node in workers.items()}
    current = {"owned": False}

    def apply(mode):
        if current["owned"]:
            for domain in ("hot", "cold"):
                run_flow("domains", "release", domain)
        path = root / f"policy-{mode}.json"
        path.write_text(json.dumps(policy(mode, fallback_ms)))
        generation = run_flow("policy", "publish", str(path))["generation"]
        current["owned"] = mode.startswith("owned")
        if current["owned"]:
            run_flow("domains", "assign", "hot", "--owner", workers["w1"].incarnation)
            run_flow("domains", "assign", "cold", "--owner", workers["w2"].incarnation)
        return generation

    def execute(run):
        report = run_flow("deploy", "submit", str(dag), "--run-id", run)
        require(report["state"] == "active", f"submit: {report}")
        report = wait_for(run, lambda: (lambda r: r if r["state"] != "active" else None)(
            run_flow("deploy", "inspect", "--run-id", run)))
        require(report["state"] == "succeeded" and report["tasks"]["sink"]["value"] == VALUE,
                f"{run}: {report['state']}")
        return report

    samples = []
    try:
        for index in range(rounds):
            order = MODES[index % 3:] + MODES[:index % 3]
            for mode in order:
                generation = apply(mode)
                run = f"{mode}-{index}"
                execute(run)
                tasks, metrics = sample(run, names)
                require(metrics["attempts"] == len(tasks)
                        and all(row["epoch"] == 1 for row in tasks.values()),
                        f"{run}: more than one attempt per task")
                if mode == "owned":
                    for group, owner in ((HOT, "w1"), (COLD, "w2")):
                        require(all(tasks[t]["worker"] == owner for t in group),
                                f"{run}: a domain task ran off its owner")
                if mode == "affinity":
                    metrics["fallbacks"] = sum(
                        1 for group, preferred in ((HOT, "w1"), (COLD, "w2"))
                        for t in group if tasks[t]["worker"] != preferred
                    )
                samples.append({"mode": mode, "round": index, "run": run,
                                "generation": generation, **metrics})
                print(f"{run}: makespan {metrics['makespan_ms']} ms, "
                      f"hot p95 {metrics['queue_age_ms']['hot']['p95']} ms, "
                      f"per worker {metrics['tasks_per_worker']}", flush=True)

        # Takeover: drain the hot owner while its group runs; hand off to w3.
        generation = apply("owned")
        run = "owned-takeover"
        report = run_flow("deploy", "submit", str(dag), "--run-id", run)
        require(report["state"] == "active", f"submit: {report}")
        wait_for("two hot bodies on w1", lambda: int(admin_sql(
            f"SELECT count(*) FROM rf_team.attempt WHERE run = '{run}' AND task LIKE 'hot_%'"
        )[0][0]) >= 2)
        drained = run_flow("workers", "drain", workers["w1"].incarnation)
        w3 = start("w3")
        names[w3.incarnation] = "w3"
        run_flow("domains", "assign", "hot", "--owner", w3.incarnation)
        report = wait_for(run, lambda: (lambda r: r if r["state"] != "active" else None)(
            run_flow("deploy", "inspect", "--run-id", run)))
        require(report["state"] == "succeeded" and report["tasks"]["sink"]["value"] == VALUE,
                f"{run}: {report['state']}")
        code, exited = workers["w1"].exit()
        require(code == 0 and exited["exit"] == "drained" and exited["lost"] == 0,
                f"w1 drain: {exited}")
        tasks, metrics = sample(run, names)
        on_w3 = [row["started"] for t, row in tasks.items() if t in HOT and row["worker"] == "w3"]
        require(on_w3, "w3 ran no hot task")
        require(all(tasks[t]["worker"] in ("w1", "w3") for t in HOT), "a hot task left its owners")
        metrics["takeover_ms"] = min(on_w3) - drained["drain_requested_at_ms"]
        metrics["hot_on_w1_before_drain"] = sum(1 for t in HOT if tasks[t]["worker"] == "w1")
        samples.append({"mode": "owned-takeover", "round": rounds, "run": run,
                        "generation": generation, **metrics})
        print(f"{run}: takeover {metrics['takeover_ms']} ms, makespan "
              f"{metrics['makespan_ms']} ms", flush=True)
        for node in (workers["w2"], w3):
            node.process.send_signal(signal.SIGTERM)
            node.exit()
    finally:
        for node in nodes:
            if node.process.poll() is None:
                node.kill()

    summary = {
        mode: {
            "samples": len(rows),
            "makespan_ms_median": statistics.median(r["makespan_ms"] for r in rows),
            "makespan_ms_cv": (statistics.pstdev(r["makespan_ms"] for r in rows)
                               / statistics.mean(r["makespan_ms"] for r in rows)),
            "hot_queue_p95_ms_median": statistics.median(
                r["queue_age_ms"]["hot"]["p95"] for r in rows),
        }
        for mode in MODES
        if (rows := [r for r in samples if r["mode"] == mode])
    }
    return {"version": 1, "durability": durability, "rounds": rounds,
            "fallback_ms": fallback_ms, "summary": summary, "samples": samples}


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--fallback-ms", type=int, default=2000)
    parser.add_argument("--out", type=Path, help="write the JSON report here")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    if options.rounds < 1:
        parser.error("--rounds must be at least 1")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-modes-", dir="/tmp/opencode") as temp:
            report = journey(Path(temp).resolve(), wheel, options.rounds, options.fallback_ms)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"FAIL installed shared deployment modes: {error}", file=sys.stderr)
        return 1
    text = json.dumps(report, indent=1, sort_keys=True)
    if options.out:
        options.out.write_text(text + "\n")
    print(json.dumps(report["summary"], indent=1, sort_keys=True))
    print(f"PASS installed shared deployment modes: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
