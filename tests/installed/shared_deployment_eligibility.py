"""Tasks route by capability, task group, pool and owned domain to the right
worker of a shared deployment over TCP with verified TLS.

Run under ``tests/postgres_shared_deployment_fixture.sh`` (a disposable
PostgreSQL 16.4 that accepts only hostssl + SCRAM):

    tests/postgres_shared_deployment_fixture.sh \\
        python3 -B tests/installed/shared_deployment_eligibility.py WHEEL

From a fresh venv with the wheel installed, through the installed ``rflow``:

- ``rflow policy publish`` sets the deployment's task groups, a pool route and
  an owned domain; republishing replays, an overlapping policy is refused;
- a plan declares ``@task(requires=[...], groups=[...])``; three workers
  declare ``--capability``, ``--allow-group``, ``--exclude-group``,
  ``--pool`` and ``--allow-task``; every task runs only on the worker that
  is eligible for it, and the owned-domain task waits until
  ``rflow domains assign`` names its owner;
- ``rflow tasks explain`` and ``rflow workers inspect`` give the same answer as
  the claims (stable reason codes per worker);
- with the only eligible worker drained, its task stays ``ready`` and is
  explained (eligible but not admitting); an eligible replacement, made the
  domain's owner under a new generation, completes the run.
"""

import argparse
import json
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from local_preview import ROOT, require
from shared_deployment_workers import (
    TIMEOUT, Node, env_var, flow_json, wait_for, write_profile,
)

SOURCE = """\
import os
from pathlib import Path
from rflow.local import task


def mark(name):
    (Path({marks!r}) / f"{{name}}.{{os.getpid()}}").write_text(os.getcwd())


@task(requires=["gpu"])
def train():
    mark("train")
    return 1


@task(groups=["etl"])
def extract():
    mark("extract")
    return 2


@task(groups=["etl"], inputs={{"x": "extract"}})
def load(x):
    mark("load")
    return x + 1


@task()
def report():
    mark("report")
    return 4


@task()
def post():
    mark("post")
    return 5
"""

POLICY = {
    "groups": {"reporting": {"tasks": ["report"]}},
    "group_routes": {"reporting": {"pools": ["reports"]}},
    "domains": {"ledger": {"members": {"tasks": ["post"]}}},
}


def ran_in(marks, task, run_marks):
    """Working directories that ran `task` since `run_marks` was taken."""
    return sorted(
        path.read_text() for path in marks.glob(f"{task}.*") if path.name not in run_marks
    )


def journey(root, wheel):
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
    write_profile(
        profiles / "team.json", backend="postgres", url=env_var("RUSTFLOW_TEST_POSTGRES_TLS_URL"),
        password_file=env_var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE"), schema="rf_team",
        namespace="team",
    )
    env = {
        "PATH": f"{venv / 'bin'}:/usr/bin:/bin",
        "HOME": str(root),
        "RUSTFLOW_PROFILE_DIR": str(profiles),
    }
    cwd = root / "operator"
    cwd.mkdir()
    team = ("--backend", "team")

    def run_flow(*args, **kwargs):
        return flow_json(flow, env, cwd, *args, *team, **kwargs)

    require(run_flow("deploy", "init")["created"], "init")
    policy = root / "policy.json"
    policy.write_text(json.dumps(POLICY))
    published = run_flow("policy", "publish", str(policy))
    require(published["generation"] == 1 and not published["replayed"], f"policy: {published}")
    replayed = run_flow("policy", "publish", str(policy), "--expect-generation", "0")
    require(replayed["generation"] == 1 and replayed["replayed"], f"replay: {replayed}")
    overlap = root / "overlap.json"
    overlap.write_text(json.dumps({"domains": {
        "a": {"members": {"tasks": ["post"]}}, "b": {"members": {"tasks": ["post"]}},
    }}))
    run_flow("policy", "publish", str(overlap), code=2, error="DOMAIN_OVERLAP")

    marks = root / "marks"
    marks.mkdir()
    source = root / "dag.py"
    source.write_text(SOURCE.format(marks=str(marks)))

    def submit(run):
        report = run_flow("deploy", "submit", str(source), "--run-id", run)
        require(report["run"] == run and report["state"] == "active", f"submit: {report}")

    def inspect(run):
        return run_flow("deploy", "inspect", "--run-id", run)

    def settled(run):
        report = inspect(run)
        return report if report["state"] != "active" else None

    def explain(run, task):
        return run_flow("tasks", "explain", "--run-id", run, "--task", task)

    nodes = []
    try:
        submit("routed")
        nobody = explain("routed", "train")
        require(nobody["declared"] == {"requires": ["gpu"]} and nobody["workers"] == []
                and nobody["admitting_workers"] == 0, f"explain before workers: {nobody}")
        gpu = Node(flow, env, root / "node-gpu", "node-gpu",
                   "--capability", "gpu", "--exclude-group", "etl", "--exclude-group", "reporting")
        etl = Node(flow, env, root / "node-etl", "node-etl", "--allow-group", "etl")
        reports = Node(flow, env, root / "node-reports", "node-reports",
                       "--pool", "reports", "--allow-task", "report")
        nodes += [gpu, etl, reports]
        require(gpu.registered["capability"]["capabilities"] == ["gpu"], "declared capability")

        # Everything but the owned-domain task runs, each on its worker.
        wait_for("the unowned tasks", lambda: all(
            inspect("routed")["tasks"][t]["state"] == "succeeded"
            for t in ("train", "extract", "load", "report")
        ))
        require(inspect("routed")["tasks"]["post"]["state"] == "ready", "post waits for an owner")
        post = explain("routed", "post")
        require(post["domain"] == {"name": "ledger", "generation": None, "owner": None}
                and post["eligible_workers"] == 0, f"unowned domain: {post}")
        assigned = run_flow("domains", "assign", "ledger", "--owner", gpu.incarnation)
        require(assigned["generation"] == 1 and assigned["owner"] == gpu.incarnation,
                f"assign: {assigned}")
        report = wait_for("the routed run", lambda: settled("routed"))
        require(report["state"] == "succeeded", f"routed run: {report}")
        expected = {
            "train": root / "node-gpu", "extract": root / "node-etl",
            "load": root / "node-etl", "report": root / "node-reports",
            "post": root / "node-gpu",
        }
        for task, where in expected.items():
            require(ran_in(marks, task, set()) == [str(where)], f"{task} ran on {where.name}")
        print("routing: train->gpu (capability), extract/load->etl (group), "
              "report->reports (pool route), post->gpu (domain owner)")

        # The explanation agrees with the claims, with stable reason codes.
        train = explain("routed", "train")
        by_name = {w["logical_id"]: w for w in train["workers"]}
        require(by_name["node-gpu"]["eligible"], f"gpu eligible: {train}")
        require({r["code"] for r in by_name["node-etl"]["reasons"]}
                == {"missing_capability", "outside_allow_list"}, f"etl reasons: {train}")
        require({r["code"] for r in by_name["node-reports"]["reasons"]}
                == {"missing_capability", "outside_allow_list"}, f"reports reasons: {train}")
        load = explain("routed", "load")
        require(load["groups"] == ["etl"], f"load groups: {load}")
        require({r["code"] for r in {w["logical_id"]: w for w in load["workers"]}["node-gpu"]
                 ["reasons"]} == {"explicitly_excluded"}, f"load on gpu: {load}")
        report_task = explain("routed", "report")
        require({r["code"] for r in {w["logical_id"]: w for w in report_task["workers"]}
                 ["node-etl"]["reasons"]} >= {"pool_not_routed"}, f"report: {report_task}")
        inspected = run_flow("workers", "inspect", etl.incarnation, "--run-id", "routed")
        eligible = {t["task"] for t in inspected["tasks"] if t["eligible"]}
        require(eligible == {"extract", "load"}, f"inspect etl: {inspected}")
        require(inspected["policy"]["generation"] == 1, f"inspect policy: {inspected}")
        owner = run_flow("workers", "inspect", gpu.incarnation)
        require([d["name"] for d in owner["owns"]] == ["ledger"], f"owns: {owner}")

        # Drain the only GPU worker: `train` waits, explained.
        before = {path.name for path in marks.iterdir()}
        run_flow("workers", "drain", gpu.incarnation)
        code, exited = gpu.exit()
        require(code == 0 and exited["exit"] == "drained", f"gpu drain: {exited}")
        submit("drained")
        wait_for("the etl and report tasks", lambda: all(
            inspect("drained")["tasks"][t]["state"] == "succeeded"
            for t in ("extract", "load", "report")
        ))
        time.sleep(2)
        require(inspect("drained")["tasks"]["train"]["state"] == "ready", "train waits")
        waiting = explain("drained", "train")
        drained = {w["logical_id"]: w for w in waiting["workers"]}["node-gpu"]
        require(waiting["eligible_workers"] == 1 and waiting["admitting_workers"] == 0
                and drained["eligible"] and not drained["admitting"]
                and drained["verdict"]["refusal"]["code"] == "worker_draining",
                f"drained explanation: {waiting}")

        # An eligible replacement takes over, and the domain moves to it.
        replacement = Node(flow, env, root / "node-gpu-2", "node-gpu",
                           "--capability", "gpu", "--exclude-group", "etl",
                           "--exclude-group", "reporting")
        nodes.append(replacement)
        moved = run_flow("domains", "assign", "ledger", "--owner", replacement.incarnation)
        require(moved["generation"] == 2, f"reassign: {moved}")
        report = wait_for("the drained run", lambda: settled("drained"))
        require(report["state"] == "succeeded", f"drained run: {report}")
        for task in ("train", "post"):
            require(ran_in(marks, task, before) == [str(root / "node-gpu-2")],
                    f"{task} ran on the replacement")
        print("drain: train waited (eligible worker draining) and ran on the replacement")

        for node in (etl, reports, replacement):
            node.process.send_signal(signal.SIGTERM)
            code, exited = node.exit()
            require(code == 0 and exited["exit"] == "drained" and exited["lost"] == 0,
                    f"{node.name}: {exited}")
    finally:
        for node in nodes:
            if node.process.poll() is None:
                node.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-elig-", dir="/tmp/opencode") as temp:
            journey(Path(temp).resolve(), wheel)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"FAIL installed shared deployment eligibility: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed shared deployment eligibility: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
