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
- with the only eligible worker drained (and so exited), its task stays
  ``ready`` and is explained: no live worker is eligible and the exited one
  is listed under ``ignored_workers``; an eligible replacement under the
  same ``--logical-id``, made the domain's owner under a new generation,
  completes the run;
- nested and overlapping groups: a policy group with ``children`` expands
  recursively for ``--allow-group``, a task in two member groups is listed
  once (``tasks explain`` names every group it belongs to) and runs once; a
  member a worker cannot run stays listed by ``workers inspect`` with its
  reason; an indivisible MultiAsset task (``record_assets=True`` with two
  asset keys) is one attempt on the one eligible worker, both
  materializations naming that attempt, beside an ordinary no-asset task;
- membership updates: a republished policy moves a task out of every
  allowed group (it waits, ``outside_allow_list`` on every worker), then a
  later generation adds its group under an allowed parent and the running
  worker, never restarted or re-flagged, claims it under that generation;
- a capability update during claims: a worker is restarted under the same
  ``--logical-id`` with ``--replace`` and one more ``--capability`` while it
  holds a task (eligible but not admitting in ``tasks explain`` while it
  drains); the old incarnation completes that task under its own
  capability revision and drains, and the successor that needs the new
  capability runs on the new incarnation under the new revision;
- logical restart with a stale owner returning: the owner of a domain is
  stopped (SIGSTOP) while it holds a retry-safe task and a hold-on-loss
  task; a new incarnation of the same logical worker replaces it and is made
  the domain's owner under the next generation; the retry-safe task runs
  again there, its successor gets the accepted predecessor value, and the
  task the old incarnation completed keeps its one attempt; the other task
  is held, and the hold survives the restart, the reassignment, a policy
  regrouping and the old incarnation's return (its late completions are
  refused and change nothing; having overslept its leases it records
  neither heartbeat nor exit, and explain never counts it admitting) until
  ``rflow recovery resolve`` repeats it once on the new incarnation;
- project worker profiles: a project with task groups ``ingestion`` and
  ``loading`` and worker profiles ``extractors``, ``loaders`` and ``both``
  adopts the hand-published policy (``rflow project plan``/``apply``);
  workers started with ``--profile-name extractors`` and ``loaders`` run
  extract and load on different workers, a task in no group waits until a
  project apply adds it to ``ingestion`` (the plan updates only the routing
  policy, no worker profile) and the running extractor claims it; then one
  worker with ``--profile-name both`` runs the whole flow, and one local
  ``rflow run --target local --apply --profile-name both`` runs it on a
  SQLite target of the same project;
- named logical slots and liveness (WORKER-PLACEMENT section 3): while an
  incarnation of ``--logical-id lv-slot`` is live, a second ``rflow worker
  --logical-id lv-slot`` is refused with ``WORKER_SLOT_LIVE`` and registers
  nothing; a worker that exits on SIGTERM, on ``--idle-exit`` or on a bound
  (``--max-wall``) is listed as exited (not draining, so ``workers.reap``
  reads it as before) and ``tasks explain`` no longer counts it, listing it
  under ``ignored_workers``; the slot restarts at once after a clean exit;
  a killed (SIGKILL) incarnation stops counting once its heartbeat expires
  on the database clock (``expired``), and the next start of its slot is
  accepted and records the dead one as exited (``retired``).
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from local_preview import ROOT, require
from shared_deployment_workers import (
    Node, admin_sql, env_var, flow_json, wait_for, write_profile,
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


# Sections after the routing journey. MARKS is replaced by the marks
# directory and GATE by a file that releases a waiting body (never a time).
PRELUDE = """\
import os
import time
from pathlib import Path
from rflow.local import AssetResult, task


def mark(name):
    (Path(MARKS) / f"{name}.{os.getpid()}").write_text(os.getcwd())


def gate():
    while not Path(GATE).exists():
        time.sleep(0.05)
"""

NESTED = """
@task(assets=["k:left", "k:right"], record_assets=True, requires=["gpu"])
def m_pair():
    mark("m_pair")
    return AssetResult({"k:left": b"left", "k:right": b"right"})


@task()
def m_plain():
    mark("m_plain")
    return 3
"""

CAPABILITY = """
@task(requires=["gpu"])
def c_long():
    mark("c_long-started")
    gate()
    mark("c_long")
    return 1


@task(requires=["cuda"], inputs={"x": "c_long"})
def c_next(x):
    mark("c_next")
    return x + 1
"""

RESTART = """
@task()
def v_first():
    mark("v_first")
    return 1


@task(inputs={"x": "v_first"}, loss_policy="retry_safe")
def v_slow(x):
    mark("v_slow-started")
    gate()
    mark("v_slow")
    return x + 1


@task(inputs={"x": "v_slow"})
def v_last(x):
    mark("v_last")
    return x * 10


@task()
def v_effect():
    mark("v_effect-started")
    gate()
    mark("v_effect")
    return 7
"""

LIVENESS = """
@task(requires=["tpu"])
def l_wait():
    mark("l_wait")
    return 1
"""

PIPELINE = """
@task()
def extract():
    mark("p_extract")
    return 1


@task(inputs={"x": "extract"})
def load(x):
    mark("p_load")
    return x + 1


@task()
def more():
    mark("p_more")
    return 5
"""

PROJECT = """\
version: 1
name: team
default-target: team
targets:
  team:
    backend: {{profile: team}}
  local:
    backend: {{sqlite: {local}}}
workers:
  groups:
    ingestion: {{tasks: [{ingestion}]}}
    loading: {{tasks: [pipeline.load]}}
  profiles:
    extractors: {{allow: {{groups: [ingestion]}}}}
    loaders: {{allow: {{groups: [loading]}}}}
    both: {{allow: {{groups: [ingestion, loading]}}}}
"""


def later_policy(**extra_groups):
    """POLICY with the later sections' groups and the restart domain."""
    groups = {**POLICY["groups"], **extra_groups}
    return {**POLICY, "groups": groups,
            "domains": {**POLICY["domains"],
                        "vault": {"members": {"tasks": ["v_first", "v_slow", "v_last"]}}}}


def ran_in(marks, task, run_marks):
    """Working directories that ran `task` since `run_marks` was taken."""
    return sorted(
        path.read_text() for path in marks.glob(f"{task}.*") if path.name not in run_marks
    )


def journey(root, wheel):
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], check=True)
    subprocess.run(
        [venv / "bin/python", "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--quiet", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
        check=True,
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
        # The drained worker exited: it is no candidate, and is named.
        waiting = explain("drained", "train")
        ignored = {w["incarnation"]: w["reason"] for w in waiting["ignored_workers"]}
        require(waiting["eligible_workers"] == 0 and waiting["admitting_workers"] == 0
                and gpu.incarnation not in {w["incarnation"] for w in waiting["workers"]}
                and ignored.get(gpu.incarnation) == "exited",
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
        print("drain: train waited (its only eligible worker drained and exited) and ran on "
              "the replacement")

        for node in (etl, reports, replacement):
            node.process.send_signal(signal.SIGTERM)
            code, exited = node.exit()
            require(code == 0 and exited["exit"] == "drained" and exited["lost"] == 0,
                    f"{node.name}: {exited}")

        later = Later(root, flow, env, run_flow, marks, nodes)
        later.nested_groups()
        later.capability_update()
        later.logical_restart()
        later.project_profiles()
        later.liveness()
    finally:
        for node in nodes:
            if node.process.poll() is None:
                node.kill()


class Later:
    """The sections after the routing journey, on the same deployment."""

    def __init__(self, root, flow, env, run_flow, marks, nodes):
        self.root, self.flow, self.env = root, flow, env
        self.run_flow, self.marks, self.nodes = run_flow, marks, nodes
        self.gate = root / "gate"
        self.sources = {}
        for name, body in (("nested", NESTED), ("capability", CAPABILITY),
                           ("restart", RESTART), ("liveness", LIVENESS)):
            self.sources[name] = root / f"{name}.py"
            self.sources[name].write_text(
                PRELUDE.replace("MARKS", repr(str(marks))).replace("GATE", repr(str(self.gate)))
                + body)

    def start(self, home, name, *extra):
        node = Node(self.flow, self.env, self.root / home, name, *extra)
        node.home = str(self.root / home)
        self.nodes.append(node)
        return node

    def stop(self, *stopping):
        for node in stopping:
            node.process.send_signal(signal.SIGTERM)
        exits = {}
        for node in stopping:
            code, exited = node.exit()
            require(code == 0 and exited["exit"] == "drained", f"{node.name}: {exited}")
            exits[node.name] = exited
        return exits

    def publish(self, document, name):
        path = self.root / f"policy-{name}.json"
        path.write_text(json.dumps(document))
        return self.run_flow("policy", "publish", str(path))["generation"]

    def submit(self, source, run):
        report = self.run_flow("deploy", "submit", str(self.sources[source]), "--run-id", run)
        require(report["run"] == run and report["state"] == "active", f"submit: {report}")

    def inspect(self, run):
        return self.run_flow("deploy", "inspect", "--run-id", run)

    def settled(self, run):
        report = self.inspect(run)
        return report if report["state"] != "active" else None

    def explain(self, run, task):
        explained = self.run_flow("tasks", "explain", "--run-id", run, "--task", task)
        return explained, {w["incarnation"]: w for w in explained["workers"]}

    def ran(self, task):
        return sorted(path.read_text() for path in self.marks.glob(f"{task}.*"))

    def attempts(self, run):
        """{(task, epoch): (worker incarnation, state, admission record)}."""
        rows = admin_sql(
            "SELECT task, epoch, worker_incarnation, state, placement FROM rf_team.attempt "
            f"WHERE run = '{run}' ORDER BY task, epoch")
        return {(task, int(epoch)): (worker, state, json.loads(record))
                for task, epoch, worker, state, record in rows}

    def holds(self, run):
        return [h for h in self.run_flow("recovery", "list")["holds"] if h["run"] == run]

    @staticmethod
    def codes(entry):
        return {reason["code"] for reason in entry["reasons"]}

    def nested_groups(self):
        """Nested/overlapping groups, MultiAsset, a no-asset task, membership updates."""
        nested = self.publish(later_policy(
            nested={"children": ["ingest", "shape"]},
            ingest={"tasks": ["m_pair"]},
            shape={"tasks": ["m_pair", "m_plain"]},
        ), "nested")
        gpu = self.start("mx-gpu", "mx-gpu", "--capability", "gpu", "--allow-group", "nested")
        shape = self.start("mx-shape", "mx-shape", "--allow-group", "shape")
        self.submit("nested", "nested")
        pair, workers = self.explain("nested", "m_pair")
        require(pair["groups"] == ["ingest", "nested", "shape"]
                and pair["policy"]["generation"] == nested, f"m_pair groups: {pair}")
        require(workers[gpu.incarnation]["eligible"]
                and self.codes(workers[shape.incarnation]) == {"missing_capability"},
                f"m_pair workers: {pair}")
        plain, workers = self.explain("nested", "m_plain")
        require(plain["groups"] == ["nested", "shape"]
                and all(workers[n.incarnation]["eligible"] for n in (gpu, shape)),
                f"m_plain: {plain}")
        # The member mx-shape cannot run stays listed, with its reason.
        listed = {t["task"]: t for t in self.run_flow(
            "workers", "inspect", shape.incarnation, "--run-id", "nested")["tasks"]}
        require(not listed["m_pair"]["eligible"] and listed["m_plain"]["eligible"],
                f"inspect mx-shape: {listed}")
        report = wait_for("the nested run", lambda: self.settled("nested"))
        require(report["state"] == "succeeded" and report["tasks"]["m_plain"]["value"] == 3,
                f"nested run: {report}")
        # One MultiAsset invocation: one attempt, both assets from it.
        pair = report["tasks"]["m_pair"]
        require(pair["attempts"] == 1 and sorted(pair["materializations"]) == ["k:left", "k:right"],
                f"m_pair: {pair}")
        rows = self.attempts("nested")
        require(sorted(rows) == [("m_pair", 1), ("m_plain", 1)], f"nested attempts: {rows}")
        require(rows[("m_pair", 1)][0] == gpu.incarnation and self.ran("m_pair") == [gpu.home],
                f"m_pair ran on {self.ran('m_pair')}")
        materialized = admin_sql(
            "SELECT m.asset, a.task, a.worker_incarnation FROM rf_team.materialization m "
            "JOIN rf_team.attempt a ON a.id = m.attempt "
            "WHERE a.run = 'nested' ORDER BY m.asset")
        require(materialized == [["k:left", "m_pair", gpu.incarnation],
                                 ["k:right", "m_pair", gpu.incarnation]],
                f"materializations: {materialized}")
        print("nested groups: m_pair listed once in ingest, nested and shape; the MultiAsset "
              "task ran as one attempt on the gpu worker with both assets; m_plain ran once")

        # Membership update: m_plain leaves every allowed group, then its new
        # group joins `nested`; neither worker restarts.
        moved = self.publish(later_policy(
            nested={"children": ["ingest", "shape"]},
            ingest={"tasks": ["m_pair"]},
            shape={"tasks": ["m_pair"]},
            late={"tasks": ["m_plain"]},
        ), "moved")
        shown = self.run_flow("policy", "show")
        require(shown["policy"]["generation"] == moved
                and shown["document"]["groups"]["late"] == {"tasks": ["m_plain"]},
                f"policy show: {shown}")
        before = self.ran("m_plain")
        self.submit("nested", "regrouped")
        wait_for("m_pair of the regrouped run",
                 lambda: self.inspect("regrouped")["tasks"]["m_pair"]["state"] == "succeeded")
        time.sleep(2)
        require(self.inspect("regrouped")["tasks"]["m_plain"]["state"] == "ready",
                "m_plain waits outside every allowed group")
        waiting, workers = self.explain("regrouped", "m_plain")
        # (Workers of earlier sections exited: they are not listed.)
        require(waiting["groups"] == ["late"]
                and all(self.codes(workers[n.incarnation]) == {"outside_allow_list"}
                        for n in (gpu, shape)), f"m_plain waiting: {waiting}")
        joined = self.publish(later_policy(
            nested={"children": ["ingest", "shape", "late"]},
            ingest={"tasks": ["m_pair"]},
            shape={"tasks": ["m_pair"]},
            late={"tasks": ["m_plain"]},
        ), "joined")
        report = wait_for("the regrouped run", lambda: self.settled("regrouped"))
        require(report["state"] == "succeeded", f"regrouped: {report}")
        worker, _, record = self.attempts("regrouped")[("m_plain", 1)]
        require(worker == gpu.incarnation and record["policy"]["generation"] == joined,
                f"m_plain admitted to {worker} under {record['policy']}")
        require(self.ran("m_plain") == sorted(before + [gpu.home]), "m_plain ran once more")
        self.stop(gpu, shape)
        print(f"membership: generation {moved} left m_plain outside every allowed group "
              f"(it waited); generation {joined} put its group under nested and the running "
              f"gpu worker claimed it")

    def capability_update(self):
        """A logical worker restarted with one more capability while it holds a task."""
        self.gate.unlink(missing_ok=True)
        first = self.start("cap-1", "cap", "--capability", "gpu")
        self.submit("capability", "capability")
        wait_for("c_long on cap-1", lambda: self.ran("c_long-started") == [first.home], first)
        second = self.start("cap-2", "cap", "--replace", first.incarnation,
                            "--capability", "gpu", "--capability", "cuda")
        require(second.registered["replaced"] == first.incarnation
                and second.registered["capability_revision"]
                != first.registered["capability_revision"],
                f"replacement: {second.registered}")
        # The replacement drains the old incarnation once it has registered.
        require(second.registered["named"] and second.registered["retired"] == [],
                f"a takeover retires nothing: {second.registered}")
        waiting, workers = wait_for("cap-1 draining", lambda: (lambda e: e if e[1][
            first.incarnation]["draining"] else None)(self.explain("capability", "c_next")))
        require(self.codes(workers[first.incarnation]) == {"missing_capability"}
                and workers[second.incarnation]["eligible"], f"c_next: {waiting}")
        # The draining, live cap-1 is still a candidate: eligible for
        # c_long's kind of work, but admitting nothing.
        long_task, workers = self.explain("capability", "c_long")
        draining = workers[first.incarnation]
        require(draining["eligible"] and not draining["admitting"]
                and draining["verdict"]["refusal"]["code"] == "worker_draining",
                f"c_long on the draining cap-1: {long_task}")
        self.gate.write_text("")
        code, exited = first.exit()
        require(code == 0 and exited["exit"] == "drained" and exited["succeeded"] == 1
                and exited["lost"] == 0, f"cap-1 drained: {exited}")
        report = wait_for("the capability run", lambda: self.settled("capability"), second)
        require(report["state"] == "succeeded" and report["tasks"]["c_next"]["value"] == 2,
                f"capability run: {report}")
        rows = self.attempts("capability")
        require(rows[("c_long", 1)][0] == first.incarnation
                and rows[("c_long", 1)][2]["capability"]
                == first.registered["capability_revision"]
                and rows[("c_next", 1)][0] == second.incarnation
                and rows[("c_next", 1)][2]["capability"]
                == second.registered["capability_revision"]
                and sorted(rows) == [("c_long", 1), ("c_next", 1)],
                f"capability attempts: {rows}")
        listed = [w for w in self.run_flow("workers", "list")["workers"]
                  if w["logical_id"] == "cap"]
        require(len(listed) == 2 and {w["draining"] for w in listed} == {True, False},
                f"logical worker cap: {listed}")
        self.stop(second)
        print("capability update: cap-1 completed c_long under its own capability revision "
              "and drained; c_next (needs cuda) ran on the restarted cap")

    def logical_restart(self):
        """A stale domain owner returns after its logical worker was restarted."""
        self.gate.unlink(missing_ok=True)
        old = self.start("vault-1", "vault", "--slots", "2")
        owned = self.run_flow("domains", "assign", "vault", "--owner", old.incarnation)
        self.submit("restart", "restart")
        wait_for("v_slow and v_effect on the old incarnation", lambda: (
            self.ran("v_slow-started") == [old.home]
            and self.ran("v_effect-started") == [old.home]), old)
        require(self.inspect("restart")["tasks"]["v_first"]["state"] == "succeeded",
                "v_first completed on the old incarnation")
        os.kill(old.native, signal.SIGSTOP)
        new = self.start("vault-2", "vault", "--slots", "2", "--replace", old.incarnation)
        require(new.registered["replaced"] == old.incarnation, f"restart: {new.registered}")
        moved = self.run_flow("domains", "assign", "vault", "--owner", new.incarnation)
        require(moved["generation"] == owned["generation"] + 1, f"reassign: {moved}")
        self.gate.write_text("")
        held = wait_for("the hold", lambda: self.holds("restart"), new)
        require([h["task"] for h in held] == ["v_effect"], f"holds: {held}")
        wait_for("v_last", lambda: self.inspect("restart")["tasks"]["v_last"]["state"]
                 == "succeeded", new)
        require(self.inspect("restart")["state"] == "blocked", "the held run is blocked")
        # A regrouping publication does not clear the hold.
        regrouped = self.publish(later_policy(effects={"tasks": ["v_effect"]}), "effects")
        before = self.inspect("restart")
        os.kill(old.native, signal.SIGCONT)
        time.sleep(6)
        require(self.inspect("restart") == before, "the returning stale owner changed the run")
        require(self.holds("restart") == held, f"the hold changed: {self.holds('restart')}")
        # It was drained by the replacement; SIGTERM is its first signal.
        old.process.send_signal(signal.SIGTERM)
        code, exited = old.exit()
        require(code == 0 and exited["exit"] == "drained" and exited["succeeded"] == 1
                and exited["lost"] == 2, f"the stale owner's outcomes: {exited}")
        # It overslept its leases while stopped, so it wrote no liveness on
        # return (no heartbeat, no exit record): explain shows it drained
        # (guard 1 worker_draining) until its heartbeat expires, never
        # admitting; inspected, guard 6 still refuses it the domain.
        waiting, workers = self.explain("restart", "v_last")
        ignored = {w["incarnation"]: w["reason"] for w in waiting["ignored_workers"]}
        if old.incarnation in workers:
            seen = workers[old.incarnation]
            require(not seen["admitting"] and seen["draining"]
                    and seen["guards"][0]["verdict"]["refusal"]["code"] == "worker_draining",
                    f"the drained stale owner in explain: {waiting}")
        else:
            require(ignored.get(old.incarnation) == "expired",
                    f"the drained stale owner in explain: {waiting}")
        inspected = self.run_flow("workers", "inspect", old.incarnation, "--run-id", "restart")
        v_last = {t["task"]: t for t in inspected["tasks"]}["v_last"]
        require(inspected["exited_at_ms"] is None
                and v_last["domain_refusal"]["code"] == "not_domain_owner",
                f"old owner: {inspected}")
        self.run_flow(
            "recovery", "resolve", "--run", "restart", "--task", "v_effect",
            "--epoch", str(held[0]["epoch"]), "--action", "authorise-repeat",
            "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
            "--explanation", "the stale incarnation's body was refused")
        report = wait_for("the restart run", lambda: self.settled("restart"), new)
        require(report["state"] == "succeeded" and report["tasks"]["v_last"]["value"] == 20
                and report["tasks"]["v_effect"]["value"] == 7, f"restart run: {report}")
        rows = self.attempts("restart")
        old_gen, new_gen = owned["generation"], moved["generation"]
        # The authorised repeat is the only attempt after the lost one (the
        # resolution takes its own epoch).
        repeat = [key for key in rows if key[0] == "v_effect" and key[1] > 1]
        require(len(repeat) == 1, f"v_effect attempts: {sorted(rows)}")
        expected = {
            ("v_first", 1): (old.incarnation, "succeeded", old_gen),
            ("v_slow", 1): (old.incarnation, "expired", old_gen),
            ("v_slow", 2): (new.incarnation, "succeeded", new_gen),
            ("v_last", 1): (new.incarnation, "succeeded", new_gen),
            ("v_effect", 1): (old.incarnation, "expired", None),
            repeat[0]: (new.incarnation, "succeeded", None),
        }
        actual = {key: (worker, state, (record["domain"] or {}).get("generation"))
                  for key, (worker, state, record) in rows.items()}
        require(actual == expected, f"restart attempts: {actual}")
        require(rows[repeat[0]][2]["policy"]["generation"] == regrouped,
                f"v_effect repeat: {rows[repeat[0]]}")
        self.stop(new)
        print(f"logical restart: v_first kept its one attempt, v_slow ran again under domain "
              f"generation {new_gen}, v_last got 20; v_effect stayed held through the restart, "
              f"reassignment, regrouping and the stale owner's return, then ran once")

    def project_profiles(self):
        """Project task groups and worker profiles adopt the hand-published policy."""
        project = self.root / "project"
        (project / "flows").mkdir(parents=True)
        (project / "flows" / "pipeline.py").write_text(
            PRELUDE.replace("MARKS", repr(str(self.marks))).replace("GATE", repr(str(self.gate)))
            + PIPELINE)
        local = json.dumps(str(self.root / "local" / "deployment.db"))

        def write(ingestion):
            (project / "rflow_project.yml").write_text(
                PROJECT.format(local=local, ingestion=ingestion))

        def plan(name):
            out = self.root / f"plan-{name}.json"
            result = subprocess.run(
                [self.flow, "project", "plan", "--target", "team", "--out", out],
                cwd=project, env=self.env, capture_output=True, check=False)
            require(result.returncode == 0, f"plan {name}: {result.stderr.decode()[-2000:]}")
            document = json.loads(out.read_text())
            changed = {(a["kind"], a["action"]) for a in document["actions"]
                       if a["action"] != "none"}
            applied = subprocess.run(
                [self.flow, "project", "apply", out, "--json"],
                cwd=project, env=self.env, capture_output=True, check=False)
            require(applied.returncode == 0, f"apply {name}: {applied.stderr.decode()[-2000:]}")
            return changed

        write("pipeline.extract")
        changed = plan("adopt")
        require(("route_policy", "adopt") in changed
                and {("worker_profile", "create")} <= changed, f"first plan: {changed}")
        extractors = self.start("pf-extract", "pf-extract", "--profile-name", "extractors")
        loaders = self.start("pf-load", "pf-load", "--profile-name", "loaders")
        require(extractors.registered["capability"]["allow"]
                == {"groups": ["ingestion"], "tasks": []}, f"profile: {extractors.registered}")
        submitted = self.run_flow("deploy", "submit", "--flow", "pipeline", "--run-id", "profiles")
        require(submitted["state"] == "active", f"submit: {submitted}")
        wait_for("extract and load", lambda: all(
            self.inspect("profiles")["tasks"][t]["state"] == "succeeded"
            for t in ("extract", "load")))
        require(self.ran("p_extract") == [extractors.home]
                and self.ran("p_load") == [loaders.home],
                f"extract on {self.ran('p_extract')}, load on {self.ran('p_load')}")
        require(self.inspect("profiles")["tasks"]["more"]["state"] == "ready", "more waits")
        waiting, workers = self.explain("profiles", "more")
        require(all(self.codes(workers[n.incarnation]) == {"outside_allow_list"}
                    for n in (extractors, loaders)), f"more waiting: {waiting}")
        # Add `more` to ingestion; no worker profile changes or restarts.
        write("pipeline.extract, pipeline.more")
        changed = plan("more")
        require(changed == {("route_policy", "update")}, f"second plan: {changed}")
        report = wait_for("the profiles run", lambda: self.settled("profiles"))
        require(report["state"] == "succeeded" and report["tasks"]["load"]["value"] == 2
                and report["tasks"]["more"]["value"] == 5, f"profiles run: {report}")
        require(self.ran("p_more") == [extractors.home], f"more ran on {self.ran('p_more')}")
        generation = self.run_flow("policy", "show")["policy"]["generation"]
        rows = self.attempts("profiles")
        require(rows[("more", 1)][2]["policy"]["generation"] == generation
                and rows[("extract", 1)][2]["policy"]["generation"] == generation - 1,
                f"admissions: {rows}")
        self.stop(extractors, loaders)

        both = self.start("pf-both", "pf-both", "--profile-name", "both")
        self.run_flow("deploy", "submit", "--flow", "pipeline", "--run-id", "together")
        report = wait_for("the together run", lambda: self.settled("together"))
        require(report["state"] == "succeeded", f"together: {report}")
        require({w for w, _, _ in self.attempts("together").values()} == {both.incarnation},
                "one worker ran the flow")
        self.stop(both)

        # The same project on a local SQLite target, one worker for both groups.
        result = subprocess.run(
            [self.flow, "run", "--target", "local", "pipeline", "--apply",
             "--profile-name", "both"],
            cwd=project, env=self.env, capture_output=True, check=False)
        require(result.returncode == 0, f"local run: {result.stderr.decode()[-2000:]}")
        events = [json.loads(line) for line in result.stdout.decode().splitlines()
                  if line.startswith("{")]
        registered = [e for e in events if e.get("event") == "registered"]
        exited = [e for e in events if e.get("event") == "exited"]
        require(len(registered) == 1 and registered[0]["deployment"]["backend"] == "sqlite"
                and registered[0]["capability"]["allow"]
                == {"groups": ["ingestion", "loading"], "tasks": []},
                f"local worker: {registered}")
        require(len(exited) == 1 and exited[0]["succeeded"] == 3
                and exited[0]["runs"]["succeeded"] == 1, f"local run: {exited}")
        print("profiles: extract on the extractors worker, load on the loaders worker; "
              "adding more to ingestion by project apply let the running extractor claim it; "
              "one worker with the both profile ran the flow on PostgreSQL and on a local "
              "SQLite target")

    def liveness(self):
        """Named logical slots and worker liveness (WORKER-PLACEMENT section 3)."""
        self.submit("liveness", "liveness")
        watch = self.start("lv-watch", "lv-watch")
        slot = self.start("lv-slot-1", "lv-slot")
        require(slot.registered["named"] and slot.registered["retired"] == [],
                f"lv-slot: {slot.registered}")

        def incarnations():
            return {w["incarnation"] for w in self.run_flow("workers", "list")["workers"]}

        def serving(workers):
            # The drained stale owner of logical_restart may still be listed
            # (draining, never admitting) until its heartbeat expires.
            return {i for i, w in workers.items() if not w["draining"]}

        # 1. A second live incarnation of the named slot is refused.
        before = incarnations()
        self.run_flow("worker", "--logical-id", "lv-slot", "--lease-ms", "3000",
                      code=2, error="WORKER_SLOT_LIVE")
        require(incarnations() == before, "the refused start registered a worker")
        _, workers = self.explain("liveness", "l_wait")
        require(serving(workers) == {watch.incarnation, slot.incarnation}
                and self.codes(workers[slot.incarnation]) == {"missing_capability"},
                f"live workers: {sorted(serving(workers))}")

        # 2. A clean exit admits nothing more: SIGTERM, --idle-exit, a bound.
        self.stop(slot)
        idle = self.start("lv-idle", "lv-idle", "--idle-exit", "1")
        code, exited = idle.exit()
        require(code == 0 and exited["exit"] == "idle", f"lv-idle: {exited}")
        bounded = self.start("lv-bound", "lv-bound", "--max-wall", "1")
        code, exited = bounded.exit()
        require(code == 0 and exited["exit"] == "bounded", f"lv-bound: {exited}")
        waiting, workers = self.explain("liveness", "l_wait")
        ignored = {w["incarnation"]: w["reason"] for w in waiting["ignored_workers"]}
        require(serving(workers) == {watch.incarnation} and waiting["eligible_workers"] == 0
                and waiting["next"] is None
                and all(ignored.get(n.incarnation) == "exited" for n in (slot, idle, bounded)),
                f"after the clean exits: {waiting}")
        listed = {w["incarnation"]: w for w in self.run_flow("workers", "list")["workers"]}
        require(all(listed[n.incarnation]["exited"] and not listed[n.incarnation]["draining"]
                    for n in (slot, idle, bounded)) and not listed[watch.incarnation]["exited"],
                f"listed: {[listed[n.incarnation] for n in (slot, idle, bounded)]}")
        # The slot restarts at once after its clean exit.
        again = self.start("lv-slot-2", "lv-slot")
        require(again.registered["retired"] == [], f"restart: {again.registered}")

        # 1. A dead incarnation never blocks a restart: killed, it stops
        # counting once its heartbeat expires on the database clock, and the
        # next start of its slot records it as exited.
        again.kill()
        wait_for("the killed incarnation's heartbeat to expire", lambda: not self.run_flow(
            "workers", "inspect", again.incarnation)["live"], watch)
        waiting, workers = self.explain("liveness", "l_wait")
        ignored = {w["incarnation"]: w["reason"] for w in waiting["ignored_workers"]}
        require(again.incarnation not in workers and ignored.get(again.incarnation) == "expired",
                f"the killed incarnation in explain: {waiting}")
        third = self.start("lv-slot-3", "lv-slot")
        require(third.registered["retired"] == [again.incarnation],
                f"restart after the kill: {third.registered}")
        dead = self.run_flow("workers", "inspect", again.incarnation)
        require(dead["exited_at_ms"] is not None and not dead["live"], f"killed: {dead}")
        self.stop(third, watch)
        print("liveness: a second live lv-slot was refused (WORKER_SLOT_LIVE, nothing written); "
              "workers that exited on SIGTERM, --idle-exit and --max-wall stopped counting in "
              "tasks explain; a killed incarnation expired and the next start retired it")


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
