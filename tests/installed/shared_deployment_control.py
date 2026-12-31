"""Policy, preference, cancellation, holds and owner fencing on the workers of
a shared deployment over TCP with verified TLS.

Run under ``tests/postgres_shared_deployment_fixture.sh`` (a disposable
PostgreSQL 16.4 that accepts only hostssl + SCRAM):

    tests/postgres_shared_deployment_fixture.sh \\
        python3 -B tests/installed/shared_deployment_control.py WHEEL

From a fresh venv with the wheel installed, through the installed ``rflow``
(each claim's admission record, the ``attempt.placement`` column, is read
from the fixture's admin socket for the checks):

1. group expansion (WP17) and task capability (WP02): nested groups expand
   for ``--allow-group``, several allowed groups are a union, an
   ``--exclude-task`` removes one member, and a worker that allows only
   ``extract`` never claims ``load``;
2. hard pin (WP12): a task routed to one logical worker runs only there;
   with that worker drained it waits, explained, while an unrestricted
   worker stays idle, and a new incarnation of the pinned worker runs it;
3. soft preference (WP03): a preferred worker takes the route's tasks; with
   it drained a task waits ``fallback_after_ms`` (``not_preferred``) and is
   then claimed by another hard-eligible worker, never outside the route;
4. ordered reassignment (WP08): a policy generation moves a chain's group to
   another pool while its middle task runs; that task completes on its
   original fence and generation, and its successor is claimed under the new
   generation on the new pool with the accepted predecessor value;
5. publish-versus-claim race (P36): policy generations alternate a fan-out
   group between two pools while both pools claim; every admission names
   one whole generation and the worker it went to is routed by it;
6. cancellation, drain and holds: ``rflow deploy cancel`` stops a running
   body and its successors never start; ``rflow workers drain`` lets a
   worker finish what it holds; a killed worker's hold-on-loss task is
   listed by ``rflow recovery list --backend``, inspected and resolved with
   ``authorise-repeat``, and runs again on another worker;
7. retained retry input (S07): while a task waits for its retry, its
   source file is replaced and a newer run of the same tasks accepts a
   different upstream value; the retry runs the original code on the
   original accepted input;
8. stale domain owner after a partition (P37, fault fixture R32-F): the
   owner of a domain reaches the database through the plaintext fault proxy;
   while it is cut off the domain is reassigned, its task is recovered at
   lease expiry by the new owner, and when the partition heals the old owner
   is refused (its late completion changes nothing) and admits no task of
   the domain.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from local_preview import ROOT, require
from shared_deployment_workers import (
    FaultProxy, Node, admin_sql, env_var, flow_json, wait_for, write_profile,
)

PRELUDE = """\
import os
import time
from pathlib import Path
from rflow.local import RetryTask, task


def mark(name):
    (Path({marks!r}) / f"{{name}}.{{os.getpid()}}").write_text(os.getcwd())

"""

SOURCES = {
    "groups": """
@task()
def g_extract():
    mark("g_extract")
    return 1


@task(inputs={{"x": "g_extract"}})
def g_load(x):
    mark("g_load")
    return x + 1


@task(inputs={{"x": "g_load"}})
def g_clean(x):
    mark("g_clean")
    return x + 1
""",
    "pin": """
@task()
def p_audit():
    mark("p_audit")
    return 7
""",
    "prefer": """
@task()
def s_first():
    mark("s_first")
    return 1


@task(inputs={{"x": "s_first"}})
def s_second(x):
    mark("s_second")
    return x + 1
""",
    "chain": """
@task()
def o_a():
    mark("o_a")
    return 1


@task(inputs={{"x": "o_a"}})
def o_b(x):
    mark("o_b-started")
    time.sleep(5)
    mark("o_b")
    return x + 1


@task(inputs={{"x": "o_b"}})
def o_c(x):
    mark("o_c")
    return x * 10
""",
    "race": "".join(f"""
@task()
def r_{i:02}():
    time.sleep(0.2)
    return {i}
""" for i in range(24)),
    "cancel": """
@task()
def c_slow():
    mark("c_slow-started")
    time.sleep(60)
    mark("c_slow")
    return 1


@task(inputs={{"x": "c_slow"}})
def c_after(x):
    mark("c_after")
    return x
""",
    "hold": """
@task()
def h_body():
    mark("h_body-started")
    time.sleep(6)
    mark("h_body")
    return 3


@task(inputs={{"x": "h_body"}})
def h_after(x):
    mark("h_after")
    return x + 1
""",
    "pointer": """
@task()
def i_seed():
    return 5


@task(inputs={{"x": "i_seed"}}, retry={{"delay_ms": RETRY_MS}})
def i_use(x):
    mark(f"i_use-{{x}}")
    retried = Path({marks!r}) / "i_use.retried"
    if not retried.exists():
        retried.write_text("")
        raise RetryTask()
    return x * 2
""",
    "domain": """
@task(loss_policy="retry_safe")
def d_post():
    mark("d_post-started")
    time.sleep(4)
    mark("d_post")
    return 5


@task(inputs={{"x": "d_post"}})
def d_next(x):
    mark("d_next")
    return x + 1
""",
}

FALLBACK_MS = 5000
RETRY_MS = 15000
# The same task names, read from the same path once it has been replaced.
LATEST_POINTER = """
@task()
def i_seed():
    return 99


@task(inputs={{"x": "i_seed"}})
def i_use(x):
    mark(f"i_use-{{x}}")
    return x * 3
"""


def policy(race_pool, chain_pool):
    return {
        "groups": {
            "etl": {"children": ["ingest", "shape"]},
            "ingest": {"tasks": ["g_extract"]},
            "shape": {"tasks": ["g_load", "g_clean"]},
            "warmable": {"tasks": ["s_first", "s_second"]},
            "chain": {"tasks": ["o_a", "o_b", "o_c"]},
            "race": {"tasks": [f"r_{i:02}" for i in range(24)]},
        },
        "group_routes": {
            "warmable": {"pools": ["etl"],
                         "prefer": {"pools": ["warm"], "fallback_after_ms": FALLBACK_MS}},
            "chain": {"pools": [chain_pool]},
            "race": {"pools": [race_pool]},
        },
        "task_routes": {"p_audit": {"workers": ["node-pin"]}},
        "domains": {"ledger": {"members": {"tasks": ["d_post", "d_next"]}}},
    }


def attempts(run):
    """(task, epoch, worker incarnation, state, admission record) of a run."""
    rows = admin_sql(
        "SELECT task, epoch, worker_incarnation, state, placement FROM rf_team.attempt "
        f"WHERE run = '{run}' ORDER BY task, epoch"
    )
    return [(task, int(epoch), worker, state, json.loads(record))
            for task, epoch, worker, state, record in rows]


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
    url = env_var("RUSTFLOW_TEST_POSTGRES_TLS_URL")
    password = env_var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE")
    write_profile(profiles / "team.json", backend="postgres", url=url, password_file=password,
                  schema="rf_team", namespace="team")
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

    marks = root / "marks"
    marks.mkdir()
    sources = {}
    for name, body in SOURCES.items():
        sources[name] = root / f"{name}.py"
        body = body.replace("RETRY_MS", str(RETRY_MS))
        sources[name].write_text(PRELUDE.format(marks=str(marks)) + body.format(marks=str(marks)))

    generations = {}

    def publish(race_pool, chain_pool):
        path = root / f"policy-{race_pool}-{chain_pool}.json"
        path.write_text(json.dumps(policy(race_pool, chain_pool)))
        published = run_flow("policy", "publish", str(path))
        generations[published["generation"]] = (race_pool, chain_pool)
        return published["generation"]

    def submit(source, run):
        report = run_flow("deploy", "submit", str(sources[source]), "--run-id", run)
        require(report["run"] == run and report["state"] == "active", f"submit: {report}")

    def inspect(run):
        return run_flow("deploy", "inspect", "--run-id", run)

    def settled(run):
        report = inspect(run)
        return report if report["state"] not in ("active", "cancelling") else None

    def explain(run, task):
        return run_flow("tasks", "explain", "--run-id", run, "--task", task)

    def by_worker(explained):
        return {w["incarnation"]: w for w in explained["workers"]}

    def ran(task):
        return sorted(path.read_text() for path in marks.glob(f"{task}.*"))

    def codes(entry):
        return {reason["code"] for reason in entry["reasons"]}

    require(run_flow("deploy", "init")["created"], "init")
    first = publish("pa", "m1")
    require(first == 1, f"first generation {first}")
    nodes = []

    def start(name, *extra, **kwargs):
        home = root / f"{name}-{len(nodes)}"
        node = Node(flow, env, home, name, *extra, **kwargs)
        node.home = str(home)
        nodes.append(node)
        return node

    def stop(*stopping):
        for node in stopping:
            node.process.send_signal(signal.SIGTERM)
        results = {}
        for node in stopping:
            code, exited = node.exit()
            require(code == 0 and exited["exit"] == "drained", f"{node.name}: {exited}")
            results[node.name] = exited
        return results

    try:
        # 1. WP17 group expansion and WP02 task capability.
        submit("groups", "groups")
        only_extract = start("node-x", "--allow-task", "g_extract")
        nested = start("node-etl", "--allow-group", "etl", "--exclude-task", "g_clean")
        union = start("node-union", "--allow-group", "ingest", "--allow-group", "shape")
        expected = {
            "g_extract": {only_extract: set(), nested: set(), union: set()},
            "g_load": {only_extract: {"outside_allow_list"}, nested: set(), union: set()},
            "g_clean": {only_extract: {"outside_allow_list"},
                        nested: {"explicitly_excluded"}, union: set()},
        }
        for task, verdicts in expected.items():
            workers = by_worker(explain("groups", task))
            for node, reasons in verdicts.items():
                entry = workers[node.incarnation]
                require(codes(entry) == reasons and entry["eligible"] == (not reasons),
                        f"{task} on {node.name}: {entry['reasons']}")
        report = wait_for("the groups run", lambda: settled("groups"))
        require(report["state"] == "succeeded" and report["tasks"]["g_clean"]["value"] == 3,
                f"groups run: {report}")
        require(ran("g_clean") == [union.home], f"g_clean ran on {ran('g_clean')}")
        require(only_extract.home not in ran("g_load"), "node-x claimed load")
        stop(only_extract, nested, union)
        print("groups: nested expansion, allowed-group union and task exclusion decide claims; "
              "an extract-only worker never claimed load")

        # 2. WP12 hard pin: the task waits for its pinned worker.
        free = start("node-free")
        pin = start("node-pin")
        submit("pin", "pinned")
        report = wait_for("the pinned run", lambda: settled("pinned"))
        require(report["state"] == "succeeded", f"pinned: {report}")
        require(ran("p_audit") == [pin.home], f"p_audit ran on {ran('p_audit')}")
        run_flow("workers", "drain", pin.incarnation)
        code, exited = pin.exit()
        require(code == 0 and exited["exit"] == "drained", f"node-pin drain: {exited}")
        submit("pin", "pin-waits")
        time.sleep(3)
        require(inspect("pin-waits")["tasks"]["p_audit"]["state"] == "ready", "p_audit waits")
        waiting = explain("pin-waits", "p_audit")
        workers = by_worker(waiting)
        # The drained pin exited: it is no candidate, and is named.
        require(waiting["admitting_workers"] == 0
                and codes(workers[free.incarnation]) == {"worker_not_routed"}
                and pin.incarnation not in workers
                and {w["incarnation"]: w["reason"] for w in waiting["ignored_workers"]}
                .get(pin.incarnation) == "exited",
                f"pinned explanation: {waiting}")
        pin2 = start("node-pin")
        report = wait_for("the pinned run after the new incarnation",
                          lambda: settled("pin-waits"))
        require(report["state"] == "succeeded", f"pin-waits: {report}")
        rows = attempts("pin-waits")
        require([(t, w) for t, _, w, _, _ in rows] == [("p_audit", pin2.incarnation)],
                f"pin-waits attempts: {rows}")
        stop(free, pin2)
        print("pin: the pinned task waited while its worker drained (an unrestricted worker "
              "stayed idle) and ran on the pinned worker's new incarnation")

        # 3. WP03 soft preference with fallback inside the eligible set.
        warm = start("node-warm", "--pool", "etl", "--pool", "warm")
        cold = start("node-cold", "--pool", "etl")
        other = start("node-other", "--pool", "other")
        submit("prefer", "preferred")
        report = wait_for("the preferred run", lambda: settled("preferred"))
        require(report["state"] == "succeeded", f"preferred: {report}")
        rows = attempts("preferred")
        require({w for _, _, w, _, _ in rows} == {warm.incarnation},
                f"the preferred worker ran every task: {rows}")
        run_flow("workers", "drain", warm.incarnation)
        warm.exit()
        submitted = time.monotonic()
        submit("prefer", "fallback")
        time.sleep(1.5)
        require(inspect("fallback")["tasks"]["s_first"]["state"] == "ready", "s_first waits")
        waiting = by_worker(explain("fallback", "s_first"))
        refusal = waiting[cold.incarnation]["verdict"]["refusal"]
        require(refusal["code"] == "not_preferred" and refusal["fallback_at_ms"] > 0
                and waiting[cold.incarnation]["preference"]
                == {"preferred": False, "fallback_after_ms": FALLBACK_MS},
                f"cold before the fallback: {waiting[cold.incarnation]}")
        require(codes(waiting[other.incarnation]) == {"pool_not_routed"},
                f"other: {waiting[other.incarnation]}")
        report = wait_for("the fallback run", lambda: settled("fallback"))
        waited = time.monotonic() - submitted
        require(report["state"] == "succeeded", f"fallback: {report}")
        rows = attempts("fallback")
        require({w for _, _, w, _, _ in rows} == {cold.incarnation},
                f"the fallback stayed inside the eligible set: {rows}")
        # Each task waited for its own fallback after it became ready.
        require(waited >= 2 * FALLBACK_MS / 1000 - 1, f"fallback after {waited:.1f}s")
        stop(cold, other)
        print(f"preference: node-warm took both tasks; drained, node-cold took them after "
              f"the fallback ({waited:.1f}s for two), node-other never")

        # 4. WP08 ordered reassignment of a chain's group mid-run.
        m1 = start("node-m1", "--pool", "m1")
        m2 = start("node-m2", "--pool", "m2")
        submit("chain", "moved")
        wait_for("o_b on node-m1", lambda: ran("o_b-started") == [m1.home])
        moved = publish("pa", "m2")
        report = wait_for("the moved run", lambda: settled("moved"))
        require(report["state"] == "succeeded" and report["tasks"]["o_c"]["value"] == 20,
                f"moved: {report}")
        rows = {t: (e, w, record) for t, e, w, _, record in attempts("moved")}
        require(rows["o_b"][:2] == (1, m1.incarnation)
                and rows["o_b"][2]["policy"]["generation"] == first,
                f"o_b completed on its original fence: {rows['o_b']}")
        require(rows["o_c"][:2] == (1, m2.incarnation)
                and rows["o_c"][2]["policy"]["generation"] == moved,
                f"o_c on the new pool: {rows['o_c']}")
        stop(m1, m2)
        print(f"reassignment: o_b finished on node-m1 under generation {first}; o_c ran on "
              f"node-m2 under generation {moved} with the accepted predecessor value")

        # 5. P36: policy generations race the claims of a fan-out.
        pa = start("node-pa", "--pool", "pa", "--slots", "3")
        pb = start("node-pb", "--pool", "pb", "--slots", "3")
        pools = {pa.incarnation: "pa", pb.incarnation: "pb"}
        racing = threading.Event()
        failures = []

        def flip():
            pool = "pa"
            try:
                while not racing.is_set():
                    pool = "pb" if pool == "pa" else "pa"
                    publish(pool, "m2")
            except AssertionError as error:
                failures.append(error)

        flipper = threading.Thread(target=flip, daemon=True)
        submit("race", "race")
        flipper.start()
        try:
            report = wait_for("the race run", lambda: settled("race"))
        finally:
            racing.set()
            flipper.join()
        require(not failures, f"publication failed: {failures}")
        require(report["state"] == "succeeded", f"race: {report}")
        rows = attempts("race")
        require(len(rows) == 24, f"race attempts: {len(rows)}")
        used = set()
        for task, epoch, worker, _, record in rows:
            generation = record["policy"]["generation"]
            used.add(generation)
            require(generations[generation][0] == pools[worker],
                    f"{task} went to {pools[worker]} under generation {generation}, "
                    f"which routes it to {generations[generation][0]}")
        require(len(used) >= 2, f"the race used one generation only: {sorted(used)}")
        stop(pa, pb)
        print(f"race: {len(generations)} generations published while 24 tasks were claimed; "
              f"admissions under {len(used)} generations, each routed by its own")

        # 6. Cancellation, drain and holds on deployment workers.
        c = start("node-c")
        submit("cancel", "cancelled")
        wait_for("c_slow to start", lambda: ran("c_slow-started"))
        cancelled = run_flow("deploy", "cancel", "--run-id", "cancelled")
        require(cancelled["found"] and cancelled["run"] == "cancelled", f"cancel: {cancelled}")
        require(cancelled["tasks"] == {"c_after": "cancelled_before_dispatch",
                                       "c_slow": "held_for_recovery"}, f"cancel: {cancelled}")
        # The running body is stopped at its next renewal.
        body = int(next(marks.glob("c_slow-started.*")).name.rsplit(".", 1)[1])
        wait_for("the cancelled body to stop", lambda: not Path(f"/proc/{body}").exists())
        report = wait_for("the cancelled run", lambda: settled("cancelled"))
        require(report["state"] == "blocked", f"cancelled run: {report}")
        require(not ran("c_slow") and not ran("c_after"),
                "a cancelled body finished or its successor started")
        run_flow("deploy", "cancel", "--run-id", "nonesuch", code=1)
        # Its effects are unknown: an operator abandons the hold.
        held = [h for h in run_flow("recovery", "list")["holds"] if h["run"] == "cancelled"]
        require(len(held) == 1 and held[0]["task"] == "c_slow", f"holds: {held}")
        run_flow("recovery", "resolve", "--run", "cancelled", "--task", "c_slow",
                 "--epoch", str(held[0]["epoch"]), "--action", "abandon", "--actor", "operator",
                 "--explanation", "the cancelled body was stopped before it wrote anything")
        report = wait_for("the abandoned run", lambda: settled("cancelled"))
        require(report["state"] == "cancelled", f"abandoned run: {report}")
        print(f"cancel: {cancelled['tasks']}; the body stopped; abandoning the hold "
              f"cancelled the run")
        stop(c)

        h = start("node-h")
        submit("hold", "held")
        wait_for("h_body on node-h", lambda: ran("h_body-started") == [h.home])
        # A drained worker admits nothing, though h_after becomes ready later.
        g = start("node-g")
        drained = run_flow("workers", "drain", g.incarnation)
        require(drained["found"], f"drain: {drained}")
        code, exited = g.exit()
        require(code == 0 and exited["exit"] == "drained" and exited["claimed"] == 0,
                f"a drained worker admitted work: {exited}")
        h.kill()
        # A live worker finds the expired lease and holds the task.
        g2 = start("node-g")
        held = wait_for("the hold", lambda: [
            hold for hold in run_flow("recovery", "list")["holds"] if hold["run"] == "held"
        ])
        require(len(held) == 1 and held[0]["task"] == "h_body", f"holds: {held}")
        view = run_flow("recovery", "inspect", "--run", "held", "--task", "h_body")
        require(view["found"] and view["decides_invocation"], f"inspect hold: {view}")
        require(inspect("held")["state"] == "blocked", "the held run is blocked")
        resolved = run_flow(
            "recovery", "resolve", "--run", "held", "--task", "h_body",
            "--epoch", str(held[0]["epoch"]), "--action", "authorise-repeat",
            "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
            "--explanation", "the killed worker's body wrote nothing outside the run",
        )
        require(not resolved["replayed"], f"resolve: {resolved}")
        report = wait_for("the resolved run", lambda: settled("held"))
        require(report["state"] == "succeeded" and report["tasks"]["h_after"]["value"] == 4,
                f"resolved run: {report}")
        rows = [(e, w, s) for t, e, w, s, _ in attempts("held") if t == "h_body"]
        # The authorised repeat is the only attempt after the lost one.
        require(len(rows) == 2 and rows[0][2] == "expired"
                and rows[1][1:] == (g2.incarnation, "succeeded"), f"held attempts: {rows}")
        stop(g2)
        print("holds: a killed worker's task was held, listed, inspected and repeated once "
              "on another worker through rflow recovery --backend; a drained worker "
              "admitted nothing")

        # 7. S07: a newer input does not reach a waiting retry. While i_use waits
        # for its retry, the source file is replaced and a newer run of the
        # same tasks accepts a different i_seed; the retry still gets 5.
        r = start("node-r")
        submit("pointer", "retried")
        wait_for("the first i_use attempt", lambda: ran("i_use-5") == [r.home])
        sources["pointer"].write_text(PRELUDE.format(marks=str(marks))
                                      + LATEST_POINTER.format(marks=str(marks)))
        submit("pointer", "latest")
        latest = wait_for("the latest run", lambda: settled("latest"))
        require(latest["state"] == "succeeded" and latest["tasks"]["i_use"]["value"] == 297,
                f"latest: {latest}")
        require(inspect("retried")["state"] == "active",
                "the retry was due before the newer input was accepted")
        pinned = wait_for("the retried run", lambda: settled("retried"))
        require(pinned["state"] == "succeeded" and pinned["tasks"]["i_use"]["value"] == 10,
                f"pinned: {pinned}")
        rows = [(e, s) for t, e, _, s, _ in attempts("retried") if t == "i_use"]
        require([e for e, _ in rows] == [1, 2] and rows[-1][1] == "succeeded",
                f"pinned i_use attempts: {rows}")
        require(len(ran("i_use-5")) == 2 and len(ran("i_use-99")) == 1,
                f"inputs seen: {sorted(p.name for p in marks.glob('i_use-*'))}")
        stop(r)
        print("pointer: the retry ran the original code on its original input (5) after "
              "the source was replaced and a newer run accepted 99")

        # 8. P37: a stale domain owner returns after a partition.
        proxy = FaultProxy(Path(env_var("RUSTFLOW_SHARED_FIXTURE")) / "socket/.s.PGSQL.5432")
        try:
            plain = url.split("@", 1)[0] + f"@127.0.0.1:{proxy.port}/rf_shared?sslmode=disable"
            write_profile(profiles / "proxied.json", backend="postgres", url=plain,
                          password_file=password, schema="rf_team", namespace="team")
            old = start("node-old", backend="proxied", tls="disable")
            new = start("node-new")
            assigned = run_flow("domains", "assign", "ledger", "--owner", old.incarnation)
            submit("domain", "partitioned")
            wait_for("d_post on the old owner", lambda: ran("d_post-started") == [old.home])
            proxy.mode = "refuse"
            proxy.cut()
            moved = run_flow("domains", "assign", "ledger", "--owner", new.incarnation)
            require(moved["generation"] == assigned["generation"] + 1, f"reassign: {moved}")
            report = wait_for("the partitioned run", lambda: settled("partitioned"))
            require(report["state"] == "succeeded" and report["tasks"]["d_next"]["value"] == 6
                    and report["tasks"]["d_post"]["attempts"] == 2, f"partitioned: {report}")
            before = inspect("partitioned")
            proxy.mode = "pass"
            time.sleep(6)
            require(inspect("partitioned") == before, "the returning owner changed the run")
            submit("domain", "after")
            report = wait_for("the run after the partition", lambda: settled("after"))
            require(report["state"] == "succeeded", f"after: {report}")
            rows = {(run, t, e): (w, record["domain"]) for run in ("partitioned", "after")
                    for t, e, w, _, record in attempts(run)}
            old_gen, new_gen = assigned["generation"], moved["generation"]
            first = ("partitioned", "d_post", 1)
            require(rows[first] == (old.incarnation, {"name": "ledger", "generation": old_gen}),
                    f"first attempt: {rows}")
            for key, (worker, domain) in rows.items():
                if key != first:
                    require(worker == new.incarnation and domain["generation"] == new_gen,
                            f"{key} admitted to {worker} under {domain}")
            # The settled task stops at guard 2; the domain guard still names the owner.
            refused = by_worker(explain("after", "d_post"))[old.incarnation]
            domain_guard = {g["guard"]: g["verdict"] for g in refused["guards"]}["6 owned domain"]
            require(domain_guard.get("refusal", {}).get("code") == "not_domain_owner",
                    f"old owner: {refused}")
            exited = stop(old, new)
            require(exited["node-old"]["lost"] + exited["node-old"]["rejected"] >= 1
                    and exited["node-old"]["succeeded"] == 0,
                    f"the stale owner's completion was not refused: {exited['node-old']}")
            print(f"stale owner: refused after the partition (lost {exited['node-old']['lost']}, "
                  f"rejected {exited['node-old']['rejected']}); domain generation {new_gen} "
                  f"admitted every later task to node-new")
        finally:
            proxy.close()
            proxy.cut()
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
        with tempfile.TemporaryDirectory(prefix="rf-ctl-", dir="/tmp/opencode") as temp:
            journey(Path(temp).resolve(), wheel)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"FAIL installed shared deployment control: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed shared deployment control: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
