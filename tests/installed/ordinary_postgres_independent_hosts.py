"""R32-B on emulated independent hosts: join, host loss and late return.

Maintained selector: ``postgres-independent-hosts``. See
docs/development/independent-host-emulation.md.

Run as an unprivileged user under the shared deployment fixture with the
database host's address in the server certificate:

    RUSTFLOW_SHARED_FIXTURE_SAN=IP:10.77.0.10 tests/postgres_shared_deployment_fixture.sh \\
        python3 -B tests/installed/ordinary_postgres_independent_hosts.py WHEEL

The script bridges the fixture's loopback TLS port into a private lab
namespace and re-executes itself there (see ``isolated_hosts.py``).
PostgreSQL is reachable only through the declared database-host address,
over verified TLS end to end. Three worker hosts each install the exact
wheel into their own private filesystem and hold their own copy of one
``postgresql://`` profile, the fixture's root certificate and the password
file; operator commands run on node-b.

1. ``rflow deploy submit`` stores the run; node-a's ``rflow worker`` runs the
   seed and one branch. While its body is running, workers on node-b and
   node-c join the deployment and take the other branches. All three hold
   concurrent active attempts. Hosts cannot reach each other: there is no
   peer connection, and no process holds a run-wide lock.
2. node-a is lost (SIGKILL of every process on the host). node-c is paused
   (network partition and SIGSTOP of every process). node-b finishes its own
   branch, then recovers both lost ``retry_safe`` branches after their
   leases expire on the database clock and runs the join.
3. node-c returns late: its clocks are set back by the pause (CLOCK_MONOTONIC
   excludes suspended time and the wall clock is not yet corrected), so its
   own lease window still looks valid. The partition heals and its body
   returns; its renewal or completion is refused under the stale fence and
   its worker reports the attempt lost. Accepted outcomes and attempts stay
   node-b's.

``--rtt-ms`` adds that round-trip time on every worker host's link to the
database (netem, half in each direction) for the whole journey.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from time import monotonic, monotonic_ns, sleep
from urllib.parse import urlsplit

from isolated_hosts import in_lab, lab, postgres_bridge, reexec_in_lab
from local_preview import require
from shared_deployment_workers import admin_sql, env_var

BRANCHES = ("branch_a", "branch_b", "branch_c")
DAG = '''\
import socket
from pathlib import Path
from time import monotonic, sleep

from rflow.local import task


def mark(name, event):
    with Path(f"{name}.{socket.gethostname()}.effect").open("a", encoding="utf-8") as f:
        f.write(event + "\\n")


def body(name, value):
    mark(name, "start")
    # Held until the test releases it, never for a fixed time;
    # Path.cwd() raises once the test removed its directory.
    while not Path(name + ".release").exists():
        Path.cwd()
        sleep(0.02)
    mark(name, "return")
    return value


@task
def seed():
    mark("seed", "return")
    return 1


@task(inputs={"v": "seed"}, loss_policy="retry_safe")
def branch_a(v):
    return body("branch_a", 10 * v)


@task(inputs={"v": "seed"}, loss_policy="retry_safe")
def branch_b(v):
    return body("branch_b", 20 * v)


@task(inputs={"v": "seed"}, loss_policy="retry_safe")
def branch_c(v):
    return body("branch_c", 30 * v)


@task(inputs={"a": "branch_a", "b": "branch_b", "c": "branch_c"})
def join(a, b, c):
    mark("join", "return")
    return a + b + c
'''
VALUES = {"seed": 1, "branch_a": 10, "branch_b": 20, "branch_c": 30, "join": 60}


class Journey:
    def __init__(self, world, wheel, out, rtt_ms=0):
        self.world, self.out = world, out
        self.rtt_ms = rtt_ms
        self.procs = {}
        self.hosts = {}
        self.registered = {}
        for index, name in enumerate(("node-a", "node-b", "node-c")):
            self.hosts[name] = world.worker_host(name, index)
            # Half of the round trip on each direction of the host's link.
            self.hosts[name].delay(rtt_ms / 2)
        report = world.isolation_report()
        self.record("isolation", report)
        for name, host in self.hosts.items():
            require(report[name]["db_ssl_reply"] == "S", f"{name}: the database offers no TLS")
            host.install(wheel)
            host.write_profile(
                "team", env_var("RUSTFLOW_SHARED_FIXTURE") + "/root.crt",
                env_var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE"),
                schema="rf_team", namespace="team",
            )
            (host.dir / "work").mkdir()
            (host.dir / "work" / "dag.py").write_text(DAG, encoding="utf-8")

    def record(self, name, value):
        (self.out / f"{name}.json").write_text(json.dumps(value, indent=1, sort_keys=True) + "\n")

    def log(self, message):
        print(f"[{monotonic():.1f}] {message}", flush=True)
        with (self.out / "journey.log").open("a") as stream:
            stream.write(message + "\n")

    def operator(self, *args, code=0):
        """One installed `rflow` command on node-b, with its JSON reply."""
        host = self.hosts["node-b"]
        result = host.nsenter(["/run/host/venv/bin/rflow", *args, "--backend", "team"],
                              cwd="/run/host/work", env=host.profile_env(), capture=True,
                              check=False)
        require(code is None or result.returncode == code,
                f"flow {' '.join(args[:2])}: exit {result.returncode}: {result.stderr[-2000:]}")
        return json.loads(result.stdout) if result.stdout.strip() else None

    def worker(self, name, *, clock=False):
        host = self.hosts[name]
        env = host.profile_env(host.clock_env() if clock else None)
        files = [open(self.out / f"{name}.{suffix}", "w+") for suffix in ("stdout", "stderr")]
        self.procs[name] = (host.popen(
            ["/run/host/venv/bin/rflow", "worker", "--backend", "team", "--logical-id", name,
             "--slots", "1", "--lease-ms", "3000"],
            cwd="/run/host/work", env=env, stdout=files[0], stderr=files[1],
        ), files[0])
        self.registered[name] = self.event(name, "registered")
        require(self.registered[name]["deployment"]["tls"] == "verify-full",
                f"{name}: {self.registered[name]}")
        self.log(f"{name}: rflow worker {self.registered[name]['incarnation']}")

    def event(self, name, kind):
        """The worker's first `kind` event; no wall-clock deadline, bounded by the worker."""
        proc, stdout = self.procs[name]
        while True:
            ended = proc.poll() is not None
            stdout.flush()
            stdout.seek(0)
            for line in stdout.read().splitlines():
                try:
                    value = json.loads(line)
                except ValueError:
                    continue
                if isinstance(value, dict) and value.get("event") == kind:
                    return value
            require(not ended, f"{name}: no {kind} event: "
                    f"{(self.out / f'{name}.stderr').read_text()[-2000:]}")
            sleep(0.1)

    def effects(self, name):
        work = self.hosts[name].dir / "work"
        found = {}
        for path in work.glob("*.effect"):
            task, host, _ = path.name.split(".")
            require(host == name, f"{name}: foreign effect file {path.name}")
            found[task] = path.read_text().split()
        return found

    def wait(self, label, predicate, worker):
        """Wait with no wall-clock deadline, bounded by the worker that must act."""
        proc = self.procs[worker][0]
        while not (value := predicate()):
            if proc.poll() is not None and not (value := predicate()):
                state = self.operator("deploy", "inspect", "--run-id", "join", code=None)
                raise AssertionError(f"{worker} exited before {label}; the run: {state}")
            if value:
                break
            sleep(0.1)
        return value

    def started_branch(self, name, taken):
        effects = self.effects(name)
        started = [t for t in BRANCHES if t in effects and t not in taken]
        return started[0] if started else None

    def attempts(self):
        return admin_sql("SELECT task, epoch, worker_incarnation, state FROM rf_team.attempt "
                         "WHERE run = 'join' ORDER BY task, epoch")

    def acceptance(self):
        return admin_sql(
            "SELECT c.task, c.epoch, a.worker_incarnation, c.status FROM rf_team.acceptance c "
            "JOIN rf_team.attempt a ON a.id = c.attempt WHERE c.run = 'join' ORDER BY c.task")

    def run(self):
        require(self.operator("deploy", "init")["created"], "deploy init")
        submitted = self.operator("deploy", "submit", "dag.py", "--run-id", "join")
        require(submitted["state"] == "active", f"submit: {submitted}")
        owner = {}
        # 1. node-a runs the seed and a branch; node-b and node-c join.
        self.worker("node-a")
        owner["node-a"] = self.wait("node-a body", lambda: self.started_branch("node-a", ()),
                                    "node-a")
        self.worker("node-b")
        owner["node-b"] = self.wait(
            "node-b body", lambda: self.started_branch("node-b", owner.values()), "node-b")
        self.worker("node-c", clock=True)
        owner["node-c"] = self.wait(
            "node-c body", lambda: self.started_branch("node-c", owner.values()), "node-c")
        require(sorted(owner.values()) == sorted(BRANCHES), f"branches not spread: {owner}")
        require(self.hosts["node-c"].preloaded("flow-local", "rf-clock.so"),
                "node-c engine does not use the host clock shim")
        workers = {name: self.registered[name]["incarnation"] for name in self.hosts}
        active = self.attempts()
        self.record("joined-attempts", active)
        live = {task: worker for task, _, worker, state in active if state == "running"}
        require(live == {owner[name]: workers[name] for name in owner},
                f"three hosts must hold concurrent attempts: {active}")
        require(self.effects("node-a").get("seed") == ["return"], "seed did not run on node-a")
        self.log(f"joined: {owner}; workers {workers}")

        # 2. Lose node-a; pause node-c behind a partition.
        lost, late = owner["node-a"], owner["node-c"]
        self.hosts["node-a"].kill()
        self.log(f"node-a killed while running {lost}")
        self.hosts["node-c"].partition()
        frozen = self.hosts["node-c"].freeze()
        paused_at = monotonic_ns()
        require(frozen, "node-c had no processes to pause")
        self.log(f"node-c partitioned and paused ({len(frozen)} processes) while running {late}")
        work_b = self.hosts["node-b"].dir / "work"
        for branch in (lost, late, owner["node-b"]):
            (work_b / f"{branch}.release").touch()
        report = self.wait("node-b completion", lambda: (
            lambda r: r if r["state"] != "active" else None)(
                self.operator("deploy", "inspect", "--run-id", "join")), "node-b")
        require(report["state"] == "succeeded", f"the run did not complete: {report}")
        for task, value in VALUES.items():
            require(report["tasks"][task]["state"] == "succeeded"
                    and report["tasks"][task]["value"] == value,
                    f"{task}: unexpected report row {report['tasks'][task]}")
        settled = self.acceptance()
        accepted = {task: worker for task, _, worker, _ in settled}
        for task in (lost, late, owner["node-b"], "join"):
            require(accepted[task] == workers["node-b"], f"{task} not accepted from node-b")
        require(accepted["seed"] == workers["node-a"], "seed not accepted from node-a")
        effects_b = self.effects("node-b")
        for task in (lost, late, owner["node-b"]):
            require(effects_b.get(task) == ["start", "return"], f"node-b did not run {task} once")
        require(effects_b.get("join") == ["return"], "join did not run on node-b")
        attempts = self.attempts()
        self.record("takeover-attempts", attempts)
        self.record("takeover-acceptance", settled)
        for task in (lost, late):
            rows = [row for row in attempts if row[0] == task]
            original = workers["node-a"] if task == lost else workers["node-c"]
            require(len(rows) == 2 and rows[0][2] == original and rows[0][3] != "succeeded"
                    and rows[1][2] == workers["node-b"] and rows[1][3] == "succeeded",
                    f"{task}: unexpected takeover attempts {rows}")
        self.log(f"node-b recovered {lost} and {late} and completed the run")

        # 3. node-c returns late with clocks that did not advance while paused.
        before = self.operator("deploy", "inspect", "--run-id", "join")
        host_c = self.hosts["node-c"]
        paused_ns = monotonic_ns() - paused_at
        host_c.set_clock(-paused_ns, -paused_ns)
        (host_c.dir / "work" / f"{late}.release").touch()
        host_c.heal()
        host_c.thaw()
        self.log(f"node-c resumed after {paused_ns / 1e9:.1f}s with clocks set back by the pause")
        self.wait("node-c body return",
                  lambda: self.effects("node-c").get(late) == ["start", "return"], "node-c")
        sleep(5)
        self.operator("workers", "drain", workers["node-c"])
        exited = self.event("node-c", "exited")
        self.record("late-return", exited)
        self.log(f"node-c exited: {exited}")
        require(exited["lost"] == 1 and exited["succeeded"] == 0,
                f"node-c's late outcome was not refused: {exited}")
        require(self.acceptance() == settled, "late return changed accepted outcomes")
        after = self.attempts()
        self.record("final-attempts", after)
        require(after == attempts, "late return changed attempts")
        require(self.operator("deploy", "inspect", "--run-id", "join") == before,
                "late return changed the run")
        self.operator("workers", "drain", workers["node-b"])
        self.event("node-b", "exited")
        return {"owner": owner, "workers": workers, "late_exit": exited,
                "paused_s": paused_ns / 1e9}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--out", type=Path, help="directory for retained journey evidence")
    parser.add_argument("--rtt-ms", type=int, default=0,
                        help="added worker-to-database round-trip time (netem on each worker link)")
    options = parser.parse_args()
    if not in_lab():
        bridge = Path(tempfile.mkdtemp(prefix="rf-ih-bridge-", dir=os.environ.get("TMPDIR", "/tmp")))
        postgres_bridge(bridge, urlsplit(env_var("RUSTFLOW_TEST_POSTGRES_TLS_URL")).port)
        os.environ["RF_IH_BRIDGE"] = str(bridge)
    reexec_in_lab()

    wheel = options.wheel.resolve(strict=True)
    bridge = Path(os.environ["RF_IH_BRIDGE"])
    root = Path(tempfile.mkdtemp(prefix="rf-ih-", dir=os.environ.get("TMPDIR", "/tmp")))
    out = (options.out or root / "out").resolve()
    out.mkdir(parents=True, exist_ok=True)
    try:
        with lab(root) as world:
            world.database_host(bridge)
            journey = Journey(world, wheel, out, options.rtt_ms)
            result = journey.run()
            result.update({
                "wheel": wheel.name,
                "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
                "postgres_server_version_num": admin_sql("SHOW server_version_num")[0][0],
                "added_rtt_ms": options.rtt_ms,
            })
            journey.record("result", result)
            print(json.dumps(result, indent=1), flush=True)
            print("R32-B independent-host join, host loss and late return passed", flush=True)
    finally:
        shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(bridge, ignore_errors=True)


if __name__ == "__main__":
    main()
