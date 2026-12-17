"""R32-B on emulated independent hosts: join, host loss and late return.

Maintained selector: ``postgres-independent-hosts``. See
docs/development/independent-host-emulation.md.

Run as an unprivileged user; the script re-executes itself in a private lab
namespace (see ``isolated_hosts.py``). One disposable PostgreSQL 16.4 server is
reachable only through the declared database-host address. Three worker hosts
each install the exact wheel into their own private filesystem and use the
same backend profile (one DSN naming the host-local relay socket):

1. node-a starts ``flow run`` with one worker. While its body is running,
   node-b and node-c join the same run with ``flow resume`` (one worker each).
   All three hold concurrent active attempts on independent branches. Hosts
   cannot reach each other: there is no peer connection, and no process holds
   a run-wide lock.
2. node-a is lost (SIGKILL of every process on the host). node-c is paused
   (network partition and SIGSTOP of every process). node-b finishes its own
   branch, then reclaims both lost ``retry_safe`` branches after their leases
   expire, runs the join and reports the completed run.
3. node-c returns late: its clocks are set back by the pause (CLOCK_MONOTONIC
   excludes suspended time and the wall clock is not yet corrected), so its
   own lease window still looks valid. The partition heals, its body returns
   and its engine attempts native completion, which PostgreSQL refuses. The
   accepted outcome, attempts and report stay node-b's.

``--rtt-ms`` adds that round-trip time on every worker host's link to the
database (netem, half in each direction) for the whole journey.
"""

import argparse
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import tempfile
from pathlib import Path
from time import monotonic, monotonic_ns, sleep

from isolated_hosts import lab, reexec_in_lab
from local_preview import require

DB = "join_run"
BRANCHES = ("branch_a", "branch_b", "branch_c")
DAG = '''\
import socket
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def mark(name, event):
    with Path(f"{name}.{socket.gethostname()}.effect").open("a", encoding="utf-8") as f:
        f.write(event + "\\n")


def body(name, value):
    mark(name, "start")
    until = monotonic() + 900
    while not Path(name + ".release").exists():
        if monotonic() >= until:
            raise RuntimeError("barrier not released")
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
    def __init__(self, pg, world, wheel, out, rtt_ms=0):
        self.pg, self.world, self.out = pg, world, out
        self.rtt_ms = rtt_ms
        self.procs = {}
        self.hosts = {}
        self.expected_exit = set()
        for index, name in enumerate(("node-a", "node-b", "node-c")):
            self.hosts[name] = world.worker_host(name, index)
            # Half of the round trip on each direction of the host's link.
            self.hosts[name].delay(rtt_ms / 2)
        self.record("isolation", world.isolation_report())
        for host in self.hosts.values():
            host.install(wheel)
            (host.dir / "work").mkdir()
            (host.dir / "work" / "dag.py").write_text(DAG, encoding="utf-8")

    def record(self, name, value):
        (self.out / f"{name}.json").write_text(json.dumps(value, indent=1, sort_keys=True) + "\n")

    def log(self, message):
        print(f"[{monotonic():.1f}] {message}", flush=True)
        with (self.out / "journey.log").open("a") as stream:
            stream.write(message + "\n")

    def flow(self, name, verb, *, clock=False):
        host = self.hosts[name]
        env = host.flow_env(DB, self.pg.secret, host.clock_env() if clock else None)
        files = [open(self.out / f"{name}.{suffix}", "w") for suffix in ("stdout", "stderr")]
        self.procs[name] = host.popen(
            ["/run/host/venv/bin/flow", verb, "dag.py", "--postgres", "--workers", "1"],
            cwd="/run/host/work", env=env, stdout=files[0], stderr=files[1],
        )
        self.log(f"{name}: flow {verb} --postgres --workers 1")

    def effects(self, name):
        work = self.hosts[name].dir / "work"
        found = {}
        for path in work.glob("*.effect"):
            task, host, _ = path.name.split(".")
            require(host == name, f"{name}: foreign effect file {path.name}")
            found[task] = path.read_text().split()
        return found

    def wait(self, label, predicate, timeout):
        until = monotonic() + timeout
        while not (value := predicate()):
            for name, proc in self.procs.items():
                if proc.poll() is not None and name not in self.expected_exit:
                    raise AssertionError(f"{label}: {name} exited early ({proc.returncode}): "
                                         f"{(self.out / f'{name}.stderr').read_text()[-2000:]}")
            require(monotonic() < until, f"timed out waiting for {label}")
            sleep(0.1)
        return value

    def started_branch(self, name, taken):
        effects = self.effects(name)
        started = [t for t in BRANCHES if t in effects and t not in taken]
        return started[0] if started else None

    def sql(self, statement):
        return self.pg.sql(DB, statement)

    def attempts(self):
        rows = self.sql("SELECT task, epoch, worker, state FROM flow_native_v1.attempt ORDER BY task, epoch")
        return [line.split("|") for line in rows.splitlines()]

    def acceptance(self):
        rows = self.sql(
            "SELECT a.task, t.epoch, t.worker, a.succeeded, a.outcome FROM flow_native_v1.acceptance a "
            "JOIN flow_native_v1.attempt t ON t.id = a.attempt ORDER BY a.task")
        return [line.split("|") for line in rows.splitlines()]

    def report(self, name):
        proc = self.procs[name]
        stdout = (self.out / f"{name}.stdout").read_text()
        return proc.returncode, stdout, (self.out / f"{name}.stderr").read_text()

    def run(self):
        owner = {}
        # 1. node-a starts the run; node-b and node-c join while it works.
        self.flow("node-a", "run")
        owner["node-a"] = self.wait("node-a body", lambda: self.started_branch("node-a", ()), 90)
        self.flow("node-b", "resume")
        owner["node-b"] = self.wait(
            "node-b body", lambda: self.started_branch("node-b", owner.values()), 90)
        self.flow("node-c", "resume", clock=True)
        owner["node-c"] = self.wait(
            "node-c body", lambda: self.started_branch("node-c", owner.values()), 90)
        require(sorted(owner.values()) == sorted(BRANCHES), f"branches not spread: {owner}")
        require(self.hosts["node-c"].preloaded("flow-local", "rf-clock.so"),
                "node-c engine does not use the host clock shim")
        active = self.attempts()
        self.record("joined-attempts", active)
        live = {row[0]: row[2] for row in active if row[3] == "active"}
        require(set(live) == set(BRANCHES) and len(set(live.values())) == 3,
                f"three hosts must hold concurrent attempts: {active}")
        workers = {name: live[branch] for name, branch in owner.items()}
        require(self.effects("node-a").get("seed") == ["return"], "seed did not run on node-a")
        self.log(f"joined: {owner}; workers {workers}")

        # 2. Lose node-a; pause node-c behind a partition.
        lost, late = owner["node-a"], owner["node-c"]
        self.expected_exit = {"node-a", "node-b", "node-c"}
        self.hosts["node-a"].kill()
        self.log(f"node-a killed while running {lost}")
        self.hosts["node-c"].partition()
        frozen = self.hosts["node-c"].freeze()
        paused_at = monotonic_ns()
        require(frozen, "node-c had no processes to pause")
        self.log(f"node-c partitioned and paused ({len(frozen)} processes) while running {late}")
        work_b = self.hosts["node-b"].dir / "work"
        for branch in (lost, late):
            (work_b / f"{branch}.release").touch()
        (work_b / f"{owner['node-b']}.release").touch()
        self.wait("node-b completion", lambda: self.procs["node-b"].poll() is not None, 240)
        code, stdout, stderr = self.report("node-b")
        require(code == 0, f"node-b did not complete the run: {code} {stderr}")
        tasks = json.loads(stdout)["tasks"]
        for task, value in VALUES.items():
            require(tasks[task]["status"] == "succeeded" and tasks[task]["value"] == value,
                    f"{task}: unexpected report row {tasks[task]}")
        for task in (lost, late, owner["node-b"], "join"):
            require(tasks[task]["worker"] == workers["node-b"], f"{task} not accepted from node-b")
        require(tasks["seed"]["worker"] == workers["node-a"], "seed not accepted from node-a")
        effects_b = self.effects("node-b")
        for task in (lost, late, owner["node-b"]):
            require(effects_b.get(task) == ["start", "return"], f"node-b did not run {task} once")
        require(effects_b.get("join") == ["return"], "join did not run on node-b")
        settled = self.acceptance()
        attempts = self.attempts()
        self.record("takeover-attempts", attempts)
        self.record("takeover-acceptance", settled)
        for task in (lost, late):
            rows = [row for row in attempts if row[0] == task]
            original = workers["node-a"] if task == lost else workers["node-c"]
            require(len(rows) == 2 and rows[0][2] == original and rows[0][3] != "complete"
                    and rows[1][2] == workers["node-b"] and rows[1][3] == "complete",
                    f"{task}: unexpected takeover attempts {rows}")
        self.log(f"node-b reclaimed {lost} and {late} and completed the run")

        # 3. node-c returns late with clocks that did not advance while paused.
        self.sql("ALTER SYSTEM SET log_statement = 'all'")
        self.sql("SELECT pg_reload_conf()")
        mark = f"rf-late-return-{secrets.token_hex(4)}"
        self.sql(f"SELECT '{mark}'")
        host_c = self.hosts["node-c"]
        paused_ns = monotonic_ns() - paused_at
        host_c.set_clock(-paused_ns, -paused_ns)
        (host_c.dir / "work" / f"{late}.release").touch()
        host_c.heal()
        host_c.thaw()
        self.log(f"node-c resumed after {paused_ns / 1e9:.1f}s with clocks set back by the pause")
        self.wait("node-c exit", lambda: self.procs["node-c"].poll() is not None, 120)
        code, stdout, stderr = self.report("node-c")
        self.record("late-return", {"exit": code, "stdout": stdout, "stderr": stderr})
        self.log(f"node-c exited {code}: {stdout.strip()[:400]} {stderr.strip()[:400]}")
        require(self.effects("node-c").get(late) == ["start", "return"], "node-c body did not return late")
        require(stderr.strip().splitlines()[-1] == "flow-local: local worker completion refused by the native fence",
                f"node-c late completion was not refused by the native fence: {stderr}")
        require(self.acceptance() == settled, "late return changed accepted outcomes")
        after = self.attempts()
        self.record("final-attempts", after)
        require(after == attempts, "late return changed attempts")
        logs = subprocess.run([*self.pg.docker, "logs", self.pg.name], capture_output=True,
                              text=True, timeout=30, check=True).stderr
        late_log = logs[logs.index(mark):]
        (self.out / "postgres-late-return.log").write_text(late_log)
        # Only node-c is connected now. Its completion reached PostgreSQL as a
        # write transaction on the late invocation and was rolled back.
        sessions = {}
        for pid, text in re.findall(r"UTC \[(\d+)\] (?:LOG|DETAIL):  (.*)", late_log):
            sessions.setdefault(pid, []).append(text)
        refused = [
            pid for pid, lines in sessions.items()
            if any("START TRANSACTION ISOLATION LEVEL READ COMMITTED" in line for line in lines)
            and any(f"$3 = '{late}'" in line for line in lines)
            and "statement: ROLLBACK" in lines and "statement: COMMIT" not in lines
        ]
        require(refused, "no refused late completion transaction reached PostgreSQL")
        self.sql("ALTER SYSTEM RESET log_statement")
        self.sql("SELECT pg_reload_conf()")
        return {"refused_backend_pids": refused, "owner": owner, "workers": workers, "late_exit": code, "late_report": stdout,
                "late_stderr": stderr, "paused_s": paused_ns / 1e9}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--out", type=Path, help="directory for retained journey evidence")
    parser.add_argument("--rtt-ms", type=int, default=0,
                        help="added worker-to-database round-trip time (netem on each worker link)")
    options = parser.parse_args()
    reexec_in_lab()
    from postgres_preview import Journey as Postgres

    wheel = options.wheel.resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix="rf-ih-", dir=os.environ.get("TMPDIR", "/tmp")))
    out = (options.out or root / "out").resolve()
    out.mkdir(parents=True, exist_ok=True)
    docker = Path(shutil.which("docker")).resolve()
    pg = Postgres(root / f"pg{secrets.token_hex(4)}", docker)
    pg.root.mkdir()
    try:
        with pg.server(options.image) as version, lab(root) as world:
            world.database_host(pg.socket)
            pg.sql("postgres", f"CREATE DATABASE {DB}")
            if os.environ.get("RF_IH_DEBUG"):
                for setting in ("log_statement = 'all'", "log_connections = on", "log_disconnections = on"):
                    pg.sql("postgres", f"ALTER SYSTEM SET {setting}")
                pg.sql("postgres", "SELECT pg_reload_conf()")
            journey = Journey(pg, world, wheel, out, options.rtt_ms)
            try:
                result = journey.run()
            finally:
                logs = subprocess.run([*pg.docker, "logs", pg.name], capture_output=True,
                                      text=True, timeout=30, check=False)
                (out / "postgres.log").write_text(logs.stdout + logs.stderr)
            result.update({
                "wheel": wheel.name,
                "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
                "postgres_server_version_num": version,
                "added_rtt_ms": options.rtt_ms,
            })
            journey.record("result", result)
            print(json.dumps(result, indent=1), flush=True)
            print("R32-B independent-host join, host loss and late return passed", flush=True)
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
