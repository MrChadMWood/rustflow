"""Workers on separate nodes join one deployment over TCP with verified TLS.

Run under ``tests/postgres_shared_deployment_fixture.sh`` (a disposable
PostgreSQL 16.4 that accepts only hostssl + SCRAM):

    tests/postgres_shared_deployment_fixture.sh \\
        python3 -B tests/installed/shared_deployment_workers.py WHEEL

From a fresh venv with the wheel installed, through the installed ``rflow``:

- ``rflow deploy init`` creates two deployments, one per schema, in one
  database; a second init of a schema is refused; insecure profiles are
  refused before any connection;
- two ``rflow worker`` processes, each in its own working directory, join one
  deployment with their measured capability; the first is killed (SIGKILL)
  mid-task and the run completes on the other, which recovers the
  retry-safe task once the lease ends on the database clock;
- a worker that is stopped (SIGSTOP) past its lease and continued later is
  fenced: its late completion or renewal is refused and changes nothing;
- ``rflow workers drain`` and ``rflow worker --replace`` drain a worker: it
  finishes what it holds, admits nothing new and exits ``drained``; SIGTERM
  does the same;
- a worker that reaches the database over plain TCP through the R32-F fault
  proxy (``ordinary_postgres_remote_destination.Proxy``; it parses plaintext
  protocol, so this lane is not TLS) loses the COMMIT reply of a completion and decides it by
  commit identity on a new session without running the task again; while the
  database is unreachable it publishes nothing and resumes once it is back.
"""

import argparse
import json
import os
import queue
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from local_preview import ROOT, require
from ordinary_postgres_remote_destination import Proxy, _exact

SOURCE = """\
import os
import time
from pathlib import Path
from rflow.local import task



def mark(name):
    (Path({marks!r}) / f"{{name}}.{{os.getpid()}}").write_text(os.getcwd())


@task(loss_policy="retry_safe")
def slow():
    mark("slow-started")
    time.sleep(6)
    mark("slow-finished")
    return 1


@task(inputs={{"x": "slow"}})
def tail(x):
    return x + 1


@task()
def fast_a():
    return 10


@task()
def fast_b():
    return 20
"""


class FaultProxy(Proxy):
    """The R32-F proxy, with faults armed on live sessions: ``drop_next``
    cuts the session after the COMMIT reply of the next transaction that
    accepts an outcome (inserts an acceptance row: the commit is durable, the
    worker never hears it); ``cut`` ends every session, and ``mode =
    "refuse"`` closes new ones (the database is unreachable).

    Only a completion is chosen: a lost renewal is decided by renewing
    again and would leave the completion's lookup unexercised."""

    def __init__(self, target):
        self.sockets = []
        self.drop_next = threading.Event()
        super().__init__(target)

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            with self.lock:
                self.connections += 1
                mode = self.mode
            if mode == "refuse":
                client.close()
                continue
            # Replies are forwarded one protocol message per write: without
            # TCP_NODELAY, Nagle and delayed ACKs add ~40 ms to every round
            # trip (a reconnect's statement preparation then takes seconds).
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.connect(self.target)
            with self.lock:
                self.sockets += [client, server]
            # Per session, in order: whether each COMMIT sent ends a
            # transaction that accepted an outcome.
            commits = queue.SimpleQueue()
            threading.Thread(target=self._requests, args=(client, server, commits),
                             daemon=True).start()
            threading.Thread(target=self._replies, args=(client, server, commits),
                             daemon=True).start()

    def _requests(self, client, server, commits):
        statements, accepting = {}, False
        try:
            size = int.from_bytes(_exact(client, 4), "big")
            server.sendall(size.to_bytes(4, "big") + _exact(client, size - 4))
            while True:
                header = _exact(client, 5)
                body = _exact(client, int.from_bytes(header[1:], "big") - 4)
                kind = header[:1]
                if kind == b"P":  # Parse: statement name, then its text
                    name, sql = body.split(b"\0", 2)[:2]
                    statements[name] = sql
                elif kind == b"B":  # Bind: portal name, then statement name
                    name = body.split(b"\0", 2)[1]
                    accepting |= b".acceptance (" in statements.get(name, b"") \
                        and statements[name].lstrip().startswith(b"INSERT")
                elif kind == b"Q" and body in (b"COMMIT\0", b"ROLLBACK\0"):
                    if body == b"COMMIT\0":
                        commits.put(accepting)
                    accepting = False
                server.sendall(header + body)
        except (EOFError, OSError):
            pass
        finally:
            self._close(client, server)

    def _replies(self, client, server, commits):
        try:
            while True:
                header = _exact(server, 5)
                body = _exact(server, int.from_bytes(header[1:], "big") - 4)
                if header[:1] == b"C" and body == b"COMMIT\0":
                    with self.lock:
                        self.commits += 1
                    if commits.get() and self.drop_next.is_set():
                        self.drop_next.clear()
                        with self.lock:
                            self.dropped += 1
                        break
                client.sendall(header + body)
        except (EOFError, OSError):
            pass
        finally:
            self._close(client, server)

    @staticmethod
    def _close(*ends):
        for end in ends:
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cut(self):
        with self.lock:
            ends, self.sockets = self.sockets, []
        self._close(*ends)


def env_var(name):
    value = os.environ.get(name)
    require(value, f"{name} is required (run under the shared deployment fixture)")
    return value


class Node:
    """One `rflow worker` process in its own working directory."""

    # Every worker this test started: what bounds a wait that names none.
    started = []

    def __init__(self, flow, env, cwd, name, *extra, backend="team", tls="verify-full"):
        cwd.mkdir()
        self.name = name
        self.output = (cwd / "worker.out").open("w+b")
        self.process = subprocess.Popen(
            [flow, "worker", "--backend", backend, "--logical-id", name, "--lease-ms", "3000",
             *extra],
            cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=self.output,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
        Node.started.append(self)
        self.registered = self.wait_event("registered")
        self.native = self.registered["pid"]
        self.incarnation = self.registered["incarnation"]
        require(self.registered["logical_id"] == name, f"{name}: logical id")
        capability = self.registered["capability"]
        require(
            capability["os"] == "linux" and capability["cpus"] >= 1
            and capability["python"] and capability["queues"] == [],
            f"{name}: measured capability {capability}",
        )
        require(
            self.registered["deployment"]["tls"] == tls
            and self.registered["deployment"]["schema"] == "rf_team",
            f"{name}: deployment {self.registered['deployment']}",
        )

    def events(self):
        self.output.flush()
        self.output.seek(0)
        found = []
        for line in self.output.read().decode("utf-8", errors="replace").splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if isinstance(value, dict) and "event" in value:
                found.append(value)
        return found

    def wait_event(self, kind):
        """The worker's first `kind` event; no wall-clock deadline, bounded by the worker."""
        while True:
            ended = self.process.poll() is not None
            for event in self.events():
                if event["event"] == kind:
                    return event
            if ended:
                break
            time.sleep(0.1)
        self.output.seek(0)
        raise AssertionError(
            f"{self.name}: no {kind} event; output: {self.output.read()[-2000:]!r}"
        )

    def exit(self):
        code = self.process.wait()  # bounded by the worker's own drain
        return code, self.wait_event("exited")

    def kill(self):
        for pid in (self.native, self.process.pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.process.wait()


def flow_json(flow, env, cwd, *args, code=0, error=None):
    result = subprocess.run(
        [flow, *args], cwd=cwd, env=env, capture_output=True, check=False,
    )
    stdout = result.stdout.decode("utf-8", errors="replace")
    stderr = result.stderr.decode("utf-8", errors="replace")
    require(
        result.returncode == code,
        f"flow {' '.join(args[:2])}: exit {result.returncode}, expected {code}\n{stdout}\n{stderr}",
    )
    if error is not None:
        require(error in stderr, f"flow {' '.join(args[:2])}: expected {error}: {stderr}")
    for secret in (Path(env_var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE")).read_text(),):
        require(secret not in stdout + stderr, "a password reached command output")
    return json.loads(stdout) if code == 0 and stdout.strip() else None


def wait_for(what, predicate, *nodes):
    """Wait with no wall-clock deadline.

    The wait is bounded by the workers that can make `predicate` true: the
    named `nodes`, or by default every worker this test started. It fails
    once none of them is still running.
    """
    while True:
        owners = nodes or Node.started
        ended = all(node.process.poll() is not None for node in owners)
        value = predicate()
        if value:
            return value
        require(not ended, f"every worker ({[n.name for n in owners]}) exited before {what}")
        time.sleep(0.2)


def started_in(marks, cwd, event="slow-started"):
    return [
        path for path in marks.glob(f"{event}.*") if path.read_text() == str(cwd)
    ]


def admin_sql(sql):
    """Rows of `sql` run as the fixture's superuser over its private socket
    (inspection only: the lanes never write the deployment this way)."""
    container = Path(env_var("RUSTFLOW_SHARED_FIXTURE")).name
    result = subprocess.run(
        ["docker", "exec", "-i", container, "gosu", "postgres", "psql", "-h", "/fixture/socket",
         "-d", "rf_shared", "-XqAt", "-F", "\t", "-v", "ON_ERROR_STOP=1"],
        input=sql.encode(), capture_output=True, check=False,
    )
    require(result.returncode == 0, f"admin query failed: {result.stderr.decode()[-500:]}")
    return [line.split("\t") for line in result.stdout.decode().splitlines() if line]


def write_profile(path, **fields):
    path.write_text(json.dumps({"version": 1, **fields}))
    path.chmod(0o600)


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
    for name, schema in (("team", "rf_team"), ("other", "rf_other")):
        write_profile(
            profiles / f"{name}.json", backend="postgres", url=url, password_file=password,
            schema=schema, namespace=name,
        )
    env = {
        "PATH": f"{venv / 'bin'}{os.pathsep}{os.defpath}",
        "HOME": str(root),
        "RUSTFLOW_PROFILE_DIR": str(profiles),
        # Ambient libpq settings never reach the engine.
        "PGHOST": "ambient.invalid", "PGPASSWORD": "ambient", "PGSSLMODE": "disable",
    }
    cwd = root / "operator"
    cwd.mkdir()

    # Profiles that would not verify the server, or leak, are refused first.
    root_cert = url.split("sslrootcert=", 1)[1].split("&", 1)[0]
    insecure = {
        "plain": url.replace("sslmode=verify-full", "sslmode=require").replace(
            f"sslrootcert={root_cert}", "connect_timeout=5"),
        "prefer": url.replace("sslmode=verify-full", "sslmode=prefer"),
    }
    for name, bad_url in insecure.items():
        write_profile(profiles / f"{name}.json", backend="postgres", url=bad_url,
                      password_file=password, schema="rf_bad")
        flow_json(flow, env, cwd, "deploy", "init", "--backend", name, code=2,
                  error="DEPLOY_PROFILE")
    write_profile(profiles / "inline.json", backend="postgres",
                  url=url.replace("rf_shared@", "rf_shared:secret@"), schema="rf_bad")
    flow_json(flow, env, cwd, "deploy", "init", "--backend", "inline", code=2,
              error="password_file")
    # TLS that the server refuses: plaintext is rejected by the server.
    write_profile(profiles / "cleartext.json", backend="postgres",
                  url=url.split("?", 1)[0] + "?sslmode=disable", password_file=password,
                  schema="rf_bad")
    flow_json(flow, env, cwd, "deploy", "init", "--backend", "cleartext", code=2,
              error="DEPLOY_UNREACHABLE")

    # D14: one deployment per schema; several share the database.
    team = flow_json(flow, env, cwd, "deploy", "init", "--backend", "team")
    other = flow_json(flow, env, cwd, "deploy", "init", "--backend", "other")
    require(team["created"] and team["deployment"]["tls"] == "verify-full", f"init: {team}")
    # No host hardening: a profile other users can read is used after one warning.
    (profiles / "team.json").chmod(0o644)
    loose = subprocess.run([flow, "deploy", "status", "--backend", "team"], cwd=cwd, env=env,
                           capture_output=True, check=False)
    warnings = [line for line in loose.stderr.decode("utf-8", errors="replace").splitlines()
                if "FILE_NOT_PRIVATE" in line]
    require(loose.returncode == 0 and len(warnings) == 1
            and str(profiles / "team.json") in warnings[0] and "mode 0644" in warnings[0]
            and warnings[0].startswith("rflow: warning: "),
            f"a readable profile warns and is used: {loose}")
    (profiles / "team.json").chmod(0o600)
    require(team["incarnation"] != other["incarnation"], "two schemas, two deployments")
    flow_json(flow, env, cwd, "deploy", "init", "--backend", "team", code=2,
              error="DEPLOY_EXISTS")

    marks = root / "marks"
    marks.mkdir()
    source = root / "dag.py"
    source.write_text(SOURCE.format(marks=str(marks)))

    def submit(run):
        report = flow_json(flow, env, cwd, "deploy", "submit", str(source), "--run-id", run,
                           "--backend", "team")
        require(report["run"] == run and report["state"] == "active", f"submit: {report}")

    def inspect(run):
        return flow_json(flow, env, cwd, "deploy", "inspect", "--run-id", run,
                         "--backend", "team")

    def settled(run):
        report = inspect(run)
        return report if report["state"] != "active" else None

    nodes = []
    try:
        # 1. A takes `slow`, B joins the running deployment, A is killed.
        a = Node(flow, env, root / "node-a", "node-a")
        nodes.append(a)
        submit("killed")
        wait_for("slow on node-a", lambda: started_in(marks, root / "node-a"), a)
        b = Node(flow, env, root / "node-b", "node-b", "--slots", "2")
        nodes.append(b)
        a.kill()
        report = wait_for("the killed run to settle", lambda: settled("killed"), b)
        require(report["state"] == "succeeded", f"killed run: {report}")
        require(report["tasks"]["slow"]["attempts"] == 2, f"slow attempts: {report}")
        require(report["tasks"]["tail"]["value"] == 2, f"tail: {report}")
        require(started_in(marks, root / "node-b"), "node-b ran the recovered slow task")
        print("killed worker: run completed on node-b after lease recovery")

        # 2. C takes `slow`, is stopped past its lease, B finishes, C returns.
        c = Node(flow, env, root / "node-c", "node-c")
        nodes.append(c)
        # Only C admits new work until it holds `slow`: drain B first.
        drained = flow_json(flow, env, cwd, "workers", "drain", b.incarnation,
                            "--backend", "team")
        require(drained["found"] and drained["drain_requested_at_ms"], f"drain: {drained}")
        code, exited = b.exit()
        require(code == 0 and exited["exit"] == "drained", f"node-b drain: {exited}")
        require(exited["claimed"] >= 1 and exited["lost"] == 0, f"node-b: {exited}")
        submit("late")
        wait_for("slow on node-c", lambda: started_in(marks, root / "node-c"), c)
        os.kill(c.native, signal.SIGSTOP)
        d = Node(flow, env, root / "node-d", "node-d", "--slots", "2")
        nodes.append(d)
        report = wait_for("the late run to settle", lambda: settled("late"), d)
        require(report["state"] == "succeeded", f"late run: {report}")
        require(report["tasks"]["slow"]["attempts"] == 2, f"late slow attempts: {report}")
        before = inspect("late")
        os.kill(c.native, signal.SIGCONT)
        # C's body has finished while it was stopped; whatever it sends now
        # is under a stale fence.
        time.sleep(3)
        c.process.send_signal(signal.SIGTERM)
        code, exited = c.exit()
        require(code == 0 and exited["exit"] == "drained", f"node-c: {exited}")
        # Its fast tasks (if any) were accepted before it stopped; `slow`
        # is refused, at renewal or at completion.
        require(exited["lost"] == 1, f"node-c's late outcome was not refused: {exited}")
        require(inspect("late") == before, "the late worker changed the run")
        print(f"late worker: refused (rejected completions {exited['rejected']}, "
              f"lost {exited['lost']})")

        # 3. Replacement: E replaces D; D drains, E serves the next run.
        e = Node(flow, env, root / "node-e", "node-e", "--replace", d.incarnation)
        nodes.append(e)
        require(e.registered["replaced"] == d.incarnation, "replacement names the old worker")
        code, exited = d.exit()
        require(code == 0 and exited["exit"] == "drained", f"node-d: {exited}")
        submit("replaced")
        report = wait_for("the replaced run to settle", lambda: settled("replaced"), e)
        require(report["state"] == "succeeded", f"replaced run: {report}")
        require(report["tasks"]["slow"]["attempts"] == 1, f"replaced: {report}")
        e.process.send_signal(signal.SIGTERM)
        code, exited = e.exit()
        require(code == 0 and exited["exit"] == "drained" and exited["succeeded"] == 4,
                f"node-e: {exited}")

        # 4. Faults on the wire: a lost COMMIT reply, then an outage.
        proxy = FaultProxy(Path(env_var("RUSTFLOW_SHARED_FIXTURE")) / "socket/.s.PGSQL.5432")
        try:
            plain = url.split("@", 1)[0] + f"@127.0.0.1:{proxy.port}/rf_shared?sslmode=disable"
            write_profile(profiles / "proxied.json", backend="postgres", url=plain,
                          password_file=password, schema="rf_team", namespace="team")
            f = Node(flow, env, root / "node-f", "node-f", "--slots", "2",
                     backend="proxied", tls="disable")
            nodes.append(f)
            proxy.drop_next.set()
            submit("unknown")
            wait_for("a dropped COMMIT reply", lambda: proxy.dropped == 1, f)
            report = wait_for("the unknown run to settle", lambda: settled("unknown"), f)
            require(report["state"] == "succeeded", f"unknown run: {report}")
            require(report["tasks"]["slow"]["attempts"] == 1, f"slow ran again: {report}")
            require(len(started_in(marks, root / "node-f")) == 1, "slow started twice")

            proxy.mode = "refuse"
            proxy.cut()
            refused_from = proxy.counts()[0]
            submit("outage")
            time.sleep(4)
            # Failed reconnects back off (at most one every two seconds).
            polls = proxy.counts()[0] - refused_from
            require(polls <= 12, f"{polls} connection attempts in a four-second outage")
            stalled = inspect("outage")
            require(stalled["state"] == "active"
                    and all(t["attempts"] == 0 for t in stalled["tasks"].values()),
                    f"work was admitted while the database was unreachable: {stalled}")
            require(f.process.poll() is None, "node-f gave up during the outage")
            proxy.mode = "pass"
            report = wait_for("the outage run to settle", lambda: settled("outage"), f)
            require(report["state"] == "succeeded", f"outage run: {report}")
            f.process.send_signal(signal.SIGTERM)
            code, exited = f.exit()
            # The dropped completion was decided by its commit identity.
            require(code == 0 and exited["exit"] == "drained" and exited["lost"] == 0
                    and exited["succeeded"] == 8 and exited["unknown_commits"] >= 1,
                    f"node-f: {exited}")
            print(f"wire faults: dropped COMMIT replies {proxy.dropped}, "
                  f"unknown commits decided by lookup {exited['unknown_commits']}, "
                  f"proxy connections {proxy.connections}")
        finally:
            proxy.close()
            proxy.cut()

        listed = flow_json(flow, env, cwd, "workers", "list", "--backend", "team")
        names = {w["logical_id"]: w for w in listed["workers"]}
        require(set(names) == {"node-a", "node-b", "node-c", "node-d", "node-e", "node-f"},
                f"registry: {sorted(names)}")
        require(all(names[n]["draining"] for n in ("node-b", "node-d")), "drained workers")
        require(all(w["capability_revision"].startswith("sha256:") for w in names.values()),
                "capability revisions")
        status = flow_json(flow, env, cwd, "deploy", "status", "--backend", "other")
        require(status["runs"] == 0 and status["workers"] == [], f"other schema: {status}")
    finally:
        for node in nodes:
            if node.process.poll() is None:
                try:
                    os.kill(node.native, signal.SIGCONT)
                except ProcessLookupError:
                    pass
                node.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-shared-", dir="/tmp/opencode") as temp:
            journey(Path(temp).resolve(), wheel)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"FAIL installed shared deployment workers: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed shared deployment workers: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
