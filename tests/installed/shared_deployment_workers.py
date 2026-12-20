"""Workers on separate nodes join one deployment over TCP with verified TLS.

Run under ``tests/postgres_shared_deployment_fixture.sh`` (a disposable
PostgreSQL 16.4 that accepts only hostssl + SCRAM):

    tests/postgres_shared_deployment_fixture.sh \\
        python3 -B tests/installed/shared_deployment_workers.py WHEEL

From a fresh venv with the wheel installed, through the installed ``flow``:

- ``flow deploy init`` creates two deployments, one per schema, in one
  database; a second init of a schema is refused; insecure profiles are
  refused before any connection;
- two ``flow worker`` processes, each in its own working directory, join one
  deployment with their measured capability; the first is killed (SIGKILL)
  mid-task and the run completes on the other, which recovers the
  retry-safe task once the lease ends on the database clock;
- a worker that is stopped (SIGSTOP) past its lease and continued later is
  fenced: its late completion or renewal is refused and changes nothing;
- ``flow workers drain`` and ``flow worker --replace`` drain a worker: it
  finishes what it holds, admits nothing new and exits ``drained``; SIGTERM
  does the same.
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

TIMEOUT = 120
SOURCE = """\
import os
import time
from pathlib import Path
from flow_sdk.local import task

MARKS = Path({marks!r})


def mark(name):
    (MARKS / f"{{name}}.{{os.getpid()}}").write_text(os.getcwd())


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


def env_var(name):
    value = os.environ.get(name)
    require(value, f"{name} is required (run under the shared deployment fixture)")
    return value


class Node:
    """One `flow worker` process in its own working directory."""

    def __init__(self, flow, env, cwd, name, *extra):
        cwd.mkdir()
        self.name = name
        self.output = (cwd / "worker.out").open("w+b")
        self.process = subprocess.Popen(
            [flow, "worker", "--backend", "team", "--logical-id", name, "--lease-ms", "3000",
             *extra],
            cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=self.output,
            stderr=subprocess.STDOUT, start_new_session=True,
        )
        self.registered = self.wait_event("registered")
        self.native = self.registered["pid"]
        self.incarnation = self.registered["incarnation"]
        require(self.registered["logical_id"] == name, f"{name}: logical id")
        capability = self.registered["capability"]
        require(
            capability["os"] == "linux" and capability["cpus"] >= 1
            and capability["python"] and capability["queues"] == ["default"],
            f"{name}: measured capability {capability}",
        )
        require(
            self.registered["deployment"]["tls"] == "verify-full"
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

    def wait_event(self, kind, timeout=TIMEOUT):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for event in self.events():
                if event["event"] == kind:
                    return event
            if self.process.poll() is not None and kind != "exited":
                break
            time.sleep(0.1)
        self.output.seek(0)
        raise AssertionError(
            f"{self.name}: no {kind} event; output: {self.output.read()[-2000:]!r}"
        )

    def exit(self, timeout=TIMEOUT):
        code = self.process.wait(timeout=timeout)
        return code, self.wait_event("exited", timeout=5)

    def kill(self):
        for pid in (self.native, self.process.pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.process.wait(timeout=30)


def flow_json(flow, env, cwd, *args, code=0, error=None):
    result = subprocess.run(
        [flow, *args], cwd=cwd, env=env, capture_output=True, timeout=TIMEOUT, check=False,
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


def wait_for(what, predicate, timeout=TIMEOUT):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {what}")


def started_in(marks, cwd):
    return [
        path for path in marks.glob("slow-started.*") if path.read_text() == str(cwd)
    ]


def write_profile(path, **fields):
    path.write_text(json.dumps({"version": 1, **fields}))
    path.chmod(0o600)


def journey(root, wheel):
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], check=True, timeout=TIMEOUT)
    subprocess.run(
        [venv / "bin/python", "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--no-deps", "--quiet", wheel],
        check=True, timeout=TIMEOUT,
    )
    flow = str(venv / "bin/flow")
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
    (profiles / "team.json").chmod(0o644)
    flow_json(flow, env, cwd, "deploy", "status", "--backend", "team", code=2, error="private")
    (profiles / "team.json").chmod(0o600)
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
        wait_for("slow on node-a", lambda: started_in(marks, root / "node-a"))
        b = Node(flow, env, root / "node-b", "node-b", "--slots", "2")
        nodes.append(b)
        a.kill()
        report = wait_for("the killed run to settle", lambda: settled("killed"))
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
        wait_for("slow on node-c", lambda: started_in(marks, root / "node-c"))
        os.kill(c.native, signal.SIGSTOP)
        d = Node(flow, env, root / "node-d", "node-d", "--slots", "2")
        nodes.append(d)
        report = wait_for("the late run to settle", lambda: settled("late"))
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
        require(exited["lost"] >= 1 and exited["succeeded"] == 0,
                f"node-c's late outcome was not refused: {exited}")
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
        report = wait_for("the replaced run to settle", lambda: settled("replaced"))
        require(report["state"] == "succeeded", f"replaced run: {report}")
        require(report["tasks"]["slow"]["attempts"] == 1, f"replaced: {report}")
        e.process.send_signal(signal.SIGTERM)
        code, exited = e.exit()
        require(code == 0 and exited["exit"] == "drained" and exited["succeeded"] == 4,
                f"node-e: {exited}")

        listed = flow_json(flow, env, cwd, "workers", "list", "--backend", "team")
        names = {w["logical_id"]: w for w in listed["workers"]}
        require(set(names) == {"node-a", "node-b", "node-c", "node-d", "node-e"},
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
