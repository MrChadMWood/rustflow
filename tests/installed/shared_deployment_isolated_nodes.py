"""Two worker nodes with no shared filesystem complete one run over verified TLS.

Run under ``tests/postgres_shared_deployment_fixture.sh`` (a disposable
PostgreSQL 16.4 that accepts only hostssl + SCRAM):

    tests/postgres_shared_deployment_fixture.sh \\
        python3 -B tests/installed/shared_deployment_isolated_nodes.py WHEEL

The operator and each node install the wheel into their own virtual
environment. Each node runs ``rflow worker`` inside its own ``bwrap`` sandbox:
its own PID, IPC and UTS namespaces (hostname ``node-a`` or ``node-b``), the
system directories and its own Python installation read-only, a private
``/tmp`` and ``/home``, and only its own node directory writable. A node holds
its own copy of the backend profile, the CA root and the password file. The
network namespace is shared, because the database is reached over TCP; it is
the only channel between the nodes.

The operator submits a plan and never runs a task. ``left`` requires the
``alpha`` capability (only node-a declares it) and ``right`` requires
``beta`` (only node-b); ``join`` consumes both accepted values. Each body
reports its hostname and which of the operator's and both nodes' directories it
can see: exactly its own (a positive control for the probe). The run
completes, and its values crossed between the nodes only through the database.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from local_preview import ROOT, require
from shared_deployment_workers import TIMEOUT, env_var, flow_json, wait_for, write_profile

SOURCE = """\
import os
import socket
from rflow.local import task

PATHS = {paths!r}
HOSTS = ["node-a", "node-b"]


def where():
    # Deployment workers exchange scalar values, so each body reports one
    # integer: its host index * 8 + a bit mask of the PATHS it can see.
    host = socket.gethostname()
    seen = sum(1 << bit for bit, path in enumerate(PATHS) if os.path.exists(path))
    return (HOSTS.index(host) + 1 if host in HOSTS else 7) * 8 + seen


@task(requires=["alpha"])
def left():
    return where()


@task(requires=["beta"])
def right():
    return where()


@task(inputs={{"a": "left", "b": "right"}})
def join(a, b):
    return (a * 64 + b) * 64 + where()
"""
HOSTS = {1: "node-a", 2: "node-b"}


def where(code, paths):
    """Decode one body's report into (host, visible paths)."""
    return HOSTS.get(code // 8, "unknown"), [path for bit, path in enumerate(paths) if code >> bit & 1]


def install(root, wheel):
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], check=True, timeout=TIMEOUT)
    subprocess.run(
        [venv / "bin/python", "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--quiet", "--find-links", Path(wheel).parent, f"{wheel}[all]"],
        check=True, timeout=TIMEOUT,
    )
    return venv


class IsolatedNode:
    """One ``rflow worker`` in a bwrap sandbox that sees only its own node directory."""

    def __init__(self, root, wheel, name, capability, url, password):
        self.name = name
        self.home = root / name
        self.home.mkdir()
        venv = install(self.home, wheel)
        secrets = self.home / "secrets"
        secrets.mkdir(mode=0o700)
        cert = secrets / "root.crt"
        shutil.copyfile(url.split("sslrootcert=", 1)[1].split("&", 1)[0], cert)
        shutil.copyfile(password, secrets / "password")
        (secrets / "password").chmod(0o600)
        profiles = self.home / "profiles"
        profiles.mkdir(mode=0o700)
        node_url = url.split("sslrootcert=", 1)[0] + f"sslrootcert={cert}"
        write_profile(profiles / "team.json", backend="postgres", url=node_url,
                      password_file=str(secrets / "password"), schema="rf_iso", namespace="iso")
        work = self.home / "work"
        work.mkdir()
        sandbox = [
            "bwrap", "--die-with-parent", "--unshare-pid", "--unshare-ipc", "--unshare-uts",
            "--hostname", name,
            "--ro-bind", "/usr", "/usr", "--ro-bind", "/etc", "/etc",
            *(arg for link in ("/bin", "/sbin", "/lib", "/lib64")
              if os.path.islink(link) for arg in ("--symlink", os.readlink(link), link)),
            *(arg for directory in ("/lib", "/lib64", "/bin", "/sbin")
              if not os.path.islink(directory) and os.path.isdir(directory)
              for arg in ("--ro-bind", directory, directory)),
            "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp", "--tmpfs", "/home",
            "--tmpfs", "/run", "--tmpfs", "/var/tmp",
            # The interpreter the node's venv was created from, read-only.
            *(["--ro-bind", sys.base_prefix, sys.base_prefix]
              if not sys.base_prefix.startswith("/usr") else []),
            "--bind", str(self.home), str(self.home), "--chdir", str(work),
            "--clearenv", "--setenv", "PATH", f"{venv / 'bin'}:/usr/bin",
            "--setenv", "HOME", str(self.home), "--setenv", "TMPDIR", "/tmp",
            "--setenv", "RUSTFLOW_PROFILE_DIR", str(profiles), "--setenv", "LANG", "C.UTF-8",
            "--",
        ]
        self.output = (self.home / "worker.out").open("w+b")
        self.process = subprocess.Popen(
            [*sandbox, str(venv / "bin/rflow"), "worker", "--backend", "team",
             "--logical-id", name, "--capability", capability, "--lease-ms", "3000"],
            stdin=subprocess.DEVNULL, stdout=self.output, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.registered = self.wait_event("registered")
        require(self.registered["logical_id"] == name, f"{name}: logical id")
        require(self.registered["deployment"]["tls"] == "verify-full",
                f"{name}: deployment {self.registered['deployment']}")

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
        raise AssertionError(f"{self.name}: no {kind} event; output: {self.output.read()[-2000:]!r}")

    def stop(self):
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait(timeout=30)


def journey(root, wheel):
    url = env_var("RUSTFLOW_TEST_POSTGRES_TLS_URL")
    password = env_var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE")
    operator = root / "operator"
    operator.mkdir()
    venv = install(operator, wheel)
    flow = str(venv / "bin/rflow")
    profiles = operator / "profiles"
    profiles.mkdir(mode=0o700)
    write_profile(profiles / "team.json", backend="postgres", url=url, password_file=password,
                  schema="rf_iso", namespace="iso")
    env = {"PATH": f"{venv / 'bin'}{os.pathsep}{os.defpath}", "HOME": str(operator),
           "RUSTFLOW_PROFILE_DIR": str(profiles)}
    cwd = operator / "work"
    cwd.mkdir()
    init = flow_json(flow, env, cwd, "deploy", "init", "--backend", "team")
    require(init["created"] and init["deployment"]["tls"] == "verify-full", f"init: {init}")

    nodes = []
    try:
        a = IsolatedNode(root, wheel, "node-a", "alpha", url, password)
        nodes.append(a)
        b = IsolatedNode(root, wheel, "node-b", "beta", url, password)
        nodes.append(b)
        source = cwd / "dag.py"
        source.write_text(SOURCE.format(paths=[str(operator), str(a.home), str(b.home)]))
        report = flow_json(flow, env, cwd, "deploy", "submit", str(source), "--run-id", "iso",
                           "--backend", "team")
        require(report["state"] == "active", f"submit: {report}")

        def settled():
            report = flow_json(flow, env, cwd, "deploy", "inspect", "--run-id", "iso",
                               "--backend", "team")
            return report if report["state"] != "active" else None

        final = wait_for("the isolated run to settle", settled, a, b)
        require(final["state"] == "succeeded", f"isolated run: {final}")
        paths = [str(operator), str(a.home), str(b.home)]
        tasks = final["tasks"]
        joined = tasks["join"]["value"]
        reports = {
            "left": where(tasks["left"]["value"], paths),
            "right": where(tasks["right"]["value"], paths),
            "join": where(joined % 64, paths),
        }
        require(reports["left"][0] == "node-a" and reports["right"][0] == "node-b",
                f"capabilities did not pin the branches to their nodes: {reports}")
        require(joined // 64 == tasks["left"]["value"] * 64 + tasks["right"]["value"],
                f"join did not consume both accepted values: {tasks}")
        own = {"node-a": str(a.home), "node-b": str(b.home)}
        for name, (host, visible) in reports.items():
            require(host in own and visible == [own[host]],
                    f"{name} on {host} saw {visible}, not only its own node directory")
        listed = flow_json(flow, env, cwd, "workers", "list", "--backend", "team")
        require({w["logical_id"] for w in listed["workers"]} == {"node-a", "node-b"},
                f"registry: {listed}")
        print(f"isolated nodes: left on {reports['left'][0]}, right on {reports['right'][0]}, "
              f"join on {reports['join'][0]}; each body saw only its own node directory")
    finally:
        for node in nodes:
            node.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    if shutil.which("bwrap") is None:
        parser.error("bubblewrap (bwrap) is required for the node sandboxes")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-iso-", dir="/tmp/opencode") as temp:
            journey(Path(temp).resolve(), wheel)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"FAIL installed isolated deployment nodes: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed isolated deployment nodes: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
