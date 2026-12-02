"""Operator provisioning for the disposable installed ordinary journey."""

import json
import os
import shutil
import socket
import subprocess
import sys
from array import array
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from time import monotonic, monotonic_ns

from tools.provider_provisioning import AttemptProviderOwner, ProviderLaunch
from tools.tests.publication_ssh_postgres import start_broker
from tools.tests.versioned_https_fixture import BUCKET, CONSUMED, PRODUCED, key, versions


def journey(role, pg, identity, cluster, assignments, ssh, tls, admin):
    from tools.tests.native_provider_read_subprocess import replacement_db_env
    from tools.tests.publication_tls_fixture import ROLES, credentials

    root = Path.cwd()
    source = '''from flow_sdk.local import task
import builtins
import os

def role_check():
    assert builtins.fixture_task_startup_verified
    for path in CONFIG_PATHS_LITERAL:
        assert not os.access(path, os.R_OK)

@task(output_codec={"id":"json", "version":1, "max_bytes":96000})
def produce():
    role_check()
    import time
    time.sleep(12.2)
    return {"count":41}

@task(inputs={"value":"produce"}, output_codec={"id":"json", "version":1, "max_bytes":96000})
def consume(value):
    role_check()
    assert type(value) is dict and value == {"count":41}
    return {"count":42}
'''
    cfg = credentials(Path(os.environ["RF_M201_TLS_DIRECTORY"]), root / "installed-native-tls", role.CALLER, ROLES)
    private_paths = [cfg / "credentials.json", root / "live-s3/config", Path("/run/rfpg/client")]
    source = source.replace("CONFIG_PATHS_LITERAL", repr(list(map(str, private_paths))))
    codec = {"id": "json", "version": 1, "max_bytes": 96000}
    raw = json.dumps({"version": 1, "source": source, "artifacts": True, "tasks": [
        {"name": "produce", "inputs": {}, "output_codec": codec},
        {"name": "consume", "inputs": {"value": "produce"}, "output_codec": codec},
    ]})
    path = root / "operator-plan"
    path.write_text(raw)
    path.chmod(0o400)
    setup = subprocess.run([root / "client", "--ignored", "--exact",
        "runner::object_io::provider::attempt_fenced_fixture::provision_installed_shared_worker_plan", "--nocapture"],
        env={**replacement_db_env(pg), "RF_OPERATOR_PLAN": str(path)}, pass_fds=(pg[0],), check=True,
        capture_output=True, text=True, timeout=8)
    bound = {v["invocation"]["task"]: v for line in setup.stdout.splitlines()
             if line.startswith("WORKER_ASSIGNMENT ") for v in [json.loads(line.removeprefix("WORKER_ASSIGNMENT "))]}
    ca = list((cfg / "ca.der").read_bytes())
    passwords = json.loads((cfg / "credentials.json").read_text())
    logins = {key_: {"role": name, "password": passwords[name]} for key_, name in
              zip(("claim", "renewal", "acceptance", "discovery", "replay"), ROLES, strict=True)}
    binary = Path(os.environ["RF_M201_INSTALLED_WORKER"])
    refused = subprocess.run([binary, "--assigned-stdio", str(os.geteuid()), str(os.getegid())],
                             stdin=subprocess.DEVNULL, user=role.CALLER, group=role.CALLER,
                             extra_groups=(), env={}, cwd="/", timeout=3)
    assert refused.returncode == 2, "worker admitted a launch without a trusted handoff"

    def execute(slot, case, name, publisher_role):
        case_path = root / case
        case_path.mkdir()
        data = case_path / "data"
        data.mkdir(mode=0o700)
        os.chown(data, role.PROVIDER, role.PROVIDER)
        endpoint = case_path / "endpoint"
        cutoff_ns = monotonic_ns() + 24_000_000_000
        cutoff = cutoff_ns / 10**9
        assignment = assignments.debit(slot, cutoff_ns=cutoff_ns)
        ticket = os.urandom(16)
        with ExitStack() as owned:
            def pair(kind):
                return tuple(owned.enter_context(end) for end in socket.socketpair(socket.AF_UNIX, kind))

            control, stdin = pair(socket.SOCK_SEQPACKET)
            task_owner, task = pair(socket.SOCK_SEQPACKET)
            provider_owner, provider = pair(socket.SOCK_SEQPACKET)
            publisher_owner, publisher = pair(socket.SOCK_DGRAM)
            grant = {"plan": raw, "plan_sha256": "sha256:" + sha256(raw.encode()).hexdigest(),
                **bound[name], "deployment": identity, "commit": assignment.commit,
                "cutoff_ns": cutoff_ns, "lease_ms": 12000, "ticket": list(ticket),
                "bucket": BUCKET, "provider_path": "/proc/self/cwd/endpoint", "provider_uid": role.PROVIDER,
                "task_uid": role.TASK, "starts": assignment.sql_starts - 3,
                "stage_bytes": 256 * 1024**2, "fds": 256, "address": f"127.0.0.1:{tls[1]}",
                "server_name": "db.fixture.invalid", "database": pg[1], "ca_der": ca, **logins}
            def spawn_worker():
                return subprocess.Popen([binary, "--assigned-stdio", str(os.geteuid()), str(os.getegid())],
                    stdin=stdin, user=role.CALLER, group=role.CALLER, extra_groups=(),
                    env={}, cwd=case_path, close_fds=True)

            worker = assignment.start_preselected(plan_digest=grant["plan_sha256"], invocation=grant["invocation"],
                                                 worker=grant["worker"], start=spawn_worker)
            stdin.close()
            owned.callback(reap, worker)
            control.settimeout(2)
            try:
                control.sendmsg([json.dumps(grant).encode()], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                    array("i", [task.fileno(), provider.fileno(), publisher.fileno()]))])
            finally:
                for end in (control, task, provider, publisher):
                    end.close()
            publisher_owner.settimeout(3)
            scope = json.loads(publisher_owner.recv(8193))
            fence = scope["fence"]
            assert fence["invocation"] == bound[name]["invocation"] and fence["worker_incarnation"] == bound[name]["worker"]
            assignment.bind_acknowledged(**fence["deployment"], attempt=fence["attempt"], commit=scope["commit"])
            broker = assignment.allocate_publisher(lambda _: start_broker(ssh, scope, cluster, root, publisher_owner,
                starts=3, cutoff=cutoff, publisher_role=publisher_role))
            publisher_owner.close()
            owned.callback(reap, broker)
            observer = assignment.start_task_launcher(lambda: subprocess.Popen([sys.executable, "-I", "-S", "-B",
                root / "task_launcher.py", "observe", shutil.which("unshare"), root, root / "task-env/bin/python", str(cutoff)],
                stdin=task_owner, cwd="/", env={"LC_ALL": "C"}, close_fds=True))
            task_owner.close()
            owned.callback(reap, observer)
            code = ("import sys; sys.path.insert(0, '.'); sys.path.append('deps'); "
                    "from tools.tests.native_provider_supervised import listener; "
                    "case, workspace, op, fd, ready, cutoff = sys.argv[1:]; "
                    "listener(case, 'get' if op == 'G' else 'put', float(cutoff), workspace, "
                    "provisioned=(op, int(fd), int(ready)), live=True)")
            launch = ProviderLaunch((sys.executable, "-I", "-S", "-B", "-c", code, case, identity["namespace"]),
                                    role.PROVIDER, role.PROVIDER, role.CALLER, role.CALLER, role.TASK, role.TASK)
            owner = AttemptProviderOwner.provision_assigned_for_caller(assignment, provider_owner, endpoint, launch,
                                                                       ticket=ticket, cutoff_ns=cutoff_ns)
            owned.callback(owner.close)
            owner.serve()
            for child in (worker, broker, observer):
                result = child.wait(timeout=max(.01, cutoff + 1 - monotonic()))
                assert result == 0, (child.pid, result, [path.name for path in data.iterdir()])
            assert not list(endpoint.iterdir())
        return assignment.commit, (data / "put.trace").read_text().splitlines(), (data / "get.trace").read_text().splitlines()

    workspace = identity["namespace"]
    producer, put, get = execute(0, "replacement-producer", "produce", "rf_publisher")
    [pinned] = versions(admin, workspace, PRODUCED)
    assert put == ["factory", "versioning", "PUT", f"version {pinned}"]
    assert get == ["factory", "GET", f"exact-version {pinned}"]
    shutil.rmtree(root / "replacement-producer")
    newest = admin.put_object(Bucket=BUCKET, Key=key(workspace, PRODUCED), Body=PRODUCED)["VersionId"]
    assert versions(admin, workspace, PRODUCED) == {newest: True, pinned: False}
    consumer, put, get = execute(1, "replacement-consumer", "consume", "rf_replacement")
    [returned] = versions(admin, workspace, CONSUMED)
    assert put == ["factory", "versioning", "PUT", f"version {returned}"]
    assert get == ["factory", "GET", f"exact-version {pinned}", "factory", "GET", f"exact-version {returned}"]
    assert producer != consumer
    print("PASS installed operator attempts: separate native commits and scoped SSH publisher ACKs; exact pinned HTTPS input", flush=True)


def reap(child):
    if child.poll() is None:
        child.kill()
    child.wait(timeout=3)
