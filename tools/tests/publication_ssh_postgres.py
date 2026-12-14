"""Disposable SSH delivery for the existing mapped PostgreSQL replacement fixture."""

import json
import os
import shutil
import socket
import struct
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from time import monotonic, sleep

from tools.provider_provisioning import _cutoff
from tools.publication_ssh import PublicationPort, PublicationUnknown, Scope, SshEndpoint, serve_preassigned
from tools.tests.publication_ssh_fixture import command, isolate_host

RUST_ISSUER = "runner::object_io::provider::attempt_fenced_fixture::publisher_owner::replacement_publisher"


@contextmanager
def endpoint(binary, pg_socket, lose_reply):
    isolate_host()
    root = Path("/run/rfpg")
    root.mkdir(mode=0o700)
    repository = Path(__file__).resolve().parents[2]
    for name in ("host", "client"):
        command("ssh-keygen", "-q", "-N", "", "-t", "ed25519", "-f", root / name)
    passwd = root / "passwd"
    passwd.write_text("\n".join(line if not line.startswith("root:") else
                                f"root:x:0:0:fixture:{root}:/bin/sh"
                                for line in Path("/etc/passwd").read_text().splitlines()) + "\n")
    shadow = root / "shadow"
    shadow.write_text("root::20000:0:99999:7:::\n")
    shadow.chmod(0o600)
    command("mount", "--bind", passwd, "/etc/passwd")
    command("mount", "--bind", shadow, "/etc/shadow")
    entry = root / "entry.py"
    entry.write_text(f"import sys\nsys.path.insert(0, {str(repository)!r})\n"
                     "from tools.tests.publication_ssh_postgres import forced, broker\n"
                     "raise SystemExit(forced() if sys.argv[1] == 'forced' else broker(*sys.argv[2:]))\n")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    (root / "known").write_text(f"[127.0.0.1]:{port} " + (root / "host.pub").read_text())
    config = root / "sshd_config"
    config.write_text(f"""Port {port}
ListenAddress 127.0.0.1
HostKey {root}/host
PidFile {root}/pid
AuthorizedKeysFile {root}/authorized
AllowUsers root
AuthenticationMethods publickey
StrictModes yes
PermitRootLogin forced-commands-only
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
DisableForwarding yes
PermitTTY no
PermitUserRC no
PermitUserEnvironment no
MaxSessions 1
""")
    (root / "spend").mkdir(mode=0o700)
    # None of these deployment inputs or private files is available to UID 2
    # or the task. The path never comes from the caller or SSH wire.
    (root / "service").write_text(json.dumps({"port": port, "socket": pg_socket,
                                              "binary": str(binary), "lose": lose_reply,
                                              "installed": os.environ.get("RF_M201_INSTALLED_OWNER")}))
    with (root / "log").open("w+") as log:
        server = subprocess.Popen([shutil.which("sshd"), "-D", "-e", "-f", config], stderr=log)
        try:
            until = monotonic() + 3
            while monotonic() < until:
                if server.poll() is not None:
                    raise RuntimeError("disposable SSH server exited")
                with socket.socket() as s:
                    if s.connect_ex(("127.0.0.1", port)) == 0:
                        break
                sleep(0.03)
            else:
                raise TimeoutError("disposable SSH server did not start")
            yield root, server
        except BaseException:
            log.seek(0)
            print(log.read(), file=sys.stderr)
            for name in ("owner-log", "issuer-log"):
                path = root / name
                if path.exists():
                    print(path.read_text(), file=sys.stderr)
            raise
        finally:
            server.terminate()
            server.wait(timeout=3)


ROOT = Path("/run/rfpg")


def start_broker(root, scope, service_identity, delegate, port, *, starts, cutoff, publisher_role=None,
                 record_fixture_request=False):
    # The operator's scope is already durable in the launch store. Provision
    # the separately trusted endpoint before it can accept any request.
    fence = scope["fence"]
    bound = Scope(service_identity, "fenced_0", **fence["deployment"],
                  attempt=fence["attempt"], commit=scope["commit"])
    service = json.loads((root / "service").read_text())
    label = publisher_role or "client"
    if publisher_role:
        assert service["installed"] and publisher_role in ("rf_publisher", "rf_replacement")
        command("ssh-keygen", "-q", "-N", "", "-t", "ed25519", "-f", root / label)
        (root / f"spend-{label}").mkdir(mode=0o700)
    forced_command = f"{sys.executable} -I -S -B {root / 'entry.py'} forced"
    if service["installed"]:
        import shlex

        executable = Path(service["installed"])
        assert executable.is_absolute() and executable.is_file()
        config = {"version": 1, "scope": asdict(bound), "fence": fence,
                  "socket_dir": service["socket"], "spend_dir": str(root / (f"spend-{label}" if publisher_role else "spend")), "port": 5432,
                  "issuer_uid": 0, "publisher_uid": 31, "publisher_gid": 31,
                  "issuer_role": "postgres", "retirement_role": "postgres", "publisher_role": publisher_role or "rf_publisher",
                  "reserved_starts": starts, "budget_ms": 2500}
        assigned = root / f"owner-scope-{label}"
        installed_scope(assigned, config)
        if publisher_role is None:
            probe_installed_scope(executable, root, config)
        forced_command = f"{shlex.quote(str(executable))} --assigned {assigned}"
        if service["lose"]:
            forced_command += " >/dev/null"  # withhold the packaged owner's reply after its real commit
    assignment = root / (f"assignment-{label}" if publisher_role else "assignment")
    with assignment.open("x") as assigned:
        assigned.write(json.dumps({"scope": asdict(bound), "fence": fence, "starts": starts}))
        assigned.flush()
        os.fsync(assigned.fileno())
    directory = os.open(root, os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(directory)
        # Enable this credential only after the exact scope file is durable.
        with (root / "authorized").open("a" if publisher_role else "x") as keys:
            keys.write(f'restrict,command="{forced_command}" '
                       + (root / f"{label}.pub").read_text())
            keys.flush()
            os.fsync(keys.fileno())
        os.fsync(directory)
    finally:
        os.close(directory)
    return subprocess.Popen([sys.executable, "-I", "-S", "-B", root / "entry.py", "broker", str(assignment), label,
                             "record" if record_fixture_request else "discard"],
                            stdin=port, cwd=delegate, env={"RF_LOCAL_CUTOFF": str(cutoff)})


def installed_scope(path, config):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o400)
    with os.fdopen(fd, "w") as output:
        output.write(json.dumps(config))
        output.flush()
        os.fsync(output.fileno())


def probe_installed_scope(executable, root, config):
    # Independent disposable negative assignment: an incorrect claimed fence
    # must spend/refuse without needing a usable SQL socket or privilege.
    directory = root / "negative-spend"
    directory.mkdir(mode=0o700)
    binding = {**config, "spend_dir": str(directory), "socket_dir": str(root / "no-such-db")}
    path = root / "negative-assignment"
    installed_scope(path, binding)
    data = json.dumps({"scope": config["scope"], "admission": {
        "fence": {**config["fence"], "epoch": config["fence"]["epoch"] + 1},
        "invocation": {"id": config["fence"]["invocation"], "definition": "fixture", "inputs": "fixture",
                       "output_contract": "fixture", "loss_policy": "Hold"},
        "lease_until_ms": 12345, "predecessors": [],
    }, "confirmed_until_ms": 12345, "record": "{}"}).encode()
    for _ in range(2):
        refusal = subprocess.run([executable, "--assigned", path], input=struct.pack("!I", len(data)) + data,
                                 env={}, cwd="/", capture_output=True, timeout=3)
        assert refusal.returncode == 2 and not refusal.stdout
    assert (directory / "ssh-spent").read_text() == config["scope"]["commit"]


def inputs(assigned=None):
    service = json.loads((ROOT / "service").read_text())
    assignment = json.loads(Path(assigned or ROOT / "assignment").read_text())
    return service, Scope(**assignment["scope"]), assignment["fence"], assignment["starts"]


def probe_spent_publisher(root, label):
    """Exercise the old authenticated forced command with its exact spent frame."""
    service = json.loads((root / "service").read_text())
    ssh = SshEndpoint(Path(shutil.which("ssh")), "127.0.0.1", service["port"], "root",
                      root / label, root / "known")
    spent = root / f"spend-{label}/ssh-spent"
    before = spent.stat()
    data = (root / f"request-{label}").read_bytes()
    result = subprocess.run(ssh.argv(), input=struct.pack("!I", len(data)) + data,
                            cwd="/", env={"LC_ALL": "C"}, capture_output=True, timeout=3)
    assert result.returncode == 2 and result.stdout == b"", (result.returncode, result.stderr)
    after = spent.stat()
    assert (after.st_ino, after.st_mtime_ns) == (before.st_ino, before.st_mtime_ns)


def broker(assigned=None, label="client", trace="discard"):
    service, scope, fence, _ = inputs(assigned)
    until = float(os.environ["RF_LOCAL_CUTOFF"])
    with socket.socket(fileno=0) as caller:
        caller.settimeout(max(0, until - monotonic()))
        caller.send(b"A")
        frame, _, flags, _ = caller.recvmsg(8193)
        if len(frame) > 8192 or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
            return 19
        data = json.loads(frame)
        if data["admission"]["fence"] != fence:
            return 19
        if trace == "record":
            installed_scope(ROOT / f"request-{label}", {
                "scope": asdict(scope), "admission": data["admission"],
                "confirmed_until_ms": data["confirmed_until_ms"], "record": data["record"],
            })
        ssh = SshEndpoint(Path(shutil.which("ssh")), "127.0.0.1", service["port"], "root",
                          ROOT / label, ROOT / "known")
        # Interpret native caller's monotonic value only on this (caller) host.
        until = min(until, _cutoff(data["cutoff_ns"]))
        try:
            PublicationPort(ssh, scope).publish(data["admission"], data["confirmed_until_ms"],
                                                data["record"], until=until)
            response = b"F"
        except PublicationUnknown:
            response = b"U"
        if monotonic() < until:
            caller.settimeout(max(0, until - monotonic()))
            caller.send(response)
        return 0


def forced():
    service, scope, fence, starts = inputs()

    def issue(scope, admission, lease, record, until):
        # The trusted operator is DB-host local. Only this forced command
        # opens the scoped socket directory; nothing carries it over SSH.
        pg = os.open(service["socket"], os.O_PATH | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            endpoint, owner = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
            with endpoint, owner, (ROOT / "issuer-log").open("w") as log:
                child = subprocess.Popen([service["binary"], "--ignored", "--exact", RUST_ISSUER],
                    stdin=owner, stdout=log, stderr=log, pass_fds=(pg,), env={
                        "NATIVE_PROVIDER_FIXTURE_PG_FD": str(pg),
                        "NATIVE_PROVIDER_FIXTURE_PG_DB": scope.database,
                        "NATIVE_PROVIDER_FIXTURE_ASSIGNED_SCOPE": json.dumps({"commit": scope.commit, "fence": fence}),
                        "NATIVE_PROVIDER_FIXTURE_ISSUER_STARTS": str(starts),
                        "RF_M201_SSH_LOCAL_CUTOFF_NS": str(int(until * 10**9)),
                    })
                owner.close()
                try:
                    endpoint.settimeout(max(0, until - monotonic()))
                    if endpoint.recv(2) != b"A":
                        return False
                    endpoint.send(json.dumps(dict(admission=admission, confirmed_until_ms=lease,
                                                  record=record, cutoff_ns=int(until * 10**9))).encode())
                    endpoint.settimeout(max(0, until - monotonic()))
                    fresh = endpoint.recv(2) == b"F" and child.wait(timeout=max(0, until - monotonic())) == 0
                    if fresh and service["lose"]:
                        return False  # lose only the authenticated caller ACK after real peer COMMIT/retire
                    return fresh
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait(timeout=0.15)
        finally:
            os.close(pg)

    try:
        serve_preassigned(scope, fence, ROOT / "spend", 0, 1, issue, until=monotonic() + 2.5)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        (ROOT / "owner-log").write_text(type(error).__name__ + ": " + str(error))
        return 19
    return 0
