"""Run with the private user/mount/PID/network namespaces in provider-deadline.md."""

import fcntl
import json
import os
import shutil
import socket
import subprocess
import sys
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from tools.deployment_assignment import AssignmentPlan, AssignmentStore
from tools.publication_ssh import PublicationPort, PublicationUnknown, Scope, SshEndpoint


OWNER = "rfpub"
HOME = Path("/run/rfpub")
SCOPE = Scope("cluster-1", "original", "workspace", "incarnation", "attempt", "assigned-commit")
FENCE = dict(deployment=dict(namespace=SCOPE.namespace, incarnation=SCOPE.incarnation),
             attempt=SCOPE.attempt, epoch=1, worker_incarnation="original-worker",
             invocation=dict(run="run", revision="revision", task="produce"))
RECORD = '{"retained":"exact-opaque-prepared-bytes"}'


def command(*args):
    return subprocess.run(args, check=True, stdout=subprocess.DEVNULL)


def refuses(port, admission=None):
    try:
        port.publish(admission or {"fence": FENCE}, 12345, RECORD, until=monotonic() + 2)
    except PublicationUnknown:
        return
    raise AssertionError("invalid or unacknowledged exchange authorized acceptance")


def forced(case):
    from tools.publication_ssh import serve_preassigned

    assert os.getresuid() == (31, 31, 31) and not os.environ.get("SSH_AUTH_SOCK")
    state = HOME / case
    assigned = Scope(**json.loads((HOME / "scope").read_text()))

    def issuer(scope, admission, window, record, until):
        assert scope == assigned and admission == {"fence": FENCE} and window == 12345
        assert record == RECORD and 0 < until - monotonic() <= 3
        with (state / "issued").open("xb") as marker:
            marker.write(record.encode("ascii"))
            marker.flush()
            os.fsync(marker.fileno())
        if case == "lost":
            os._exit(19)  # issuer finished; no fresh reply crosses SSH
        if case == "late":
            sleep(max(0, until - monotonic()))
        return case != "repeat"

    try:
        serve_preassigned(assigned, FENCE, state, 0, 1, issuer, until=monotonic() + 2.5)
    except (OSError, ValueError, KeyError, TypeError):
        return 19
    return 0


def isolate_host():
    # Require the namespace PID 1 caller so the private mounts cannot touch
    # host account files. The invocation also owns disposal of descendants.
    assert os.getpid() == 1 and os.geteuid() == 0
    inner, outside, _ = map(int, Path("/proc/self/uid_map").read_text().splitlines()[0].split())
    assert inner == 0 and outside != 0
    userns = os.stat("/proc/self/ns/user").st_ino
    for name in ("mnt", "net"):
        with open(f"/proc/self/ns/{name}", "rb") as namespace:
            owner = fcntl.ioctl(namespace, 0xB701)  # Linux NS_GET_USERNS
            try:
                assert os.fstat(owner).st_ino == userns
            finally:
                os.close(owner)
    command("mount", "--make-rprivate", "/")
    for mount in ("/run", "/var/empty"):
        command("mount", "-t", "tmpfs", "-o", "mode=0755", "tmpfs", mount)
    command("ip", "link", "set", "lo", "up")


def main():
    isolate_host()
    HOME.mkdir(mode=0o755)
    tools = HOME / "code/tools"
    (tools / "tests").mkdir(parents=True)
    root = Path(__file__).resolve().parents[1]
    for path in ("deployment_assignment.py", "publication_ssh.py", "provider_provisioning.py",
                 "tests/publication_ssh_fixture.py"):
        shutil.copyfile(root / path, tools / path)
    handler = HOME / "entry.py"
    handler.write_text(f"import sys\nsys.path.insert(0, {str(HOME / 'code')!r})\n"
                       "from tools.tests.publication_ssh_fixture import forced\n"
                       "raise SystemExit(forced(sys.argv[1]))\n", encoding="ascii")
    passwd = HOME / "passwd"
    passwd.write_text(Path("/etc/passwd").read_text() + f"{OWNER}:x:31:31:fixture:{HOME}:/bin/sh\n")
    shadow = HOME / "shadow"
    shadow.write_text(f"{OWNER}::20000:0:99999:7:::\n", encoding="ascii")
    shadow.chmod(0o600)
    command("mount", "--bind", passwd, "/etc/passwd")
    command("mount", "--bind", shadow, "/etc/shadow")
    with TemporaryDirectory(prefix="rfpub-", dir="/run") as private:
        private = Path(private)
        store = AssignmentStore(private / "assignments", AssignmentPlan(
            SCOPE.namespace, SCOPE.incarnation, "ssh-fixture", 1, 3, 4096, 32,
        ))
        store.initialize()
        grant = store.debit(0, cutoff_ns=int((monotonic() + 15) * 10**9))
        grant.start_caller(lambda: None)
        scope = replace(SCOPE, commit=grant.commit)
        grant.bind_acknowledged(namespace=scope.namespace, incarnation=scope.incarnation,
                                attempt=scope.attempt, commit=scope.commit)
        (HOME / "scope").write_text(json.dumps(asdict(scope)), encoding="ascii")
        cases = ("good", "wrong-fence", "wrong-scope", "lost", "late", "repeat", "foreign")
        for name in (*cases, "host", "untrusted-host"):
            command("ssh-keygen", "-q", "-N", "", "-t", "ed25519", "-f", private / name)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            number = listener.getsockname()[1]
        authorized = HOME / "authorized"
        with authorized.open("w") as keys:
            for case in cases[:-1]:
                state = HOME / case
                state.mkdir(mode=0o700)
                os.chown(state, 31, 31)
                keys.write(f'restrict,command="{sys.executable} -I -S -B {handler} {case}" '
                           + (private / f"{case}.pub").read_text())
        for name in ("host", "untrusted-host"):
            (private / f"{name}-known").write_text(f"[127.0.0.1]:{number} "
                                                 + (private / f"{name}.pub").read_text())
        config = private / "sshd_config"
        config.write_text(f"""Port {number}
ListenAddress 127.0.0.1
HostKey {private}/host
PidFile {private}/pid
AuthorizedKeysFile {authorized}
AllowUsers {OWNER}
AuthenticationMethods publickey
StrictModes yes
PermitRootLogin no
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
DisableForwarding yes
PermitTTY no
PermitUserRC no
PermitUserEnvironment no
MaxSessions 1
""", encoding="ascii")
        sshd = shutil.which("sshd")
        with (private / "server-log").open("w+") as log:
            server = subprocess.Popen([sshd, "-D", "-e", "-f", config], stderr=log)
            try:
                # Ready once it accepts; a server that exits first fails the wait.
                while True:
                    assert server.poll() is None, "disposable SSH server exited"
                    with socket.socket() as probe:
                        if probe.connect_ex(("127.0.0.1", number)) == 0:
                            break
                    sleep(0.03)
                endpoint = SshEndpoint(Path(shutil.which("ssh")), "127.0.0.1", number, OWNER,
                                       private / "good", private / "host-known")
                refuses(PublicationPort(replace(endpoint, host_keys=private / "untrusted-host-known"), scope))
                refuses(PublicationPort(replace(endpoint, identity=private / "foreign"), scope))
                bad_command = subprocess.run([*endpoint.argv(), "echo", "NOT-A-PUBLICATION"], input=b"",
                                             capture_output=True, env={"LC_ALL": "C"})
                assert bad_command.returncode != 0 and not bad_command.stdout
                assert not (HOME / "good/ssh-spent").exists()
                port = PublicationPort.from_assignment(grant, endpoint, scope)
                assert port.publish({"fence": FENCE}, 12345, RECORD, until=monotonic() + 2)
                assert (HOME / "good/issued").read_text() == RECORD
                refuses(port)
                refuses(PublicationPort(endpoint, scope))  # remote durable spend, not just in-memory state
                wrong = replace(endpoint, identity=private / "wrong-fence")
                refuses(PublicationPort(wrong, scope), {"fence": {**FENCE, "epoch": 2}})
                assert not (HOME / "wrong-fence/issued").exists()
                wrong_scope = replace(endpoint, identity=private / "wrong-scope")
                refuses(PublicationPort(wrong_scope, replace(scope, database="unassigned")))
                assert not (HOME / "wrong-scope/issued").exists()
                for name in ("lost", "repeat", "late"):
                    refuses(PublicationPort(replace(endpoint, identity=private / name), scope))
                    assert (HOME / name / "issued").read_text() == RECORD
                print("PASS: pinned host/key, forced command, exact fence, fresh ACK only, remote spend, lost/late/repeat refusal")
            except BaseException:
                log.seek(0)
                print(log.read(), file=sys.stderr)
                raise
            finally:
                server.terminate()
                server.wait()


if __name__ == "__main__":
    main()
