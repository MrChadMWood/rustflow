"""Opt-in Linux role fixture; see docs/development/provider-upload-ipc.md."""

import os
import socket
import struct
import subprocess
import sys
from array import array
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

PROVIDER, CALLER, TASK = 1, 2, 3
FIXTURE_GID = 1
DATA = b"provider fixture\x00" * 5000
DIGEST = sha256(DATA)
VERSION = "fixture+1/="
EXCHANGE_SECONDS = 5


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def remaining(deadline):
    seconds = deadline - monotonic()
    check(seconds > 0, "fixture exchange deadline expired")
    return seconds


def check_namespace():
    instruction = "run as a non-root user with unshare --user --map-root-user --map-auto"
    check(sys.platform == "linux", "this fixture requires Linux")
    check(os.getresuid() == os.getresgid() == (0, 0, 0), instruction)
    for kind, ids in (("uid", (0, PROVIDER, CALLER, TASK)), ("gid", (0, FIXTURE_GID))):
        ranges = [
            tuple(map(int, line.split()))
            for line in Path(f"/proc/self/{kind}_map").read_text().splitlines()
        ]
        mapped = [
            outside + ident - inside
            for ident in ids
            for inside, outside, count in ranges
            if inside <= ident < inside + count
        ]
        check(
            len(mapped) == len(ids) and len(set(mapped)) == len(ids) and min(mapped) > 0,
            f"{instruction}; {kind}_map lacks distinct non-root mappings for {ids}: {ranges}",
        )


@contextmanager
def sealed_source():
    import fcntl

    fd = os.memfd_create("role-fixture", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        check(os.write(fd, DATA) == len(DATA), "short fixture memfd write")
        fcntl.fcntl(
            fd, 1033,  # F_ADD_SEALS: F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK
            0x0008 | 0x0004 | 0x0002,
        )
        yield fd
    finally:
        os.close(fd)


def check_peer(conn, expected_uid):
    layout = struct.Struct("=iII")
    pid, uid, gid = layout.unpack(
        conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, layout.size)
    )
    check(
        pid > 0 and (uid, gid) == (expected_uid, FIXTURE_GID),
        f"unexpected SO_PEERCRED {(pid, uid, gid)}; expected UID {expected_uid}",
    )


def run_role(scenario, side, uid, deadline):
    # The observer stages an unmodified copy from this checkout. This is the
    # actual upload API; neither authentication nor UID lookup is substituted.
    import provider_upload_ipc as ipc

    uid, deadline = int(uid), float(deadline)
    check(os.getresuid() == (uid,) * 3, f"{side} did not drop to UID {uid}")
    check(
        os.getresgid() == (FIXTURE_GID,) * 3 and not os.getgroups(),
        f"{side} has unexpected groups",
    )
    status_lines = Path("/proc/self/status").read_text().splitlines()
    status = dict(line.split(":", 1) for line in status_lines)
    check(
        all(int(status[key], 16) == 0 for key in ("CapPrm", "CapEff", "CapAmb")),
        f"{side} retained privilege at UID {uid}",
    )
    roles = ipc.DeploymentRoles(PROVIDER, CALLER, TASK)
    server_uid = TASK if scenario == "task_listener" else PROVIDER
    client_uid = TASK if scenario == "task_connects" else CALLER
    path = f"uid-{server_uid}/s"

    if side == "listener":
        calls = []

        def put(source, digest, count):
            data = b"".join(iter(lambda: source.read(65536), b""))
            calls.append((data, digest, count))
            return VERSION

        fd_baseline = set(os.listdir("/proc/self/fd"))
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
            listener.bind(path)
            os.chmod(path, 0o660)
            listener.listen(1)
            Path(f"uid-{server_uid}/ready").touch()
            listener.settimeout(remaining(deadline))
            conn, _ = listener.accept()
            with conn:
                check_peer(conn, client_uid)
                conn.settimeout(remaining(deadline))
                if scenario == "task_listener":
                    check(conn.recv(1) == b"", "caller sent data to task listener")
                else:
                    if scenario == "task_connects":
                        # Queue an upload before serving, so no callback cannot
                        # be explained by missing data or a normal receive timeout.
                        check(conn.recv(1, socket.MSG_PEEK) == b"R", "no queued request")
                    ipc.serve_upload_once(
                        conn, roles, byte_limit=len(DATA), deadline=deadline, put=put,
                    )
                    check(conn.fileno() == -1, "provider API did not close its socket")
        check(set(os.listdir("/proc/self/fd")) == fd_baseline, "listener leaked an fd")
        expected = [(DATA, f"sha256:{DIGEST.hexdigest()}", len(DATA))]
        check(
            calls == (expected if scenario == "trusted" else []),
            f"{scenario}: unexpected fake put calls or payload (count={len(calls)})",
        )
        return

    with sealed_source() as fd, socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as conn:
        conn.settimeout(remaining(deadline))
        conn.connect(path)
        check_peer(conn, server_uid)
        if scenario == "task_connects":
            # Intentionally do not use upload_once here: its local UID check
            # would prevent this test from reaching provider peer authentication.
            packet = struct.pack("!4s32sQ", b"RFU1", DIGEST.digest(), len(DATA))
            rights = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array("i", [fd]))]
            conn.settimeout(remaining(deadline))
            check(conn.sendmsg([packet], rights) == len(packet), "short task packet send")
            conn.settimeout(remaining(deadline))
            try:
                check(conn.recv(1) == b"", "provider replied to task upload")
            except ConnectionResetError:
                pass  # Linux may reset a closing socket with an unread request.
        else:
            reply = ipc.upload_once(
                conn, roles, source_fd=fd, digest=f"sha256:{DIGEST.hexdigest()}",
                count=len(DATA), deadline=deadline,
            )
            check(conn.fileno() == -1, "caller API did not close its socket")
            expected = (
                ipc.UploadReply(ipc.UploadStatus.STORED, VERSION)
                if scenario == "trusted" else ipc.UploadReply(ipc.UploadStatus.NOT_SENT)
            )
            check(reply == expected, f"{scenario}: expected {expected}, got {reply}")


@contextmanager
def child(scratch, scenario, side, uid, deadline):
    # chdir before setuid in Popen; /proc/self/cwd lets the role import the
    # staged files without traversing the host user's private home directory.
    bootstrap = (
        "import sys; sys.path.insert(0, '/proc/self/cwd'); "
        "from role_fixture import run_role; run_role(*sys.argv[1:])"
    )
    proc = subprocess.Popen(
        [sys.executable, "-I", "-S", "-B", "-c", bootstrap,
         scenario, side, str(uid), str(deadline)],
        cwd=scratch, user=uid, group=FIXTURE_GID, extra_groups=(),
        stdin=subprocess.DEVNULL, env={}, close_fds=True,
    )
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=2)


def exercise(scratch, scenario, server_uid, client_uid):
    deadline = monotonic() + EXCHANGE_SECONDS
    with ExitStack() as stack:
        server = stack.enter_context(child(scratch, scenario, "listener", server_uid, deadline))
        ready = scratch / f"uid-{server_uid}" / "ready"
        while not ready.exists():
            check(server.poll() is None, f"{scenario}: listener exited before readiness")
            sleep(min(0.01, remaining(deadline)))
        client = stack.enter_context(child(scratch, scenario, "connector", client_uid, deadline))
        for name, proc in (("connector", client), ("listener", server)):
            result = proc.wait(timeout=remaining(deadline))
            check(result == 0, f"{scenario}: {name} exited {result}")


def main():
    check_namespace()
    module = Path(__file__).resolve()
    for scenario, server, client in (
        ("trusted", PROVIDER, CALLER),
        ("task_connects", PROVIDER, TASK),
        ("task_listener", TASK, CALLER),
    ):
        with TemporaryDirectory(prefix=".provider-roles-", dir=".") as tmp:
            scratch = Path(tmp).resolve()
            with ExitStack() as cleanup:
                os.chown(scratch, 0, FIXTURE_GID)
                scratch.chmod(0o750)
                for origin, dest in (
                    (module, "role_fixture.py"),
                    (module.parent.parent / "provider_upload_ipc.py", "provider_upload_ipc.py"),
                ):
                    staged = scratch / dest
                    staged.write_bytes(origin.read_bytes())
                    staged.chmod(0o440)
                    os.chown(staged, 0, FIXTURE_GID)
                endpoint = scratch / f"uid-{server}"
                endpoint.mkdir(mode=0o750)
                endpoint.chmod(0o750)
                os.chown(endpoint, server, FIXTURE_GID)
                # Restore observer ownership for cleanup even after a child is killed.
                cleanup.callback(os.chown, endpoint, 0, FIXTURE_GID)
                exercise(scratch, scenario, server, client)
        print(f"PASS {scenario}: connector UID {client}, listener UID {server}", flush=True)


if __name__ == "__main__":
    main()
