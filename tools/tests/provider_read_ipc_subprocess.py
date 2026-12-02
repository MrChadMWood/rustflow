"""Local exact-read role check; see docs/development/provider-read-ipc.md."""

import io
import os
import socket
import struct
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory


def run_role(scenario, side, uid, deadline):
    import provider_upload_ipc as ipc
    import role_support as fixture

    uid, deadline = int(uid), float(deadline)
    fixture.check(os.getresuid() == (uid,) * 3, f"{side} did not drop to UID {uid}")
    fixture.check(os.getresgid() == (fixture.FIXTURE_GID,) * 3 and not os.getgroups(), "wrong groups")
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    fixture.check(all(int(status[name], 16) == 0 for name in ("CapPrm", "CapEff", "CapAmb")),
                  "role retained capabilities")
    roles = ipc.DeploymentRoles(fixture.PROVIDER, fixture.CALLER, fixture.TASK)
    server_uid = fixture.TASK if scenario == "task_listener" else fixture.PROVIDER
    client_uid = fixture.TASK if scenario == "task_connects" else fixture.CALLER
    path = f"uid-{server_uid}/s"
    digest, count, version = f"sha256:{fixture.DIGEST.hexdigest()}", len(fixture.DATA), fixture.VERSION
    baseline = set(os.listdir("/proc/self/fd"))

    if side == "listener":
        calls = []

        def get_exact(*identity):
            calls.append(identity)
            return ipc.ProviderRead(fixture.VERSION, io.BytesIO(fixture.DATA))

        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
            listener.bind(path)
            os.chmod(path, 0o660)
            listener.listen(1)
            Path(f"uid-{server_uid}/ready").touch()
            listener.settimeout(fixture.remaining(deadline))
            conn, _ = listener.accept()
            with conn:
                fixture.check_peer(conn, client_uid)
                conn.settimeout(fixture.remaining(deadline))
                if scenario == "task_listener":
                    fixture.check(conn.recv(1) == b"", "caller sent read request to task listener")
                else:
                    if scenario == "task_connects":
                        fixture.check(conn.recv(4, socket.MSG_PEEK) == b"RFG1", "no queued read request")
                    ipc.serve_provider_once(conn, roles, byte_limit=count, deadline=deadline,
                                            get_exact=get_exact)
                    fixture.check(conn.fileno() == -1, "provider did not close its socket")
        fixture.check(calls == ([(digest, count, version)] if scenario == "trusted" else []),
                      "unexpected exact GET calls")
    else:
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as conn:
            conn.settimeout(fixture.remaining(deadline))
            conn.connect(path)
            fixture.check_peer(conn, server_uid)
            if scenario == "task_connects":
                packet = struct.pack("!4s32sQ", b"RFG1", fixture.DIGEST.digest(), count) + version.encode()
                fixture.check(conn.send(packet) == len(packet), "short task packet send")
                conn.settimeout(fixture.remaining(deadline))
                try:
                    fixture.check(conn.recv(1) == b"", "provider replied to task read")
                except ConnectionResetError:
                    pass
            else:
                reply = ipc.read_exact_once(conn, roles, digest=digest, count=count,
                                            version_id=version, deadline=deadline)
                fixture.check(conn.fileno() == -1, "caller did not close its socket")
                if scenario == "trusted":
                    fixture.check(reply.fd is not None, "trusted read returned no descriptor")
                    try:
                        fixture.check(reply.status is ipc.ReadStatus.RECEIVED and reply.version_id == version,
                                      "trusted caller did not receive exact version")
                        fixture.check(not os.get_inheritable(reply.fd), "read descriptor is inheritable")
                        fixture.check(os.pread(reply.fd, count + 1, 0) == fixture.DATA, "wrong bytes")
                    finally:
                        os.close(reply.fd)
                else:
                    fixture.check(reply == ipc.ReadReply(ipc.ReadStatus.UNVERIFIED), "task reply was trusted")
    fixture.check(set(os.listdir("/proc/self/fd")) == baseline, f"{side} leaked an fd")


def main():
    from tools.tests import provider_upload_ipc_subprocess as fixture

    fixture.check_namespace()
    module = Path(__file__).resolve()
    for scenario, server, client in (
        ("trusted", fixture.PROVIDER, fixture.CALLER),
        ("task_connects", fixture.PROVIDER, fixture.TASK),
        ("task_listener", fixture.TASK, fixture.CALLER),
    ):
        with TemporaryDirectory(prefix=".provider-read-roles-", dir=".") as tmp:
            scratch = Path(tmp).resolve()
            with ExitStack() as cleanup:
                os.chown(scratch, 0, fixture.FIXTURE_GID)
                scratch.chmod(0o750)
                for origin, name in (
                    (module, "role_fixture.py"),
                    (Path(fixture.__file__), "role_support.py"),
                    (module.parent.parent / "provider_upload_ipc.py", "provider_upload_ipc.py"),
                ):
                    staged = scratch / name
                    staged.write_bytes(origin.read_bytes())
                    staged.chmod(0o440)
                    os.chown(staged, 0, fixture.FIXTURE_GID)
                endpoint = scratch / f"uid-{server}"
                endpoint.mkdir(mode=0o750)
                endpoint.chmod(0o750)
                os.chown(endpoint, server, fixture.FIXTURE_GID)
                cleanup.callback(os.chown, endpoint, 0, fixture.FIXTURE_GID)
                fixture.exercise(scratch, scenario, server, client)
        print(f"PASS read {scenario}: connector UID {client}, listener UID {server}", flush=True)


if __name__ == "__main__":
    main()
