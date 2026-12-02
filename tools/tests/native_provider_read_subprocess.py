"""Opt-in native-to-Python read interoperability under real Linux role UIDs."""

import io
import os
import shutil
import socket
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep


def listener(case, deadline):
    import provider_upload_ipc as ipc
    import role_support as role

    uid = role.TASK if case == "wrong-peer" else role.PROVIDER
    role.check(os.getresuid() == (uid,) * 3, "wrong listener credentials")
    calls = []

    def get_exact(*identity):
        calls.append(identity)
        if case == "missing":
            return ipc.ReadStatus.MISSING
        data = role.DATA if case == "verified" else b"!" + role.DATA[1:]
        return ipc.ProviderRead(role.VERSION, io.BytesIO(data))

    path = "endpoint/socket"
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        server.settimeout(role.remaining(deadline))
        server.bind(path)
        os.chmod(path, 0o660)
        server.listen(1)
        Path("endpoint/ready").touch()
        conn, _ = server.accept()
        with conn:
            role.check_peer(conn, role.CALLER)
            if case == "wrong-peer":
                conn.settimeout(role.remaining(deadline))
                role.check(conn.recv(1) == b"", "native client disclosed data to wrong peer")
            else:
                ipc.serve_provider_once(
                    conn,
                    ipc.DeploymentRoles(role.PROVIDER, role.CALLER, role.TASK),
                    byte_limit=len(role.DATA),
                    deadline=deadline,
                    get_exact=get_exact,
                )
    expected = (f"sha256:{role.DIGEST.hexdigest()}", len(role.DATA), role.VERSION)
    role.check(calls == ([] if case == "wrong-peer" else [expected]), "wrong exact GETs")


def main(binary):
    from tools.tests import provider_upload_ipc_subprocess as role

    role.check_namespace()
    fixture = Path(__file__).resolve()
    for case in ("verified", "corrupt", "missing", "wrong-peer"):
        uid = role.TASK if case == "wrong-peer" else role.PROVIDER
        with TemporaryDirectory(prefix=".native-provider-read-", dir=".") as directory:
            scratch = Path(directory)
            os.chown(scratch, 0, role.FIXTURE_GID)
            scratch.chmod(0o750)
            for source, name, mode in (
                (fixture, "fixture.py", 0o440),
                (Path(role.__file__), "role_support.py", 0o440),
                (fixture.parents[1] / "provider_upload_ipc.py", "provider_upload_ipc.py", 0o440),
                (binary, "client", 0o550),
            ):
                dest = scratch / name
                shutil.copyfile(source, dest)
                os.chown(dest, 0, role.FIXTURE_GID)
                dest.chmod(mode)
            endpoint = scratch / "endpoint"
            endpoint.mkdir(mode=0o750)
            os.chown(endpoint, uid, role.FIXTURE_GID)
            deadline = monotonic() + role.EXCHANGE_SECONDS
            bootstrap = (
                "import sys; sys.path.insert(0, '/proc/self/cwd'); "
                "from fixture import listener; listener(sys.argv[1], float(sys.argv[2]))"
            )
            with ExitStack() as cleanup:
                cleanup.callback(os.chown, endpoint, 0, role.FIXTURE_GID)

                def spawn(argv, uid, env):
                    child = subprocess.Popen(
                        argv, cwd=scratch, user=uid, group=role.FIXTURE_GID,
                        extra_groups=(), stdin=subprocess.DEVNULL, env=env, close_fds=True,
                    )

                    def stop():
                        if child.poll() is None:
                            child.kill()
                        child.wait(timeout=2)

                    cleanup.callback(stop)
                    return child

                provider = spawn(
                    [sys.executable, "-I", "-S", "-B", "-c", bootstrap, case, str(deadline)],
                    uid,
                    {},
                )
                while not (endpoint / "ready").exists():
                    role.check(provider.poll() is None, "listener exited before readiness")
                    sleep(min(0.01, role.remaining(deadline)))
                native = spawn(
                    ["/proc/self/cwd/client", "--ignored", "--exact", "provider_native_role"],
                    role.CALLER,
                    {"NATIVE_PROVIDER_FIXTURE_CASE": case,
                     "NATIVE_PROVIDER_FIXTURE_ENDPOINT": "/proc/self/cwd/endpoint/socket"},
                )
                for child in (native, provider):
                    role.check(child.wait(timeout=role.remaining(deadline)) == 0, f"{case} failed")
        print(f"PASS native provider read {case}: caller UID {role.CALLER}, listener UID {uid}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
