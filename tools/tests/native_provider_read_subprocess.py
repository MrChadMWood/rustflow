"""Opt-in native-to-Python provider interoperability under real Linux role UIDs."""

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

    upload = case.startswith("upload-")
    wrong_peer = case in ("wrong-peer", "upload-wrong-peer")
    verify_upload = case in ("upload-verified", "upload-corrupt")
    uid = role.TASK if wrong_peer else role.PROVIDER
    role.check(os.getresuid() == (uid,) * 3, "wrong listener credentials")
    gets, puts, versions = [], [], {}
    fd_baseline = set(os.listdir("/proc/self/fd"))

    def put(source, digest, count):
        data = b"".join(iter(lambda: source.read(65536), b""))
        puts.append((data, digest, count))
        versions[(digest, count, role.VERSION)] = data
        if case == "upload-unknown":
            raise RuntimeError("fake write took effect but acknowledgement was lost")
        return role.VERSION

    def get_exact(*identity):
        gets.append(identity)
        if case == "missing":
            return ipc.ReadStatus.MISSING
        data = versions[identity] if upload else role.DATA
        if case in ("corrupt", "upload-corrupt"):
            data = b"!" + data[1:]
        return ipc.ProviderRead(role.VERSION, io.BytesIO(data))

    path = "endpoint/socket"
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        server.settimeout(role.remaining(deadline))
        server.bind(path)
        os.chmod(path, 0o660)
        server.listen(1)
        Path("endpoint/ready").touch()
        for _ in range(2 if verify_upload else 1):
            server.settimeout(role.remaining(deadline))
            conn, _ = server.accept()
            with conn:
                role.check_peer(conn, role.CALLER)
                if wrong_peer:
                    conn.settimeout(role.remaining(deadline))
                    role.check(conn.recv(1) == b"", "native client disclosed data to wrong peer")
                else:
                    ipc.serve_provider_once(
                        conn,
                        ipc.DeploymentRoles(role.PROVIDER, role.CALLER, role.TASK),
                        byte_limit=len(role.DATA),
                        deadline=deadline,
                        put=put if upload else None,
                        get_exact=get_exact if verify_upload or not upload else None,
                    )
    expected = (f"sha256:{role.DIGEST.hexdigest()}", len(role.DATA), role.VERSION)
    expected_gets = [expected] if verify_upload or not (upload or wrong_peer) else []
    expected_puts = (
        [(role.DATA, *expected[:2])] if verify_upload or case == "upload-unknown" else []
    )
    role.check(gets == expected_gets, "wrong exact GETs")
    role.check(puts == expected_puts, "wrong fake puts or payload")
    role.check(set(os.listdir("/proc/self/fd")) == fd_baseline, "listener leaked an fd")


def main(binary, mode="read"):
    from tools.tests import provider_upload_ipc_subprocess as role

    role.check_namespace()
    fixture = Path(__file__).resolve()
    cases = {
        "read": ("verified", "corrupt", "missing", "wrong-peer"),
        "upload": (
            "upload-verified", "upload-corrupt", "upload-rejected", "upload-unknown",
            "upload-wrong-peer",
        ),
    }[mode]
    test = "provider_native_upload_role" if mode == "upload" else "provider_native_role"
    for case in cases:
        uid = role.TASK if case.endswith("wrong-peer") else role.PROVIDER
        with TemporaryDirectory(prefix=f".native-provider-{mode}-", dir=".") as directory:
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
                    ["/proc/self/cwd/client", "--ignored", "--exact", test],
                    role.CALLER,
                    {"NATIVE_PROVIDER_FIXTURE_CASE": case,
                     "NATIVE_PROVIDER_FIXTURE_ENDPOINT": "/proc/self/cwd/endpoint/socket"},
                )
                for child in (native, provider):
                    role.check(child.wait(timeout=role.remaining(deadline)) == 0, f"{case} failed")
        print(f"PASS native provider {case}: caller UID {role.CALLER}, listener UID {uid}")


if __name__ == "__main__":
    main(Path(sys.argv[1]), *sys.argv[2:])
