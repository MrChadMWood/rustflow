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


def stage_supervised(scratch, tools, role):
    import fcntl
    import signal

    for module, names in (
        (fcntl, "F_ADD_SEALS F_GET_SEALS F_SEAL_WRITE F_SEAL_GROW F_SEAL_SHRINK F_SEAL_SEAL"),
        (os, "memfd_create pidfd_open P_PIDFD"),
        (signal, "pidfd_send_signal"),
    ):
        missing = [name for name in names.split() if not hasattr(module, name)]
        role.check(not missing, f"helper {sys.version.split()[0]} lacks {module.__name__}: {missing}")
    deps = os.environ.get("NATIVE_PROVIDER_FIXTURE_DEPS")
    role.check(deps and Path(deps).is_dir(), "set NATIVE_PROVIDER_FIXTURE_DEPS to a trusted Botocore package directory")
    shutil.copytree(deps, scratch / "deps")
    for name in (
        "provider_upload_ipc.py", "s3_provider.py", "s3_provider_ipc.py",
        "s3_provider_supervisor.py", "tests/s3_provider_offline.py",
        "tests/native_provider_supervised.py",
    ):
        dest = scratch / "tools" / name
        dest.parent.mkdir(exist_ok=True)
        shutil.copyfile(tools / name, dest)
        dest.chmod(0o444)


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

    endpoint = Path(case) / "endpoint"
    path = str(endpoint / "socket")
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        server.settimeout(role.remaining(deadline))
        server.bind(path)
        os.chmod(path, 0o660)
        server.listen(1)
        (endpoint / "ready").touch()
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
        "supervised": (
            "supervised-verified", "supervised-corrupt", "supervised-missing", "supervised-blocked",
        ),
    }[mode]
    supervised = mode == "supervised"
    test = "provider_native_role" if mode == "read" else "provider_native_upload_role"
    with TemporaryDirectory(prefix=f".native-provider-{mode}-", dir=".") as directory:
        scratch = Path(directory)
        os.chown(scratch, 0, role.FIXTURE_GID)
        scratch.chmod(0o750)
        for source, name, permissions in (
            (fixture, "fixture.py", 0o440),
            (Path(role.__file__), "role_support.py", 0o440),
            (fixture.parents[1] / "provider_upload_ipc.py", "provider_upload_ipc.py", 0o440),
            (binary, "client", 0o550),
        ):
            dest = scratch / name
            shutil.copyfile(source, dest)
            os.chown(dest, 0, role.FIXTURE_GID)
            dest.chmod(permissions)
        if supervised:
            stage_supervised(scratch, fixture.parents[1], role)
        for case in cases:
            run_case(scratch, role, test, case, supervised)


def run_case(scratch, role, test, case, supervised):
    uid = role.TASK if case.endswith("wrong-peer") else role.PROVIDER
    cwd = scratch / case
    cwd.mkdir()
    endpoint = cwd / "endpoint"
    endpoint.mkdir(mode=0o750)
    os.chown(endpoint, uid, role.FIXTURE_GID)
    deadline = monotonic() + (12 if supervised else role.EXCHANGE_SECONDS)
    path_setup = "import sys; sys.path.insert(0, '/proc/self/cwd'); "
    if supervised:
        bootstrap = (
            path_setup + "sys.path.append('/proc/self/cwd/deps'); "
            "from tools.tests.native_provider_supervised import listener; "
            "listener(sys.argv[1], sys.argv[3], float(sys.argv[2]))"
        )
        steps = ("put",) if case == "supervised-blocked" else ("put", "get")
    else:
        bootstrap = path_setup + "from fixture import listener; listener(sys.argv[1], float(sys.argv[2]))"
        steps = ("socket",)
    env = {
        "NATIVE_PROVIDER_FIXTURE_CASE": case,
        "NATIVE_PROVIDER_FIXTURE_ENDPOINT": f"/proc/self/cwd/{case}/endpoint/{steps[0]}",
    }
    if len(steps) == 2:
        env["NATIVE_PROVIDER_FIXTURE_READ_ENDPOINT"] = f"/proc/self/cwd/{case}/endpoint/get"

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

        providers = []
        for step in steps:
            provider = spawn(
                [sys.executable, "-I", "-S", "-B", "-c", bootstrap, case, str(deadline), step],
                uid, {},
            )
            providers.append(provider)
            ready = endpoint / (f"{step}.ready" if supervised else "ready")
            while not ready.exists():
                role.check(provider.poll() is None, f"{step} listener exited before readiness")
                sleep(min(0.01, role.remaining(deadline)))
        native = spawn(
            ["/proc/self/cwd/client", "--ignored", "--exact", test, "--nocapture"],
            role.CALLER, env,
        )
        role.check(native.wait(timeout=role.remaining(deadline)) == 0, f"native {case} failed")
        if supervised:
            (endpoint / "caller-done").touch()
        for provider in providers:
            role.check(provider.wait(timeout=role.remaining(deadline)) == 0, f"provider {case} failed")
    print(f"PASS native provider {case}: caller UID {role.CALLER}, listener UID {uid}", flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]), *sys.argv[2:])
