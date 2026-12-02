"""Opt-in native-to-Python provider interoperability under real Linux role UIDs."""

import io
import os
import select
import shutil
import socket
import struct
import subprocess
import sys
from contextlib import ExitStack
from hashlib import sha256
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
    stage = case.startswith("upload-stage-")
    wrong_peer = case.endswith("wrong-peer")
    verify_upload = case in (
        "upload-verified", "upload-corrupt", "upload-stage-zero", "upload-stage-prefix",
        "upload-stage-cap", "upload-stage-corrupt",
    )
    payload = b"" if case == "upload-stage-zero" else role.DATA
    digest = sha256(payload)
    uid = role.TASK if wrong_peer else role.PROVIDER
    role.check(os.getresuid() == (uid,) * 3, "wrong listener credentials")
    gets, puts, versions = [], [], {}
    fd_baseline = set(os.listdir("/proc/self/fd"))

    def put(source, digest, count):
        data = b"".join(iter(lambda: source.read(65536), b""))
        puts.append((data, digest, count))
        versions[(digest, count, role.VERSION)] = data
        if case in ("upload-unknown", "upload-stage-unknown"):
            raise RuntimeError("fake write took effect but acknowledgement was lost")
        return role.VERSION

    def get_exact(*identity):
        gets.append(identity)
        if case == "missing":
            return ipc.ReadStatus.MISSING
        data = versions[identity] if upload else role.DATA
        if case in ("corrupt", "upload-corrupt", "upload-stage-corrupt"):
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
                        byte_limit=len(payload) - (case == "upload-stage-refused"),
                        deadline=deadline,
                        put=put if upload else None,
                        get_exact=get_exact if verify_upload or not upload else None,
                    )
        if stage:
            # Keep listening through caller exit, even for unknown PUT.
            while not (endpoint / "caller-done").exists():
                pending, _, _ = select.select([server], [], [], min(0.01, role.remaining(deadline)))
                role.check(not pending, "stage bridge repeated an exchange")
            role.check(not select.select([server], [], [], 0)[0], "stage bridge repeated an exchange")
    expected = (f"sha256:{digest.hexdigest()}", len(payload), role.VERSION)
    expected_gets = [expected] if verify_upload or not (upload or wrong_peer) else []
    expected_puts = (
        [(payload, *expected[:2])]
        if verify_upload or case in ("upload-unknown", "upload-stage-unknown") else []
    )
    role.check(gets == expected_gets, "wrong exact GETs")
    role.check(puts == expected_puts, "wrong fake puts or payload")
    role.check(set(os.listdir("/proc/self/fd")) == fd_baseline, "listener leaked an fd")


SUPERVISED_CASES = (
    "supervised-verified", "supervised-corrupt", "supervised-missing", "supervised-blocked",
)
FENCED_CASES = (*SUPERVISED_CASES, "supervised-stale")


def main(binary, mode="read", workspace=None, pg_fd=None):
    from tools.tests import provider_upload_ipc_subprocess as role

    role.check_namespace()
    fixture = Path(__file__).resolve()
    cases = {
        "read": ("verified", "corrupt", "missing", "wrong-peer"),
        "upload": (
            "upload-verified", "upload-corrupt", "upload-rejected", "upload-unknown",
            "upload-wrong-peer",
        ),
        "supervised": SUPERVISED_CASES,
        "fenced": FENCED_CASES,
        "stage": (
            "upload-stage-zero", "upload-stage-prefix", "upload-stage-cap", "upload-stage-corrupt",
            "upload-stage-refused", "upload-stage-unknown", "upload-stage-wrong-peer",
        ),
        "cleanup": ("cleanup-sequential", "cleanup-unknown", "cleanup-withheld", "cleanup-mismatch"),
    }[mode]
    supervised = mode in ("supervised", "fenced")
    test = {
        "read": "provider_native_role",
        "upload": "provider_native_upload_role",
        "supervised": "provider_native_upload_role",
        "fenced": "fenced_native_caller",
        "stage": "runner::object_io::provider::tests::stage_native_caller",
        "cleanup": "runner::object_io::provider::tests::cleanup_native_caller",
    }[mode]
    pg_fd = None if pg_fd is None else int(pg_fd)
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
        if supervised or mode == "cleanup":
            stage_supervised(scratch, fixture.parents[1], role)
        for index, case in enumerate(cases):
            if mode == "cleanup":
                run_cleanup_case(scratch, role, test, case)
            else:
                run_case(scratch, role, test, case, supervised, workspace, pg_fd, index)


def run_cleanup_case(scratch, role, test, case):
    """Fixture provisioner: exclusive listener and direct bootstrap parent."""
    endpoint = scratch / case / "endpoint"
    endpoint.mkdir(parents=True)
    (endpoint / "retained-input").write_bytes(role.DATA)
    os.chown(endpoint, role.PROVIDER, role.FIXTURE_GID)
    endpoint.chmod(0o750)
    deadline = monotonic() + 12
    setup = (
        "import sys; sys.path.insert(0, '/proc/self/cwd'); "
        "sys.path.append('/proc/self/cwd/deps'); "
        "from tools.tests.native_provider_supervised import listener; "
        "listener(sys.argv[1], sys.argv[2], float(sys.argv[3]), cleanup_owner=True)"
    )

    def stop(process):
        if process.poll() is None:
            process.kill()
        process.wait(timeout=2)

    with ExitStack() as cleanup:
        cleanup.callback(os.chown, endpoint, 0, role.FIXTURE_GID)
        owner, caller = socket.socketpair()
        cleanup.enter_context(owner)
        with caller:
            native = subprocess.Popen(
                ["/proc/self/cwd/client", "--ignored", "--exact", test, "--nocapture"],
                cwd=scratch, user=role.CALLER, group=role.FIXTURE_GID, extra_groups=(),
                stdin=caller, env={"NATIVE_PROVIDER_FIXTURE_CASE": case},
            )
        cleanup.callback(stop, native)
        steps = {"cleanup-sequential": b"GPG", "cleanup-mismatch": b"GP"}.get(case, b"P")
        layout = struct.Struct("!Qc")
        for sequence, op in enumerate(steps, start=1):
            frame = bytearray()
            while len(frame) < layout.size:
                owner.settimeout(role.remaining(deadline))
                chunk = owner.recv(layout.size - len(frame))
                role.check(chunk, "caller closed before the exchange start")
                frame.extend(chunk)
            role.check(frame == layout.pack(sequence, bytes([op])), "wrong attempt exchange start")
            step = "get" if op == ord("G") else "put"
            for suffix in ("", ".ready", ".trace"):
                (endpoint / (step + suffix)).unlink(missing_ok=True)
            provider = subprocess.Popen(
                [sys.executable, "-I", "-S", "-B", "-c", setup, case, step, str(deadline)],
                cwd=scratch, user=role.PROVIDER, group=role.FIXTURE_GID, extra_groups=(),
                stdin=subprocess.DEVNULL, env={},
            )
            try:
                while not (endpoint / (step + ".ready")).exists():
                    role.check(provider.poll() is None, "bootstrap exited before readiness")
                    sleep(min(0.01, role.remaining(deadline)))
                owner.sendall(layout.pack(sequence, b"R"))
                # The trusted program exits zero only after the private
                # listener has closed and the pidfd-supervised child is reaped.
                role.check(provider.wait(timeout=role.remaining(deadline)) == 0, "bootstrap not clean")
            finally:
                stop(provider)
            if case != "cleanup-withheld":
                terminal_sequence = sequence - 1 if case == "cleanup-mismatch" and sequence == 2 else sequence
                owner.sendall(layout.pack(terminal_sequence, b"T"))

        # Leave the owner channel live to distinguish withheld proof from EOF;
        # observe the remainder through caller exit and reject any repeat.
        owner.settimeout(role.remaining(deadline))
        role.check(owner.recv(1) == b"", "native caller attempted another exchange")
        role.check(native.wait(timeout=role.remaining(deadline)) == 0, f"native {case} failed")
    print(f"PASS native provider {case}: {len(steps)} owned boots, no extra exchange", flush=True)


def run_case(scratch, role, test, case, supervised, workspace, pg_fd, index):
    uid = role.TASK if case.endswith("wrong-peer") else role.PROVIDER
    cwd = scratch / case
    cwd.mkdir()
    endpoint = cwd / "endpoint"
    endpoint.mkdir(mode=0o750)
    os.chown(endpoint, uid, role.FIXTURE_GID)
    deadline = monotonic() + (20 if pg_fd is not None else 12 if supervised else role.EXCHANGE_SECONDS)
    path_setup = "import sys; sys.path.insert(0, '/proc/self/cwd'); "
    if supervised:
        bootstrap = (
            path_setup + "sys.path.append('/proc/self/cwd/deps'); "
            "from tools.tests.native_provider_supervised import listener; "
            "listener(sys.argv[1], sys.argv[3], float(sys.argv[2]), sys.argv[4] or None)"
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
    if pg_fd is not None:
        env["NATIVE_PROVIDER_FIXTURE_PG_FD"] = str(pg_fd)
        env["NATIVE_PROVIDER_FIXTURE_PG_DB"] = f"fenced_{index}"

    with ExitStack() as cleanup:
        cleanup.callback(os.chown, endpoint, 0, role.FIXTURE_GID)

        def spawn(argv, uid, env, *, pass_fds=()):
            child = subprocess.Popen(
                argv, cwd=scratch, user=uid, group=role.FIXTURE_GID,
                extra_groups=(), stdin=subprocess.DEVNULL, env=env, pass_fds=pass_fds,
            )

            def stop():
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=2)

            cleanup.callback(stop)
            return child

        providers = []
        for step in steps:
            provider = spawn([
                sys.executable, "-I", "-S", "-B", "-c", bootstrap,
                case, str(deadline), step, workspace or "",
            ], uid, {})
            providers.append(provider)
            ready = endpoint / (f"{step}.ready" if supervised else "ready")
            while not ready.exists():
                role.check(provider.poll() is None, f"{step} listener exited before readiness")
                sleep(min(0.01, role.remaining(deadline)))
        native = spawn(
            ["/proc/self/cwd/client", "--ignored", "--exact", test, "--nocapture"],
            role.CALLER, env, pass_fds=() if pg_fd is None else (pg_fd,),
        )
        role.check(native.wait(timeout=role.remaining(deadline)) == 0, f"native {case} failed")
        if supervised or case.startswith("upload-stage-"):
            (endpoint / "caller-done").touch()
        for provider in providers:
            role.check(provider.wait(timeout=role.remaining(deadline)) == 0, f"provider {case} failed")
    print(f"PASS native provider {case}: caller UID {role.CALLER}, listener UID {uid}", flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]), *sys.argv[2:])
