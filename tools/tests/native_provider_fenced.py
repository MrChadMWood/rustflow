"""Launch the supervised role fixture with a disposable PostgreSQL socket."""

import os
import shutil
import socket
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from tools.tests.native_provider_read_subprocess import ATTEMPT_FENCED_CASES, FENCED_CASES


def peer_auth(journey, namespace, ssh):
    """Map kernel identities, never a password, in the disposable cluster."""
    mapping = subprocess.check_output([*namespace, "cat", "/proc/self/uid_map"],
                                      text=True, timeout=5)
    def outside(uid):
        return next(host + uid - inner for inner, host, count in
                    (map(int, line.split()) for line in mapping.splitlines())
                    if inner <= uid < inner + count)

    from tools.tests.provider_upload_ipc_subprocess import CALLER, PROVIDER, TASK
    owner, caller = outside(0), outside(CALLER)
    publisher = outside(31) if ssh else owner
    if len({0, owner, caller, outside(PROVIDER), outside(TASK)}) != 5:
        raise RuntimeError("deployment, native caller, provider, task and container root must differ")
    journey.command("install disposable PostgreSQL peer identities", [
        *journey.docker, "exec", journey.name, "sh", "-ec", '''
        for uid in "$@"; do
            if ! getent passwd "$uid" >/dev/null; then
                echo "rf_peer_$uid:x:$uid:65534::/nonexistent:/bin/false" >> /etc/passwd
            fi
        done
        name() { getent passwd "$1" | cut -d: -f1; }
        printf 'rf_peer root postgres\nrf_peer %s postgres\nrf_peer %s rf_publisher\nrf_peer %s rf_native\nrf_peer %s rf_discovery\n' \
            "$(name "$1")" "$(name "$3")" "$(name "$2")" "$(name "$2")" > "$PGDATA/pg_ident.conf"
        printf 'rf_peer %s rf_replacement\n' "$(name "$3")" >> "$PGDATA/pg_ident.conf"
        printf 'local all all peer map=rf_peer\n' > "$PGDATA/pg_hba.conf"
        gosu postgres pg_ctl -D "$PGDATA" reload
        ''', "roles", str(owner), str(caller), str(publisher),
    ], timeout=5)


def main(binary, workspace, mode="fenced"):
    # Share the existing local-Docker, socket-only fixture without invoking any
    # installed-preview tests or passing a caller-supplied DB address.
    root = Path(__file__).resolve().parents[2]
    from tools.tests import native_recovery_reserve as reserve
    from tools.tests import installed_shared_restart as restart

    native_reserve = reserve.enabled()
    restart_case = os.environ.get(restart.FLAG)
    if restart_case is not None:
        assert restart_case == "1" and os.environ.get("RF_M201_INSTALLED_WORKER") and not native_reserve
    if os.environ.get("RF_M201_INSTALLED_WORKER"):
        from tools.tests.installed_shared_preflight import check_artifact, preflight
        import json

        assert mode == "replacement-ssh-tls-https"
        build_source = root
        composed = os.environ.get("RF_M201_COMPOSED_BUILD_SOURCE")
        if composed is not None:
            assert restart_case
            build_source = Path(composed).resolve(strict=True)
            commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
            assert os.environ["RF_M201_RESTART_DRIVER_SOURCE"] == commit
            assert not subprocess.check_output(["git", "status", "--porcelain"], cwd=root)
            changes = subprocess.check_output(["git", "diff", "--name-only", os.environ["RF_M201_SOURCE"], commit],
                                              cwd=root, text=True).splitlines()
            fixture_drivers = {
                "tools/tests/installed_shared_restart.py", "tools/tests/installed_shared_worker.py",
                "tools/tests/native_provider_fenced.py", "tools/tests/native_provider_supervised.py",
                "tools/tests/versioned_https_fixture.py", "tools/db_host_owner.py",
            }
            registrar = {
                "crates/flow-cli/Cargo.toml", "crates/flow-cli/src/bin/flow-db-host-registration.rs",
                "crates/flow-cli/src/bin/local_preview/runner.rs",
                *("crates/flow-cli/src/bin/local_preview/" + name for name in (
                    "db_host_registration.rs", "db_host_native_owner.rs", "db_host_custody.rs",
                    "db_host_retained_owner.rs", "registrar.rs", "plan_invocation.rs",
                    "placement.rs", "placement/config.rs", "recovery/prepared_ordinary.rs",
                    "recovery/prepared_ordinary/record.rs",
                )),
                "crates/flow-store-postgres/Cargo.toml",
                "crates/flow-store-postgres/src/owned_control.rs",
                "crates/flow-store-postgres/src/owned_control/db_host_registration.rs",
            }
            allowed = fixture_drivers | registrar | {"README.md", "tools/public_docs.py"}
            unexpected = [path for path in changes if path not in allowed and not path.startswith("docs/")]
            assert not unexpected, f"Unreviewed composed source changes: {unexpected}"
            print(f"Composed installed restart driver: {commit}", flush=True)
        observed = preflight(build_source, binary)
        if restart_case:
            run_root = Path(os.environ["RF_M201_RUN_ROOT"])
            registrar, digest = check_artifact(os.environ, "RF_M201_INSTALLED_REGISTRAR", run_root, executable=True)
            assert registrar == run_root / "install/bin/flow-db-host-registration"
            source = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
            assert source == os.environ["RF_M201_REGISTRAR_SOURCE"]
            observed["flow-db-host-registration"] = {"sha256": digest, "source": source}
        print("Successor fixture inputs: " + json.dumps(observed, sort_keys=True), flush=True)
    if native_reserve:
        reserve.psql_path()
        if not shutil.which("stdbuf"):
            raise ValueError("native reserve fixture requires stock stdbuf")
    sys.path.insert(0, str(root / "tests/installed"))
    from postgres_preview import Journey
    from preview_matrix import POSTGRES_IMAGE

    docker = shutil.which("docker")
    if docker is None:
        raise RuntimeError("local Docker with cached postgres:16.4 is required")
    databases = {"fenced": len(FENCED_CASES), "attempt-fenced": len(ATTEMPT_FENCED_CASES),
                 "claim-commit-lost": 1, "claim-commit-deadline": 1, "replacement": 1,
                 "replacement-publication-lost": 1, "replacement-assignment-mismatch": 1,
                 "replacement-assignment-ambiguous": 1, "replacement-ssh": 1,
                 "replacement-ssh-lost": 1, "replacement-ssh-tls": 1,
                 "replacement-ssh-tls-lost": 1, "replacement-ssh-tls-https": 1,
                 "replacement-ssh-tls-https-lost": 1}[mode]
    if native_reserve:
        class ReserveJourney(Journey):
            def command(self, label, args, **kwargs):
                if label == "start disposable PostgreSQL 16":
                    args = [*args[:-1], reserve.server_script(args[-1])]
                return super().command(label, args, **kwargs)
        Journey = ReserveJourney
    if restart_case:
        Journey = restart.supervised_journey(Journey)
    with TemporaryDirectory(prefix="rf-fenced-") as directory:
        journey = Journey(Path(directory).resolve(), Path(docker).resolve())
        namespace = ("unshare", "--user", "--map-root-user", "--map-auto", "--net")
        ssh = mode.startswith("replacement-ssh")
        tls = mode.startswith("replacement-ssh-tls")
        with journey.server(POSTGRES_IMAGE, expected_major=16, namespace_loopback=tls,
                            persistent=bool(restart_case)) as version:
            if version != "160004":
                raise RuntimeError(f"expected PostgreSQL 16.4, got {version}")
            for index in range(databases):
                journey.sql("postgres", f"CREATE DATABASE fenced_{index}")
            if mode.startswith("replacement"):
                journey.command("cap disposable PostgreSQL", [
                    *journey.docker, "update", "--cpus=1", "--memory=320m",
                    "--memory-swap=320m", journey.name,
                ], timeout=5)
                peer_auth(journey, namespace, ssh)
            if tls:
                from tools.tests.publication_tls_fixture import configure

                tls_directory = configure(journey, native_reserve=native_reserve)
            # Keep the host's 0700 parent intact. Pass just the directory FD
            # across unshare, then only to the native caller (not the provider).
            fd = os.open(journey.socket, os.O_PATH | os.O_DIRECTORY | os.O_CLOEXEC)
            try:
                with ExitStack() as stack:
                    https_env = {}
                    if "-https" in mode:
                        from tools.tests.versioned_https_fixture import server

                        https = stack.enter_context(server(journey, tls_directory, workspace))
                        https_env["RF_M201_HTTPS_DIRECTORY"] = str(https)
                    command = [
                            *namespace, *(["--mount", "--pid", "--fork", "--kill-child"] if ssh else []),
                            sys.executable, "-B", "-m", "tools.tests.native_provider_read_subprocess",
                            binary, mode, workspace, str(fd),
                    ]
                    env = {**os.environ, **https_env, **({"RF_M201_SSH_SOCKET": str(journey.socket)} if ssh else {}),
                           **({"RF_M201_TLS_DIRECTORY": str(tls_directory)} if tls else {})}
                    if not restart_case:
                        subprocess.run(command, cwd=root, pass_fds=(fd,), check=True, timeout=55, env=env)
                    else:
                        host, operator = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
                        with host, operator:
                            env["RF_M201_RESTART_FD"] = str(operator.fileno())
                            with subprocess.Popen(command, cwd=root, pass_fds=(fd, operator.fileno()), env=env) as child:
                                operator.close()
                                try:
                                    restart.Supervisor(journey, tls_directory, https).serve(host)
                                    if child.wait(timeout=55):
                                        raise RuntimeError("installed restart journey failed")
                                finally:
                                    host.close()
                                    if child.poll() is None:
                                        try:
                                            child.wait(timeout=5)
                                        except subprocess.TimeoutExpired:
                                            child.kill()
            finally:
                os.close(fd)


if __name__ == "__main__":
    main(*sys.argv[1:])
