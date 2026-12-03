"""Run one affected check on the frozen combined-store cut, or print its plan."""

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from contextlib import contextmanager, nullcontext
from pathlib import Path
from time import sleep

SOURCE = "3c6414e22c025fe962902f0eeb6c51c85258d71b"
QUALIFIED_SOURCE = "6224365950a578ebe33fd5dbca5c40cca2c9da52"
PG = "postgres:16.4"
MINIO = "minio/minio:RELEASE.2024-08-17T01-24-54Z"
CASES = {
    "format": ("ordinary_object_postgres", "combined_format_requires_enabled_exact_graph_marker",
               "RUSTFLOW_TEST_POSTGRES_COMBINED_FORMAT"),
    "cutoff": ("ordinary_object_postgres", "shared_object_cutoff_caps_renewal_and_is_rechecked_after_acceptance_wait",
               "RUSTFLOW_TEST_POSTGRES_OBJECT_CUTOFF"),
    "completion-replay": ("ordinary_object_postgres", "ordinary_exact_completion_replays_after_lost_commit_ack",
                          "RUSTFLOW_TEST_POSTGRES_COMPLETION_ADDR"),
    "named": ("native_named_acceptance_postgres", None, "M402_ISOLATED_PG_SOCKET"),
    "ordered": ("s3_bundle_postgres", "ordered_capture::strict_order_checks_scoped_confirmation_and_native_write_anchors",
                "RUSTFLOW_TEST_POSTGRES"),
}


def check_output(args, **kwargs):
    return subprocess.check_output(args, text=True, timeout=10, **kwargs).strip()


def verify_source(repo, source=SOURCE):
    def git(*args):
        return check_output(["git", "--no-optional-locks", "-C", repo, *args])

    if git("rev-parse", "--show-toplevel") != str(repo) or git("rev-parse", "HEAD") != source:
        raise ValueError(f"use a separate execution checkout at {source}")
    if git("status", "--porcelain=v1", "--untracked-files=all"):
        raise ValueError("execution checkout must be clean")


def test_args(case):
    target, test, _ = CASES[case]
    runner = [test, "--", "--ignored", "--exact"] if test else ["--", "--ignored", "--test-threads=1"]
    return ["--offline", "--locked", "-j2", "-p", "flow-store-postgres", "--test", target], runner


def execution_args(case):
    build, runner = test_args(case)
    # Translate only Cargo's argument separator; libtest gets the same flags.
    return (["cargo", "test", *build, "--no-run", "--message-format=json-render-diagnostics"],
            [arg for arg in runner if arg != "--"])


def compiled_test(messages, target, target_dir):
    executables = [
        Path(record["executable"])
        for line in messages
        if (record := json.loads(line)).get("reason") == "compiler-artifact"
        and record.get("executable")
        and record["target"]["name"] == target
        and record["target"]["kind"] == ["test"]
    ]
    if len(executables) != 1:
        raise ValueError(f"expected one compiled test executable for {target}")
    binary = executables[0].resolve(strict=True)
    if not binary.is_relative_to(target_dir) or not binary.is_file() or not os.access(binary, os.X_OK):
        raise ValueError(f"{target}: executable must be in the private target")
    return binary


def run_env(root):
    # Keep toolchain/cache discovery, not inherited databases, proxies,
    # target/runners, Docker endpoints, or credentials.
    env = {key: os.environ[key] for key in ("PATH", "HOME", "CARGO_HOME", "RUSTUP_HOME") if key in os.environ}
    return {**env, "TMPDIR": str(root), "CARGO_TARGET_DIR": str(root / "target"),
            "CARGO_INCREMENTAL": "0", "CARGO_PROFILE_TEST_DEBUG": "0"}


def run_bounded(args, repo, env, timeout, *, stdout=None):
    with subprocess.Popen(args, cwd=repo, env=env, start_new_session=True, stdout=stdout) as process:
        try:
            code = process.wait(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            # Cargo and fixture tests can have subprocesses of their own.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
        if code:
            raise subprocess.CalledProcessError(code, args)


def loopback_address(journey, cid, container_port):
    address = journey.command("read published port", [*journey.docker, "port", cid, container_port],
                              timeout=5).strip()
    match = re.fullmatch(r"127\.0\.0\.1:([1-9][0-9]{0,4})", address)
    if not match or int(match[1]) > 65535:
        raise ValueError("expected one Docker-assigned IPv4 loopback port")
    return address


@contextmanager
def completion_postgres(journey, image):
    """The existing completion test needs a TCP upstream, not Journey's socket."""
    cidfile = journey.root / "completion-pg-id"
    try:
        journey.command("start private completion PostgreSQL", [*journey.docker, "run", "-d",
                        "--pull=never", "--name", journey.name, "--cidfile", cidfile,
                        "--memory=320m", "--cpus=1", "--tmpfs", "/var/lib/postgresql/data",
                        "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=fixture-only",
                        image, "-c", "fsync=on", "-c", "synchronous_commit=on"], timeout=20)
        cid = cidfile.read_text().strip()
        # Test TCP with the same password and database as the Rust test. A
        # Unix-socket readiness probe could see the temporary init server.
        version = journey.command("wait for completion PostgreSQL", [*journey.docker, "exec", cid,
                        "sh", "-ec", '''
export PGPASSWORD=fixture-only
for i in $(seq 40); do
    if psql -XAtw -h 127.0.0.1 -U postgres -d postgres -c 'SHOW server_version_num' 2>/dev/null; then
        exit 0
    fi
    sleep .25
done
exit 1
'''], timeout=25).strip()
        if version != "160004":
            raise ValueError(f"expected PostgreSQL 16.4, got {version}")
        yield loopback_address(journey, cid, "5432/tcp")
    finally:
        if cidfile.is_file():
            journey.command("remove completion PostgreSQL", [*journey.docker, "rm", "-fv",
                            cidfile.read_text().strip()], timeout=30)


@contextmanager
def minio(journey, image):
    cidfile = journey.root / "minio-id"
    name = journey.name + "-minio"
    network = journey.name + "-objects"
    network_id = journey.command("create private MinIO network", [*journey.docker, "network", "create",
                                 "--driver", "bridge", network], timeout=10).strip()
    if not re.fullmatch(r"[0-9a-f]{64}", network_id):
        raise ValueError(f"unconfirmed MinIO network identity; reconcile {network}")
    try:
        (journey.root / "minio-network-id").write_text(network_id + "\n")
        journey.command("start private MinIO", [*journey.docker, "run", "-d", "--pull=never",
                        "--name", name, "--cidfile", cidfile, "--memory=256m", "--cpus=1",
                        "--network", network_id, "--tmpfs", "/data", "-p", "127.0.0.1::9000",
                        "-e", "MINIO_ROOT_USER=fixture-user", "-e", "MINIO_ROOT_PASSWORD=fixture-password",
                        image, "server", "/data"], timeout=20)
        cid = cidfile.read_text().strip()
        address = loopback_address(journey, cid, "9000/tcp")
        endpoint = f"http://{address}"
        for _ in range(30):
            if subprocess.run(["curl", "-qfsS", "--noproxy", "*", "--max-time", "1",
                               endpoint + "/minio/health/ready"], env=journey.env, timeout=2,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                yield endpoint
                return
            sleep(0.2)
        raise ValueError("private MinIO did not become ready")
    finally:
        try:
            if cidfile.is_file():
                journey.command("remove private MinIO", [*journey.docker, "rm", "-fv",
                                cidfile.read_text().strip()], timeout=30)
        finally:
            journey.command("remove private MinIO network", [*journey.docker, "network", "rm", network_id], timeout=15)


def run(repo, case, source):
    # Deliberately import the existing socket-only server helper from the
    # exact execution cut, not a modified/reimplemented setup.
    sys.path.insert(0, str(repo / "tests/installed"))
    from postgres_preview import Journey

    docker = shutil.which("docker")
    if docker is None or not shutil.which("cargo"):
        raise ValueError("need local Docker and the provisioned Rust toolchain")
    if case == "ordered":
        curl = shutil.which("curl")
        if curl is None or "--aws-sigv4" not in check_output([curl, "-q", "--help", "all"]):
            raise ValueError("ordered requires curl with AWS SigV4")
    identity = {}
    for tag in (PG, MINIO) if case == "ordered" else (PG,):
        image = check_output([docker, "--host=unix:///var/run/docker.sock", "image", "inspect", "--format", "{{.Id}}", tag])
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
            raise ValueError(f"missing unambiguous local image identity: {tag}")
        identity[tag] = image
        print(f"stock image {tag}: {image}", flush=True)

    root = Path(tempfile.mkdtemp(prefix="rf-combined-", dir="/tmp/opencode"))
    print(f"private allocation: {root} (retain for evidence and cleanup checks)", flush=True)
    env = run_env(root)
    build, runner = execution_args(case)
    build_log = root / "cargo-build.jsonl"
    with build_log.open("w") as messages:
        run_bounded(build, repo, env, timeout=600, stdout=messages)
    with build_log.open() as messages:
        binary = compiled_test(messages, CASES[case][0], root / "target")
    command = [binary, *runner]
    verify_source(repo, source)
    journey = Journey(root, Path(docker).resolve())
    if case == "completion-replay":
        with completion_postgres(journey, identity[PG]) as address:
            env[CASES[case][2]] = address
            run_bounded(command, repo, env, timeout=180)
        return
    # Journey's PostgreSQL server has no published port and uses a tmpfs.
    with journey.server(identity[PG], expected_major=16) as version:
        if version != "160004":
            raise ValueError(f"expected PostgreSQL 16.4, got {version}")
        if not (journey.socket / ".s.PGSQL.5432").is_socket():
            raise ValueError("host-visible fixture socket unavailable")
        with minio(journey, identity[MINIO]) if case == "ordered" else nullcontext() as endpoint:
            _, _, key = CASES[case]
            env[key] = (str(journey.socket) if case == "named" else
                        f"host={journey.socket} user=postgres dbname=postgres")
            if endpoint is not None:
                inbox = root / "inbox"
                inbox.mkdir(mode=0o700)
                env.update(RUSTFLOW_TEST_MINIO=endpoint, RUSTFLOW_TEST_ORDERED_SCRATCH=str(inbox))
            run_bounded(command, repo, env, timeout=180)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=CASES)
    parser.add_argument("execution_checkout", type=Path)
    parser.add_argument("--source", choices=(SOURCE, QUALIFIED_SOURCE), default=SOURCE,
                        help="exact execution source (qualified baseline only for completion-replay)")
    parser.add_argument("--run-authorized", action="store_true", help="start new local services after coordinator approval")
    args = parser.parse_args()
    try:
        if any(key.startswith("GIT_") for key in os.environ):
            raise ValueError("unset ambient GIT_* overrides")
        if args.source == QUALIFIED_SOURCE and args.case != "completion-replay":
            raise ValueError("qualified baseline selection supports only completion-replay")
        repo = args.execution_checkout.resolve(strict=True)
        verify_source(repo, args.source)
        build, runner = execution_args(args.case)
        print(f"source {args.source}\nprebuild: {' '.join(build)}\n"
              f"test: <private test executable> {' '.join(runner)}\n"
              f"fixture input: {CASES[args.case][2]}", flush=True)
        if args.run_authorized:
            if any(os.environ.get(key) for key in ("DOCKER_HOST", "DOCKER_CONTEXT")):
                raise ValueError("unset ambient Docker endpoint overrides")
            def terminate(_signum, _frame):
                raise KeyboardInterrupt

            previous = signal.signal(signal.SIGTERM, terminate)
            try:
                run(repo, args.case, args.source)
            finally:
                signal.signal(signal.SIGTERM, previous)
    except KeyboardInterrupt:
        parser.exit(130, "combined store fixture interrupted; verify retirement of the printed allocation\n")
    except (AssertionError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(2, f"combined store fixture: {error}\n")


if __name__ == "__main__":
    main()
