"""Opt-in Linux native ENOSPC control; never fill a shared filesystem.

Run with the prepared interpreter, --flow PATH and a fresh --out DIRECTORY.
Creates a private unprivileged user/mount namespace and a 1 MiB tmpfs. Only the
optional log directory is bind-mounted there; SQLite remains on its normal FS.
No mounts, filler bytes, or workers survive namespace exit. Small reports and
fresh native workspaces remain in --out, including on assertion failure.
This is scoped Q28 evidence, not full task/profile qualification.
"""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"
CAP = 1024 * 1024


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def record_command(out, name, argv, *, env=None, timeout=30):
    result = subprocess.run(argv, capture_output=True, text=True, env=env, timeout=timeout)
    (out / (name + ".json")).write_text(json.dumps({
        "argv": argv, "exit": result.returncode,
        "stdout": result.stdout, "stderr": result.stderr,
    }, indent=2) + "\n")
    return result


def checked(out, name, argv):
    result = record_command(out, name, argv)
    require(result.returncode == 0, name + ": " + result.stdout + result.stderr)
    return result


def scenario(out, flow, fail_task):
    out.mkdir(mode=0o700)
    workspace = out / "workspace"
    mount = out / "bounded-tmpfs"
    mount.mkdir(mode=0o700)
    base = ["--workspace", str(workspace), "--profile", str(PROFILE),
            "--candidate-profile", "--json"]
    intent = lambda digit: "command:r128:" + digit * 32
    checked(out, "init", [flow, "init", *base, "--intent", intent("a")])
    logs = workspace / "task-logs-v2"
    logs.mkdir(mode=0o700)
    checked(out, "mount", ["mount", "-t", "tmpfs", "-o",
                            f"size={CAP},nr_inodes=128,mode=0700", "tmpfs", str(mount)])
    bound = False
    try:
        magic = checked(out, "filesystem", ["stat", "-f", "-c", "%t", str(mount)])
        require(magic.stdout.strip() == "1021994", "not tmpfs")
        fs = os.statvfs(mount)
        require(fs.f_blocks * fs.f_frsize == CAP, "incorrect filesystem bound")
        require(mount.stat().st_dev != workspace.stat().st_dev, "SQLite shares full FS")
        (mount / "logs").mkdir(mode=0o700)
        checked(out, "bind", ["mount", "--bind", str(mount / "logs"), str(logs)])
        bound = True
        source = out / "task.py"

        def run(label, digit):
            return record_command(out, label, [flow, "run", str(source),
                "--interpreter", sys.executable, "--trust-project", *base,
                "--intent", intent(digit), "--retain-task-logs"])

        def inspect(label, digit, log_view=False):
            result = record_command(out, label, [flow, "inspect", *base,
                "--intent", intent(digit), *(["--task-logs"] if log_view else [])],
                env={"PATH": "/nonexistent"})
            return result

        source.write_text("from flow_sdk import DAG, task\n@task\ndef first():\n"
                          "    print('earlier synced diagnostic')\n    return 7\n"
                          "with DAG('first') as workflow:\n    first()\n")
        first = run("first-run", "b")
        require(first.returncode == 0, first.stdout + first.stderr)
        require("TASK_LOGS_RETAINED" in first.stderr, "first segment not retained")
        prior = {p.name: p.read_bytes() for p in logs.iterdir()}
        require(len(prior) == 1, "expected one earlier segment")
        first_view = inspect("first-logs-before", "b", True)
        require(first_view.returncode == 0, first_view.stdout)
        marker = out / "physical-enospc.json"
        filler = mount / "filler"
        ending = "raise RuntimeError('expected native failure')" if fail_task else "return 9"
        # The task verifies the mounted device and bound before writing. The hard
        # iteration limit prevents even a broken ENOSPC expectation filling a host FS.
        source.write_text(f'''import errno, json, os
from pathlib import Path
from flow_sdk import DAG, task
@task
def fill():
    root = Path({str(mount)!r})
    assert root.stat().st_dev == {mount.stat().st_dev}
    assert root.stat().st_dev != Path({str(workspace)!r}).stat().st_dev
    fs = os.statvfs(root)
    assert fs.f_blocks * fs.f_frsize == {CAP}
    written = 0
    with open({str(filler)!r}, 'xb', buffering=0) as stream:
        for _ in range({CAP // 4096 + 1}):
            try:
                written += stream.write(b'x' * 4096)
            except OSError as error:
                assert error.errno == errno.ENOSPC
                Path({str(marker)!r}).write_text(json.dumps({{'errno': error.errno, 'written': written,
                    'free_blocks': os.statvfs(root).f_bavail}}))
                break
        else:
            raise AssertionError('bounded filesystem did not reach ENOSPC')
    print('completed task whose optional publication encounters ENOSPC')
    {ending}
with DAG('full-disk') as workflow:
    fill()
''')
        shutil.copyfile(source, out / "source-witness.txt")
        second = run("full-run", "c")
        require(marker.exists(), "task never reached isolated ENOSPC")
        physical = json.loads(marker.read_text())
        require(physical["errno"] == 28 and physical["free_blocks"] == 0, "not ENOSPC")
        result = json.loads(second.stdout)
        expected = "FAILED" if fail_task else "SUCCEEDED"
        require(result["outcomes"]["execution"] == expected, "native outcome replaced")
        require(second.returncode == (5 if fail_task else 0), "native exit priority changed")
        require(result["outcomes"]["shutdown"] == "QUIESCENT", "completion not quiescent")
        if fail_task:
            require(result["error"]["code"] == "EXECUTION_FAILED", "native error replaced")
        statuses = [json.loads(line) for line in second.stderr.splitlines()
                    if line.startswith('{') and json.loads(line).get('kind') == 'TASK_LOG_RETENTION']
        require(len(statuses) == 1, "missing retention disposition")
        status = statuses[0]
        require(status["observed_tasks"] == 1 and status["failed_segments"] == 1
                and status["retained_segments"] == 0 and status["dropped_entries"] == 0
                and status["status"] == "TASK_LOGS_RETENTION_UNAVAILABLE"
                and status["coverage"] == "RETAINED_COMPLETED_TASK_SEGMENTS_ONLY",
                "dishonest completion/retention disposition")
        # A new empty exclusive report proves publication reached write, rather
        # than being rejected by quota, native completion association, or SQLite.
        torn = [p for p in logs.iterdir() if p.name not in prior]
        require(len(torn) == 1 and torn[0].stat().st_size == 0, "publication gate not reached")
        require(torn[0].name.startswith(intent("c") + "."), "wrong failed segment")
        require({name: (logs / name).read_bytes() for name in prior} == prior,
                "earlier synced segment changed")
        source.unlink()
        native = inspect("source-free-native", "c")
        require(native.returncode == 0, native.stdout + native.stderr)
        require(json.loads(native.stdout)["data"] == result["data"], "native completion changed")
        prior_read = inspect("source-free-prior-logs", "b", True)
        require(prior_read.returncode == 0 and json.loads(prior_read.stdout)["data"]
                == json.loads(first_view.stdout)["data"], "earlier segment unreadable")
        bad_read = inspect("source-free-torn-logs", "c", True)
        require(bad_read.returncode != 0 and "CORRUPT_TASK_LOGS" in bad_read.stdout,
                "torn report falsely acknowledged")
        replay = run("source-free-replay", "c")
        require(json.loads(replay.stdout)["data"] == result["data"], "replay changed completion")
        require("TASK_LOGS_REPLAY_UNCHANGED" in replay.stderr, "replay attempted publication")
        with (workspace / "owner.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(lock, fcntl.LOCK_UN)
        (out / "assertions.json").write_text(json.dumps({
            "status": "PASS", "filesystem_bytes": CAP, "errno": 28,
            "native_execution": expected, "retention": status,
            "earlier_segment_sha256": {n: hashlib.sha256(b).hexdigest() for n, b in prior.items()},
            "owner_lock_reacquired": True, "source_free_replay": True,
            "scope": "PUBLIC_CLI_COMPLETED_TASK_OPTIONAL_PUBLICATION_ENOSPC",
        }, indent=2) + "\n")
    finally:
        if bound:
            try:
                # Preserve small successful/torn report evidence even on failure;
                # the disposable filler is never copied onto the host filesystem.
                saved = out / "retained-reports"
                saved.mkdir(mode=0o700)
                paths = list(logs.iterdir())
                require(len(paths) <= 128, "unexpected report count")
                require(sum(p.stat().st_size for p in paths) <= 65536, "unexpected report bytes")
                for path in paths:
                    shutil.copyfile(path, saved / path.name)
            finally:
                checked(out, "unbind", ["umount", str(logs)])
        checked(out, "unmount", ["umount", str(mount)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--flow", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--inside-private-namespace", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    out = args.out.absolute()
    flow = str(args.flow.resolve(strict=True))
    if args.inside_private_namespace:
        # Parent's namespace identity prevents accidental direct host invocation.
        require(os.environ.get("RUSTFLOW_ENOSPC_PARENT_MNT") != os.readlink('/proc/self/ns/mnt')
                and os.environ.get("RUSTFLOW_ENOSPC_PARENT_MNT") is not None,
                "requires private mount namespace")
        checked(out, "private-propagation", ["mount", "--make-rprivate", "/"])
        for name, failed in [("success", False), ("semantic-failure", True)]:
            scenario(out / name, flow, failed)
        return 0
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    env = dict(os.environ, RUSTFLOW_ENOSPC_PARENT_MNT=os.readlink('/proc/self/ns/mnt'))
    result = record_command(out, "namespace", ["unshare", "--user", "--map-root-user",
        "--mount", "--fork", "--kill-child=KILL", sys.executable, "-B", str(Path(__file__).resolve()),
        "--flow", flow, "--out", str(out), "--inside-private-namespace"], env=env, timeout=180)
    print(result.stdout, end="")
    print(result.stderr, end="", file=sys.stderr)
    print("PASS" if result.returncode == 0 else "FAIL_OR_MECHANISM_REFUSAL")
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
