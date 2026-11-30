"""Qualify configured ordinary placement against an installed wheel."""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path
from time import monotonic, sleep

from local_preview import FIXTURES, ROOT, check_report, db_snapshot, require
from ordinary_resume import wait_for
from ordinary_rerun import install
from postgres_preview import Journey

VALUES = {
    "a_held": 17,
    "b_routed": None,
    "c_capped": False,
    "d_peer": 25,
    "e_joined": 42,
}
INITIAL = {task: "primary" for task in VALUES} | {"d_peer": "peer", "e_joined": "peer"}
REPLACED = INITIAL | {"b_routed": "replacement", "c_capped": "replacement"}


def policy(*, replacement=False, unavailable=None):
    config = {
        "groups": {
            "route": {"tasks": [], "children": ["nested"]},
            "nested": {"tasks": ["a_held", "b_routed"], "children": []},
        },
        "group_routes": {"route": ["replacement" if replacement else "primary"]},
        # c_capped does not belong to any group; only the hard cap excludes peer.
        "requires": {"c_capped": ["write"], "d_peer": ["read"], "e_joined": ["read"]},
        "profiles": {
            "primary": {
                "capabilities": [] if unavailable == "impossible" else ["write"]
            },
            "peer": {"capabilities": ["read"]},
            "replacement": {"capabilities": ["write"], "online": replacement},
        },
    }
    if replacement or unavailable == "offline":
        config["profiles"]["primary"]["online"] = False
    if replacement:
        config["expected_revision"] = 1
    elif unavailable == "impossible":
        # No capable profile, including the offline profile, supports c_capped.
        config["profiles"]["replacement"]["capabilities"] = []
    return config


class Case:
    def __init__(self, journey, name, postgres):
        self.journey = journey
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.exact = (FIXTURES / "ordinary_placement_dag.py").read_bytes()
        self.source.write_bytes(self.exact)
        self.config = self.cwd / "placement.json"
        self.release = self.cwd / "release"
        self.imports = self.cwd / "source-imports"
        self.pg = name if postgres else None
        self.db = journey.root / f"{name}.sqlite"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {name}")
            self.env = journey.flow_env(name)
        else:
            self.env = journey.env
        self.storage = ["--postgres"] if postgres else ["--db", self.db]
        self.schema = "flow_native_v1." if postgres else ""

    def set_policy(self, config):
        self.config.write_text(json.dumps(config), encoding="utf-8")

    def cli(self, operation):
        return [
            self.journey.flow,
            operation,
            self.source,
            *self.storage,
            "--placement",
            self.config,
        ]

    def sdk(self, operation):
        return [
            self.journey.flow.with_name("python"),
            "-I",
            FIXTURES / "ordinary_placement_sdk.py",
            operation,
            self.source,
            self.config,
            "--postgres" if self.pg else self.db,
        ]

    def run(self, label, args, *, codes=(0,), error=None, timeout=15):
        result = subprocess.run(
            args,
            cwd=self.cwd,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return self.output(
            label, result.returncode, result.stdout, result.stderr, codes, error
        )

    def output(self, label, code, stdout, stderr, codes, error=None):
        require(
            not any(s in stdout or s in stderr for s in self.journey.sentinels),
            f"{label}: secret or task output leaked",
        )
        require(
            code in codes,
            f"{label}: expected exit {codes}, got {code}\n{stdout}\n{stderr}",
        )
        if error is not None:
            require(
                error in stderr.lower(), f"{label}: wrong refusal diagnostic: {stderr}"
            )
        if code == 2:
            require(
                not stdout.strip(), f"{label}: refusal unexpectedly returned a report"
            )
        return stdout

    @contextmanager
    def live(self, args):
        with subprocess.Popen(
            args,
            cwd=self.cwd,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        ) as proc:
            try:
                yield proc
            finally:
                self.release.touch()
                try:
                    proc.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    # Only the session created by this test. The body gate has
                    # also been released and is independently time-bounded.
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.communicate(timeout=5)
                    raise

    def result(self, label, proc, codes=(0,)):
        stdout, stderr = proc.communicate(timeout=15)
        return self.output(label, proc.returncode, stdout, stderr, codes)

    def inspect(self):
        return self.run(
            "inspect", [self.journey.flow, "inspect", *self.storage], timeout=5
        )

    def rows(self, statement):
        if self.pg:
            return [
                tuple(line.split("|"))
                for line in self.journey.sql(self.pg, statement).splitlines()
            ]
        with closing(
            sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True, timeout=1)
        ) as conn:
            return list(conn.execute(statement))

    def attempts(self):
        return [
            (task, attempt, worker, slot, int(epoch), int(revision), state)
            for task, attempt, worker, slot, epoch, revision, state in self.rows(
                f"SELECT a.task, a.id, a.worker, w.logical_id, a.epoch, a.placement_revision, a.state "
                f"FROM {self.schema}attempt a JOIN {self.schema}worker w ON w.incarnation = a.worker "
                "ORDER BY a.task, a.epoch"
            )
        ]

    def snapshot(self):
        if self.pg:
            return self.journey.snapshot(self.pg)
        if not self.db.exists():
            require(
                not list(self.db.parent.glob(self.db.name + "-*")),
                "fresh database left sidecars",
            )
            return None
        return db_snapshot(self.db, ignore_empty_wal=True)

    def effects(self, names):
        actual = {path.stem: path.read_bytes() for path in self.cwd.glob("*.effect")}
        require(
            actual == dict.fromkeys(names, b"once\n"),
            f"incorrect or repeated body effects: {actual}",
        )


def successful(case, stdout, revision, slots, revisions):
    report = json.loads(stdout)
    actual = report.pop("placement_revision")
    require(type(actual) is int and actual == revision, "incorrect placement revision")
    tasks = check_report(
        json.dumps(report),
        {task: ("succeeded", value) for task, value in VALUES.items()},
    )
    rows = case.attempts()
    require(len(rows) == len(VALUES), f"unexpected claim count: {rows}")
    for task, _, worker, slot, epoch, admitted, state in rows:
        require(
            slot == slots[task]
            and epoch == 1
            and admitted == revisions[task]
            and state == ("complete" if case.pg else "accepted"),
            f"{task}: wrong logical slot, attempt epoch, or admitted revision: {rows}",
        )
        require(
            tasks[task]["worker"] in (worker, slot),
            f"{task}: report refers to a different worker",
        )
    case.effects(VALUES)
    return {row[0]: row for row in rows}


def check_cli(case):
    empty = case.snapshot()

    def assert_preflight():
        require(case.snapshot() == empty, "refusal initialized or changed the store")
        require(not case.imports.exists(), "refusal imported the source")
        case.effects(())

    for variant, diagnostic in (
        ("impossible", "impossible configuration"),
        ("offline", "offline capacity"),
    ):
        case.set_policy(policy(unavailable=variant))
        case.run(variant, case.cli("run"), codes=(2,), error=diagnostic)
        assert_preflight()

    if not case.pg:
        artifacts = case.cwd / "artifacts"
        artifacts.mkdir(mode=0o700)
        case.set_policy(policy())
        case.run(
            "placement with artifacts",
            [*case.cli("run"), "--artifact-root", artifacts],
            codes=(2,),
        )
        require(not any(artifacts.iterdir()), "artifact refusal wrote a blob")
        assert_preflight()

    case.set_policy(policy())
    with case.live(case.cli("run")) as original:
        wait_for(case.cwd / "a_held.effect", original)
        wait_for(case.cwd / "d_peer.effect", original)
        initial = {row[0]: row for row in case.attempts()}
        require(
            initial.keys() == {"a_held", "d_peer"},
            f"ineligible slot consumed a claim: {initial}",
        )
        first = initial["a_held"]
        require(
            first[3:] == ("primary", 1, 1, "active" if case.pg else "dispatch"),
            f"did not observe the admitted original fence: {first}",
        )
        # Both tasks are already ready, but the only eligible slot is busy
        # and the peer got past them without taking an attempt or epoch.
        pending = case.rows(
            f"SELECT task, epoch, state FROM {case.schema}invocation "
            "WHERE task IN ('b_routed', 'c_capped') ORDER BY task"
        )
        require(
            [(task, int(epoch), state) for task, epoch, state in pending]
            == [("b_routed", 0, "ready"), ("c_capped", 0, "ready")],
            f"ineligible slot changed a ready invocation: {pending}",
        )
        repl = policy(replacement=True)
        case.set_policy(repl)
        with case.live(case.cli("resume")) as replacement:
            deadline = monotonic() + 8
            while monotonic() < deadline:
                observed = json.loads(case.inspect())
                if observed.get("placement_revision") == 2:
                    require(
                        "value" not in observed["tasks"]["a_held"],
                        "old task returned before release",
                    )
                    break
                if replacement.poll() is not None:
                    case.result("replacement before placement commit", replacement)
                    raise AssertionError(
                        "replacement exited before committing its policy"
                    )
                sleep(0.02)
            else:
                raise AssertionError(
                    "placement edit did not commit while the original task was blocked"
                )
            # Do not keep the admitted body waiting for the resume process to
            # finish; that process can wait for its predecessor result.
            case.release.touch()
            completed = case.result("replacement resume", replacement)
            old = json.loads(case.result("original run", original, (0, 1)))
            require(
                old["tasks"]["a_held"].get("value") == 17,
                "original command did not see its acceptance",
            )

    expected_revisions = {
        "a_held": 1,
        "b_routed": 2,
        "c_capped": 2,
        "d_peer": 1,
        "e_joined": 2,
    }
    final = successful(case, completed, 2, REPLACED, expected_revisions)
    require(
        final["a_held"][:-1] == first[:-1], "placement edit replaced the original fence"
    )
    require(
        final["d_peer"][:-1] == initial["d_peer"][:-1],
        "placement edit replaced the peer fence",
    )

    before, imports = case.snapshot(), case.imports.read_bytes()
    require(imports, "source execution probe did not observe the successful run")
    case.set_policy(repl)  # Still expects revision 1, but the head is now 2.
    case.run("stale CAS", case.cli("resume"), codes=(2,))
    require(case.snapshot() == before, "stale CAS changed the store")
    case.set_policy(repl | {"expected_revision": 2})
    case.source.write_bytes(case.exact + b"\n# same tasks, different exact source\n")
    case.run("source drift with current CAS", case.cli("resume"), codes=(2,))
    require(
        case.snapshot() == before,
        "source drift committed a replacement or changed claims",
    )
    case.source.unlink()
    require(
        json.loads(case.inspect()) == json.loads(completed),
        "source-free inspect lost placement",
    )
    require(case.snapshot() == before, "inspect changed the store")
    require(
        case.imports.read_bytes() == imports, "a refusal or inspect imported source"
    )
    case.effects(VALUES)


def check_sdk(case):
    case.release.touch()
    case.set_policy(policy())
    pinned = dict.fromkeys(VALUES, 1)
    initial = successful(case, case.run("SDK run", case.sdk("run")), 1, INITIAL, pinned)
    case.set_policy(policy(replacement=True))
    retained = successful(
        case, case.run("SDK resume", case.sdk("resume")), 2, INITIAL, pinned
    )
    require(retained == initial, "SDK resume changed accepted claims")


def check_worker_loss(case):
    (case.cwd / "lose-child").touch()
    case.set_policy(policy())
    with case.live(case.cli("run")) as runner:
        wait_for(case.cwd / "a_held.effect", runner)
        wait_for(case.cwd / "d_peer.effect", runner)
        case.release.touch()
        case.result("configured child exchange loss", runner, (2,))
    report = json.loads(case.inspect())
    require(report["tasks"]["a_held"]["status"] == "held", "loss was not held")
    require(
        {row[0] for row in case.attempts()} == {"a_held", "d_peer"},
        "loss consumed another claim",
    )
    case.effects(("a_held", "d_peer"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use disposable socket-only PG16"
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PG16 image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-placement-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve() if docker else None)
            # This installer adds the same audit-hook probe as the rerun
            # journey; it observes source execution, not static parsing.
            install(root, wheel, journey.env)
            if args.postgres:
                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "use a shorter TMPDIR",
                )
                with journey.server(args.image) as version:
                    backend = f"PostgreSQL {version}"
                    check_cli(Case(journey, "placement_cli", True))
                    check_sdk(Case(journey, "placement_sdk", True))
                    check_worker_loss(Case(journey, "placement_loss", True))
            else:
                check_cli(Case(journey, "placement_cli", False))
                check_sdk(Case(journey, "placement_sdk", False))
                check_worker_loss(Case(journey, "placement_loss", False))
    except (
        AssertionError,
        KeyError,
        OSError,
        ValueError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as error:
        print(
            f"FAIL installed ordinary placement ({backend}): {error}", file=sys.stderr
        )
        return 1
    print(f"PASS installed ordinary placement ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
