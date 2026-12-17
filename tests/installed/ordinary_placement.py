"""Qualify configured ordinary placement against an installed wheel."""

import argparse
import ast
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from threading import Event
from time import monotonic, sleep, time_ns

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, db_snapshot, require
from ordinary_resume import wait_for
from ordinary_rerun import install
from ordinary_postgres_placed_json_renewal import wait_past
from postgres_preview import Journey, _hold_worker_commit_ready

VALUES = {
    "a_held": 17,
    "b_routed": None,
    "c_capped": False,
    "d_peer": 25,
    "e_joined": 42,
}
INITIAL = {task: "primary" for task in VALUES} | {"d_peer": "peer", "e_joined": "peer"}
REPLACED = INITIAL | {"b_routed": "replacement", "c_capped": "replacement"}

MANIFEST = """\
schema_version: 1
dag_id: ordinary_placement
producers:
  a_held:
    callable: tasks.a_held
  b_routed:
    callable: tasks.b_routed
    after: [d_peer]
  c_capped:
    callable: tasks.c_capped
  d_peer:
    callable: tasks.d_peer
  e_joined:
    callable: tasks.e_joined
    inputs:
      old: {task: a_held, output: result}
      routed: {task: b_routed, output: result}
      flag: {task: c_capped, output: result}
      peer: {task: d_peer, output: result}
"""


def undecorated(source):
    # Reuse exactly the placement fixture's task bodies and import probe.
    omit = set()
    for node in ast.parse(source).body:
        if isinstance(node, ast.ImportFrom) and node.module == "flow_sdk.local":
            omit.add(node.lineno)
        if isinstance(node, ast.FunctionDef):
            for decorator in node.decorator_list:
                omit.update(range(decorator.lineno, decorator.end_lineno + 1))
    return b"".join(
        line for number, line in enumerate(source.splitlines(keepends=True), 1)
        if number not in omit
    )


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
    def __init__(self, journey, name, postgres, *, yaml=False):
        self.journey = journey
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.exact = (FIXTURES / "ordinary_placement_dag.py").read_bytes()
        self.manifest = self.cwd / "dag.yaml" if yaml else None
        self.authoring = []
        if self.manifest is not None:
            self.exact = undecorated(self.exact)
            self.manifest.write_text(MANIFEST, encoding="utf-8")
            self.authoring = ["--yaml", self.manifest]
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
            *self.authoring,
            *self.storage,
            "--placement",
            self.config,
        ]

    def sdk(self, operation, *selector):
        return [
            self.journey.flow.with_name("python"),
            "-I",
            FIXTURES / "ordinary_placement_sdk.py",
            operation,
            self.source,
            self.config,
            "--postgres" if self.pg else self.db,
            self.manifest or "",
            *selector,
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
    def live(self, args, *, env=None):
        with subprocess.Popen(
            args,
            cwd=self.cwd,
            env=self.env if env is None else env,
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


def discover(case, task, **kwargs):
    return case.run(
        f"discover placement for {task}",
        [case.journey.flow, "discover-placement", task, *case.storage],
        **kwargs,
    )


def check_damaged_offline_policy(case):
    table = f"{case.schema}placement_policy"
    selector = " WHERE revision = 1"
    column = "encode(snapshot, 'hex')" if case.pg else "hex(snapshot)"
    sql = f"SELECT {column} FROM {table}{selector}"
    [(original,)] = case.rows(sql)

    def replace_snapshot(encoded):
        value = f"decode('{encoded}', 'hex')" if case.pg else f"X'{encoded}'"
        statement = f"UPDATE {table} SET snapshot = {value}{selector}"
        if case.pg:
            case.journey.sql(case.pg, statement)
        else:
            with closing(sqlite3.connect(case.db)) as database, database:
                database.execute(statement)

    try:
        for label in ("crossed definitions", "malformed slot"):
            snapshot = json.loads(bytes.fromhex(original))
            primary = snapshot["offline_profiles"]["primary"]
            if label == "crossed definitions":
                for item in primary["supported"]:
                    item["revision"] = "sha256:" + "0" * 64
            else:
                primary["slot"] = "peer"
            replace_snapshot(json.dumps(snapshot, separators=(",", ":")).encode().hex())
            before = case.snapshot()
            require(not discover(case, "c_capped", codes=(2,)), f"{label}: returned a report")
            require(case.snapshot() == before, f"{label}: discovery changed the store")
    finally:
        replace_snapshot(original)


MEASURE = (
    "import json; from flow_sdk.local import environment; r = environment(); "
    "print(json.dumps({'implementation': r['python']['implementation'], "
    "'python': r['python']['version'], 'system': r['platform']['system'], "
    "'machine': r['platform']['machine'], 'sdk': r['distribution']['version']}))"
)


def measured_runtime(case, python=None):
    """The runtime identity the launcher retains for a worker using ``python``."""
    python = python or case.journey.flow.with_name("python")
    return json.loads(case.run("measure worker runtime", [python, "-I", "-c", MEASURE]))


def check_retained_placement(case, final, *, slot="replacement"):
    runtime = measured_runtime(case)
    placed = json.loads(discover(case, "c_capped"))
    original = json.loads(discover(case, "a_held"))
    run, revision = (placed["invocation"][key] for key in ("run", "revision"))
    definition = placed["definition"]
    require(run == "local-preview-v1" and definition == revision, "wrong ordinary invocation pin")
    current_workers = {
        worker["worker_slot"]: worker["worker_incarnation"] for worker in placed["current_workers"]
    }
    for task, report in (("c_capped", placed), ("a_held", original)):
        _, attempt, worker, worker_slot, epoch, admitted, _ = final[task]
        reasons = [{"code": "slot_mismatch"}] if task == "a_held" else []
        offline_profiles = (
            [{"worker_slot": "primary", "compatible": not reasons, "reasons": reasons}]
            if slot == "replacement" else []
        )
        # Every current worker is explained, including the excluded peer.
        peer_reasons = (
            [{"code": "slot_mismatch"}] if task == "a_held"
            else [{"code": "missing_capability", "capability": "write"}]
        )
        registered_workers = [
            {"worker_incarnation": incarnation, "compatible": incarnation == current_workers[slot],
             "reasons": [] if incarnation == current_workers[slot] else peer_reasons,
             "runtime": runtime}
            for incarnation in sorted(current_workers.values())
        ]
        require(
            report == {
                "version": 1, "deployment": placed["deployment"],
                "invocation": {"run": run, "revision": revision, "task": task},
                "definition": definition, "placement_revision": 2,
                "current_workers": placed["current_workers"],
                "compatible_registered_workers": [current_workers[slot]],
                "registered_workers": registered_workers,
                "offline_profiles": offline_profiles,
                "attempts": [{
                    "attempt": attempt, "attempt_epoch": epoch, "placement_revision": admitted,
                    "worker_incarnation": worker, "worker_slot": worker_slot,
                }],
            },
            f"discovery did not preserve exact admitted facts: {report}",
        )
    require(
        len(placed["current_workers"]) == 2
        and current_workers == {slot: final["c_capped"][2], "peer": final["e_joined"][2]},
        "discovery returned a superseded or unregistered worker",
    )

    def inspect(worker, *, task="c_capped", plan=revision, epoch=None, **kwargs):
        attempt = [] if epoch is None else ["--attempt-epoch", str(epoch)]
        selection = "current policy" if epoch is None else f"attempt {epoch}"
        return case.run(
            f"inspect {selection} for {task}",
            [case.journey.flow, "inspect-placement", run, plan, task, worker, *case.storage, *attempt],
            **kwargs,
        )

    selected = current_workers[slot]
    report = json.loads(inspect(selected))
    require(
        report["version"] == 1
        and report["invocation"] == {"run": run, "revision": revision, "task": "c_capped"}
        and report["definition"] == definition
        and report["worker_incarnation"] == selected
        and report["worker_slot"] == slot
        and report["placement_revision"] == 2
        and report["runtime"] == {"status": "not_required"}
        and report["observed_runtime"] == runtime
        and report["policy"] == {"status": "compatible"},
        f"incorrect retained placement explanation: {report}",
    )
    current_peer = current_workers["peer"]
    require(
        json.loads(inspect(current_peer))["policy"] == {
            "status": "denied", "code": "incompatible",
            "reasons": [{"code": "missing_capability", "capability": "write"}],
        },
        "current wrong-capability worker did not report its denial",
    )
    [admission] = original["attempts"]
    old_worker = admission["worker_incarnation"]
    original_epoch = admission["attempt_epoch"]
    current = json.loads(inspect(old_worker, task="a_held"))
    require(
        current["policy"] == {"status": "denied", "code": "worker_not_accepted"},
        "original incarnation was mistaken for a current worker",
    )
    admitted = json.loads(inspect(old_worker, task="a_held", epoch=original_epoch))
    require(
        admitted == {
            **current, "worker_slot": admission["worker_slot"], "placement_revision": 1,
            "attempt_epoch": original_epoch, "policy": {"status": "compatible"},
        },
        f"historical attempt lost its original policy: {admitted}",
    )
    require(
        json.loads(inspect(selected, epoch=placed["attempts"][0]["attempt_epoch"]))
        == {**report, "attempt_epoch": 1},
        "replacement attempt did not identify its own policy",
    )
    require(
        not inspect(current_peer, task="a_held", epoch=1, codes=(2,), error="no matching configured attempt")
        and not inspect(old_worker, task="a_held", epoch=2, codes=(2,), error="no matching configured attempt"),
        "crossed worker or missing epoch returned a historical report",
    )
    require(
        not inspect(selected, task="absent", codes=(2,), error="no matching retained invocation"),
        "missing invocation returned a report",
    )
    wrong_revision = "sha256:" + ("a" if revision.endswith("b") else "b") * 64
    require(
        not inspect(selected, plan=wrong_revision, codes=(2,), error="no matching retained invocation")
        and not discover(case, "absent", codes=(2,), error="no matching retained invocation"),
        "wrong revision or unknown discovery task returned a report",
    )
    require(
        not inspect("absent", codes=(2,), error="registration or deployment is stale or absent"),
        "missing registration returned a report",
    )
    sdk = json.loads(case.run(
        "SDK placement discovery and exact historical inspection",
        case.sdk("discover", "a_held"),
    ))
    require(sdk == [original, admitted], "SDK read disagreed with the source-free CLI")


def check_cli(case):
    empty = case.snapshot()

    def assert_preflight():
        require(case.snapshot() == empty, "refusal initialized or changed the store")
        require(not case.imports.exists(), "refusal imported the source")
        case.effects(())

    discover(case, "a_held", codes=(2,))
    assert_preflight()

    for variant, diagnostic in (
        ("impossible", "impossible configuration"),
        ("offline", "offline capacity"),
    ):
        case.set_policy(policy(unavailable=variant))
        case.run(variant, case.cli("run"), codes=(2,), error=diagnostic)
        assert_preflight()
    case.set_policy(policy(unavailable="impossible") | {"retain_offline": True})
    case.run(
        "offline opt-in with impossible placement",
        case.cli("run"), codes=(2,), error="impossible configuration",
    )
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
        queued = json.loads(discover(case, "b_routed"))
        require(
            queued["placement_revision"] == 1 and queued["attempts"] == []
            and {
                worker["worker_slot"]: worker["worker_incarnation"]
                for worker in queued["current_workers"]
            } == {initial[task][3]: initial[task][2] for task in initial},
            "queued task discovery confused configured membership with an admission",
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
    case.config.unlink()
    require(
        json.loads(case.inspect()) == json.loads(completed),
        "source-free inspect lost placement",
    )
    check_retained_placement(case, final)
    require(case.snapshot() == before, "inspect changed the store")
    require(
        case.imports.read_bytes() == imports, "a refusal or inspect imported source"
    )
    case.effects(VALUES)


def selector_policy():
    def group(name, scope):
        return {"name": name, "scope": scope}

    return {
        "groups": {
            "parent": {"tasks": ["a_held"], "children": ["nested"]},
            "nested": {"tasks": ["b_routed"]},
            "bonus": {"tasks": ["a_held", "c_capped", "d_peer", "e_joined"]},
            "blocked": {"tasks": ["d_peer"], "children": ["only_descendants"]},
            "only_descendants": {"tasks": ["c_capped"]},
            "omit": {"children": ["omit_leaf"]},
            "omit_leaf": {"tasks": ["e_joined"]},
            "peer_group": {"tasks": ["c_capped", "d_peer"]},
            "anchor_route": {"tasks": ["a_held"]},
        },
        "group_routes": {"anchor_route": ["primary"]},
        "requires": {"c_capped": ["write"]},
        "profiles": {
            "primary": {
                "capabilities": ["write"],
                "allow": {
                    "groups": [group("parent", "recursive"), group("bonus", "direct")]
                },
                "exclude": {
                    "groups": [group("omit", "recursive"), group("blocked", "direct")]
                },
            },
            "peer": {
                "allow": {
                    "groups": [
                        group("peer_group", "direct"),
                        group("parent", "direct"),
                    ],
                    "tasks": ["e_joined"],
                },
            },
        },
    }


def explain_command(case, direction, name):
    return [
        case.journey.flow,
        "explain",
        case.source,
        *case.authoring,
        "--placement",
        case.config,
        f"--{direction}",
        name,
    ]


def explain_selector_policy(case, *, replacement):
    outside = {"code": "outside_allow_list"}
    excluded = {"code": "explicitly_excluded"}
    reasons = {
        "peer": {
            "a_held": [{"code": "slot_mismatch"}],
            "b_routed": [] if replacement else [outside],
            "c_capped": [{"code": "missing_capability", "capability": "write"}],
            "d_peer": [outside] if replacement else [],
        },
        "primary": {
            "b_routed": [outside] if replacement else [],
            "d_peer": [] if replacement else [excluded],
            "e_joined": [excluded],
        },
    }
    expected = [
        {
            "task": task,
            "worker": slot,
            "online": True,
            "compatible": not why,
            "reasons": why,
        }
        for task in VALUES
        for slot, per_slot in reasons.items()
        for why in [per_slot.get(task, [])]
    ]
    revision = None
    for direction, names in (("task", VALUES), ("worker", reasons)):
        for name in names:
            actual = json.loads(
                case.run(
                    f"selector explanation for {name}",
                    explain_command(case, direction, name),
                )
            )
            if revision is None:
                revision = actual["plan_revision"]
            require(
                actual
                == {
                    "version": 1,
                    "plan_revision": revision,
                    "matches": [row for row in expected if row[direction] == name],
                },
                f"unexpected selector explanation: {actual}",
            )
            if case.manifest is not None and name in ("b_routed", "primary"):
                sdk = case.run(f"SDK YAML explain {name}", case.sdk("explain", direction, name))
                require(json.loads(sdk) == actual, f"SDK YAML explain disagreed for {name}")
    slots = {row["task"]: row["worker"] for row in expected if row["compatible"]}
    require(
        sum(row["compatible"] for row in expected) == len(slots) == len(VALUES),
        "selector fixture must have exactly one admissible slot per task",
    )
    return revision, slots


def check_selector_refusals(case, revision=None):
    before = case.snapshot()
    imports = case.imports.read_bytes() if case.imports.exists() else None
    for label, profile in (
        ("missing scope", {"allow": {"groups": [{"name": "parent"}]}}),
        ("positional selector", {"exclude": {"groups": [["parent", "direct"]]}}),
        (
            "unknown scope",
            {"allow": {"groups": [{"name": "parent", "scope": "nested"}]}},
        ),
        (
            "unknown group",
            {"exclude": {"groups": [{"name": "absent", "scope": "recursive"}]}},
        ),
        ("unknown task", {"allow": {"tasks": ["absent"]}}),
        ("conflicting inherited routes", {}),
    ):
        config = selector_policy()
        config["profiles"]["peer"].update(profile)
        if not profile:
            config["group_routes"]["parent"] = ["peer"]  # Conflicts at a_held.
        case.set_policy(config)
        case.run(label, explain_command(case, "worker", "peer"), codes=(2,))
        require(case.snapshot() == before, f"{label}: explain changed durable storage")
        if revision is not None:
            config["expected_revision"] = revision
            case.set_policy(config)
        shape_error = label in ("missing scope", "positional selector", "unknown scope")
        case.run(
            label,
            case.cli("run" if revision is None else "resume"),
            codes=(2,),
            error="invalid placement profiles"
            if shape_error
            else "invalid ordinary placement configuration",
        )
        require(case.snapshot() == before, f"{label} changed durable storage")
        require(
            (case.imports.read_bytes() if case.imports.exists() else None) == imports,
            f"{label} imported task source",
        )
        case.effects(() if revision is None else VALUES)


def check_selectors(case):
    if case.manifest is not None:
        check_yaml_placement_limits(case)
    check_selector_refusals(case)
    config = selector_policy()
    case.set_policy(config)
    plan, old_slots = explain_selector_policy(case, replacement=False)
    require(not case.imports.exists(), "explain imported source")
    initial_snapshot = case.snapshot()
    revised = selector_policy()
    # Change only membership, not profiles, selectors, routes or capabilities.
    revised["groups"]["nested"]["tasks"].remove("b_routed")
    revised["groups"]["peer_group"]["tasks"] = ["b_routed", "c_capped"]
    revised["groups"]["blocked"]["tasks"].remove("d_peer")
    case.set_policy(revised)
    proposed_plan, new_slots = explain_selector_policy(case, replacement=True)
    require(proposed_plan == plan, "membership changed the pinned DAG")
    require(case.snapshot() == initial_snapshot, "explain changed the store")
    require(
        old_slots | {"b_routed": "peer", "d_peer": "primary"} == new_slots,
        "wrong eligibility change",
    )

    table = f"{case.schema}acceptance" if case.pg else "accepted"
    digest = "outcome" if case.pg else "digest"

    def peer_receipt():
        return case.rows(
            f"SELECT commit_id, {digest} FROM {table} WHERE task = 'd_peer'"
        )

    case.set_policy(config)
    with case.live(case.cli("run")) as original:
        wait_for(case.cwd / "a_held.effect", original)
        wait_for(case.cwd / "d_peer.effect", original)
        deadline = monotonic() + 5
        while not (receipt := peer_receipt()):
            require(
                monotonic() < deadline, "peer result not accepted before replacement"
            )
            sleep(0.02)
        initial = {row[0]: row for row in case.attempts()}
        require(
            initial.keys() == {"a_held", "d_peer"}
            and all(
                row[3:6] == (old_slots[task], 1, 1) for task, row in initial.items()
            ),
            f"initial claims did not match explanation: {initial}",
        )
        case.effects(initial)
        case.set_policy(revised | {"expected_revision": 1})
        resume = case.sdk("resume") if case.manifest else case.cli("resume")
        with case.live(resume) as replacement:
            # b cannot run on the blocked old primary; its first admission must
            # come from the new group membership while a's old fence is active.
            wait_for(case.cwd / "b_routed.effect", replacement)
            require(
                next(row for row in case.attempts() if row[0] == "b_routed")[3:6]
                == (new_slots["b_routed"], 1, 2),
                "new claim did not use the accepted replacement membership",
            )
            case.release.touch()
            completed = case.result("selector membership resume", replacement)
            case.result("superseded selector run", original, (0, 1))

    revisions = dict.fromkeys(VALUES, 2) | {"a_held": 1, "d_peer": 1}
    final = successful(
        case, completed, 2, new_slots | {"d_peer": old_slots["d_peer"]}, revisions
    )
    require(
        final["a_held"][:-1] == initial["a_held"][:-1], "old admission was replaced"
    )
    require(final["d_peer"] == initial["d_peer"], "accepted peer attempt was replaced")
    require(peer_receipt() == receipt, "accepted peer receipt changed")
    require(
        case.rows(f"SELECT DISTINCT definition FROM {case.schema}invocation")
        == [(plan,)],
        "admission and explain did not use the same DAG pin",
    )
    check_selector_snapshots(case, config, revised)
    check_selector_refusals(case, revision=2)
    if case.manifest is not None:
        check_yaml_exact_resume(case, revised, completed, final)


def check_yaml_placement_limits(case):
    before = case.snapshot()
    case.set_policy(selector_policy())
    for field, value, diagnostic in (
        ("trigger_rule", "all_done", "all_done"),
        ("deadline_at_ms", "1234", "deadline_at_ms"),
    ):
        case.manifest.write_text(
            MANIFEST.replace("after: [d_peer]", f"after: [d_peer]\n    {field}: {value}"),
            encoding="utf-8",
        )
        for args in (case.cli("run"), explain_command(case, "task", "a_held")):
            case.run(f"YAML placed {field}", args, codes=(2,), error=diagnostic)
            require(case.snapshot() == before, f"YAML {field} initialized or changed the store")
    case.manifest.write_text(MANIFEST, encoding="utf-8")
    require(not case.imports.exists(), "YAML scope refusals imported source")
    case.effects(())


def check_yaml_exact_resume(case, revised, completed, final):
    before, imports = case.snapshot(), case.imports.read_bytes()
    case.set_policy(revised | {"expected_revision": 1})
    case.run("YAML stale CAS", case.cli("resume"), codes=(2,))
    require(case.snapshot() == before, "stale YAML CAS changed the store")

    case.set_policy(revised | {"expected_revision": 2})
    for label, file in (("manifest", case.manifest), ("source", case.source)):
        original = file.read_bytes()
        file.write_bytes(original + b"\n# comment-only change\n")
        case.run(
            f"YAML {label} drift with current CAS", case.cli("resume"), codes=(2,),
            error="could not confirm placement activation",
        )
        require(case.snapshot() == before, f"YAML {label} drift changed retained native facts")
        file.write_bytes(original)
    require(case.imports.read_bytes() == imports, "a refused YAML resume imported source")
    case.manifest.unlink()
    case.source.unlink()
    case.config.unlink()
    require(json.loads(case.inspect()) == json.loads(completed), "YAML inspect lost retained values")
    check_retained_placement(case, final, slot="primary")
    require(case.snapshot() == before, "source-free YAML inspection changed the store")
    case.effects(VALUES)


def check_selector_snapshots(case, config, revised):
    # Check the active claim wire, not just the local runner's candidate filter.
    snapshot = "encode(snapshot, 'hex')" if case.pg else "hex(snapshot)"
    policies = case.rows(
        f"SELECT revision, {snapshot} FROM {case.schema}placement_policy ORDER BY revision"
    )
    require(
        [int(row[0]) for row in policies] == [1, 2], "wrong accepted policy history"
    )
    for (_, encoded), proposal in zip(policies, (config, revised), strict=True):
        native = json.loads(bytes.fromhex(encoded))
        require(
            all(
                native["groups"][group]
                == {
                    field: sorted(entry.get(field, []))
                    for field in ("tasks", "children")
                }
                for group, entry in proposal["groups"].items()
            ),
            "native policy did not retain exact membership",
        )
        workers = {facts["slot"]: facts for facts in native["workers"].values()}
        require(workers.keys() == proposal["profiles"].keys(), "wrong accepted slots")
        for slot, profile in proposal["profiles"].items():
            for field in ("allow", "exclude"):
                selection = profile.get(field, {})
                stored = workers[slot][field]
                groups = {
                    (item["name"], item["scope"].capitalize())
                    for item in selection.get("groups", [])
                }
                require(
                    stored["tasks"] == sorted(selection.get("tasks", []))
                    and {(item["name"], item["scope"]) for item in stored["groups"]}
                    == groups,
                    f"native policy lost {slot}'s {field} selection",
                )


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


def check_eligible_fallback(journey, postgres):
    requirements = {task: ["write"] if task in ("a_held", "b_routed", "c_capped") else ["read"]
                    for task in VALUES}
    for name, single_worker in (("eligible_fallback", False), ("combined_cohort", True)):
        case = Case(journey, name, postgres)
        case.release.touch()
        routes = ["combined"] if single_worker else ["primary", "peer", "combined"]
        profiles = {"combined": {"capabilities": ["read", "write"]}}
        if not single_worker:
            profiles.update(primary={"capabilities": ["write"], "online": False},
                            peer={"capabilities": ["read"], "exclude": {"tasks": ["e_joined"]}})
        config = {
            "groups": {"pipeline": {"tasks": ["a_held", "b_routed"], "children": []}},
            "group_routes": {"pipeline": routes},
            "requires": requirements,
            "profiles": profiles,
        }
        case.set_policy(config)
        stdout = case.run("run with eligible alternative", case.cli("run"))
        # d_peer is eligible on both slots; its report can name the slot
        # or the native worker. Read the retained slot before checking all pins.
        read_slot = next(row[3] for row in case.attempts() if row[0] == "d_peer")
        require(read_slot in (["combined"] if single_worker else ["combined", "peer"]),
                "read task escaped the online cohort")
        slots = dict.fromkeys(VALUES, "combined") | {"d_peer": read_slot}
        initial = successful(case, stdout, 1, slots, dict.fromkeys(VALUES, 1))
        case.set_policy(config | {"expected_revision": 1})
        require(successful(case, case.run("resume eligible alternative", case.cli("resume")),
                           2, slots, dict.fromkeys(VALUES, 1)) == initial,
                "resume re-admitted an accepted task")


def check_preferred_worker(case):
    # Exactly one ready task at a time. The preferred slot is not the first
    # launched member, and the choice does not rely on which worker scans first.
    case.source.write_text("""\
from pathlib import Path
from flow_sdk.local import task

@task
def extract():
    with Path("extract.effect").open("ab") as effect:
        effect.write(b"once\\n")
    return 42

@task(inputs={"value": "extract"})
def load(value):
    assert value == 42
    with Path("load.effect").open("ab") as effect:
        effect.write(b"once\\n")
    return False
""", encoding="utf-8")
    case.set_policy({
        "profiles": {"a_peer": {"capabilities": ["write"]}, "z_preferred": {}},
        "requires": {"load": ["write"]},
        "prefer": {"extract": "z_preferred", "load": "z_preferred"},
    })
    start = case.cli("run") if case.pg else case.sdk("run")
    output = case.run("run with eligible and hard-denied preferences", start)
    report = json.loads(output)
    require(report.pop("placement_revision") == 1, "incorrect placement revision")
    check_report(json.dumps(report), {"extract": ("succeeded", 42), "load": ("succeeded", False)})
    state = "complete" if case.pg else "accepted"
    attempts = case.attempts()
    require(
        [(row[0], *row[3:]) for row in attempts] == [
            ("extract", "z_preferred", 1, 1, state),
            ("load", "a_peer", 1, 1, state),
        ],
        f"eligible preference or hard-capability fallback did not win: {attempts}",
    )
    case.effects(("extract", "load"))
    case.source.unlink()
    case.config.unlink()
    require(json.loads(case.inspect()) == json.loads(output), "stopped report changed")
    extract = json.loads(discover(case, "extract"))
    load = json.loads(discover(case, "load"))
    require(
        set(extract["compatible_registered_workers"]) == {row[2] for row in attempts}
        and load["compatible_registered_workers"] == [attempts[1][2]],
        "preferences changed native compatibility",
    )
    print("Eligible idle preference: extract=z_preferred; hard-denied load=a_peer; both epoch 1, revision 1", flush=True)


def check_busy_fallback(case):
    # Make the two contested tasks ready only after the primary crosses
    # its body barrier. Initial claim order is intentionally unspecified.
    case.exact = case.exact.replace(
        b"@task\ndef b_routed", b'@task(after=["d_peer"])\ndef b_routed'
    ).replace(
        b"@task\ndef c_capped", b'@task(after=["d_peer"])\ndef c_capped'
    ).replace(
        b"def d_peer():\n",
        b"""def d_peer():
    deadline = monotonic() + 8
    while not Path("a_held.effect").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("primary did not enter the held task")
        sleep(0.01)
""",
    )
    case.source.write_bytes(case.exact)
    config = policy()
    config["groups"] = {
        "held": {"tasks": ["a_held"], "children": []},
        "routed": {"tasks": ["b_routed"], "children": []},
    }
    config["group_routes"] = {"held": ["primary"], "routed": ["primary", "peer"]}
    config["prefer"] = {"b_routed": "primary", "c_capped": "peer"}
    case.set_policy(config)
    with case.live(case.cli("run")) as runner:
        wait_for(case.cwd / "a_held.effect", runner)
        wait_for(case.cwd / "b_routed.effect", runner)
        in_flight = {row[0]: row for row in case.attempts()}
        require(
            in_flight.keys() == {"a_held", "d_peer", "b_routed"}
            and in_flight["a_held"][3:] == ("primary", 1, 1, "active" if case.pg else "dispatch")
            and in_flight["b_routed"][3:6] == ("peer", 1, 1),
            f"fallback failed to use the eligible peer while retaining the primary fence: {in_flight}",
        )
        [(epoch, state)] = case.rows(
            f"SELECT epoch, state FROM {case.schema}invocation WHERE task = 'c_capped'"
        )
        require(int(epoch) == 0 and state == "ready", "fallback consumed an ineligible write claim")
        case.release.touch()
        completed = successful(
            case, case.result("finish eligible fallback", runner), 1,
            INITIAL | {"b_routed": "peer"}, dict.fromkeys(VALUES, 1),
        )
        for task, attempt in in_flight.items():
            require(completed[task][:-1] == attempt[:-1], "fallback replaced an original claim")
    print("Busy preference: b_routed=peer while a_held=primary and c_capped epoch 0; original fences retained", flush=True)


def check_offline_retention(case, *, all_offline=False):
    offline = policy(unavailable="offline")
    offline["profiles"]["replacement"]["exclude"] = {"tasks": ["a_held"]}
    accepted = () if all_offline else ("d_peer",)
    if all_offline:
        offline["profiles"]["peer"]["online"] = False
    case.set_policy(offline | {"retain_offline": True})
    first_run = case.sdk("run") if case.pg else case.cli("run")
    output = case.run("retain offline work", first_run, codes=(1,))
    report = json.loads(output)
    require(report.pop("placement_revision") == 1, "wrong initial policy revision")
    check_report(json.dumps(report), {
        task: ("succeeded", value) if task in accepted else ("pending", NO_VALUE)
        for task, value in VALUES.items()
    })
    case.effects(accepted)
    initial_attempts = case.attempts()
    require(
        [row[0] for row in initial_attempts] == list(accepted),
        "an offline task consumed an attempt",
    )
    require(
        case.rows(f"SELECT logical_id FROM {case.schema}worker") ==
        ([] if all_offline else [("peer",)]),
        "an offline profile was registered",
    )
    rows = case.rows(
        f"SELECT task, epoch FROM {case.schema}invocation ORDER BY task"
    )
    require(
        {task: int(epoch) for task, epoch in rows}
        == {task: int(task in accepted) for task in VALUES},
        "offline waiting consumed an epoch",
    )
    receipt_table = f"{case.schema}acceptance" if case.pg else "accepted"
    receipt_sql = f"SELECT * FROM {receipt_table} WHERE task = 'd_peer'"
    peer_receipt = case.rows(receipt_sql)
    require(len(peer_receipt) == len(accepted), "incorrect independent receipt count")

    before = case.snapshot()
    original_source = case.source.with_suffix(".saved")
    case.source.rename(original_source)
    case.config.unlink()
    require(json.loads(case.inspect()) == json.loads(output), "stopped report changed")
    blocked = json.loads(discover(case, "c_capped"))
    require(
        blocked["placement_revision"] == 1 and blocked["attempts"] == []
        and blocked["compatible_registered_workers"] == []
        and [worker["worker_slot"] for worker in blocked["current_workers"]]
        == ([] if all_offline else ["peer"]),
        "discovery confused offline profiles with admissions",
    )
    offline_profiles = {profile["worker_slot"]: profile for profile in blocked["offline_profiles"]}
    require(
        offline_profiles["primary"]["compatible"] is True
        and offline_profiles["primary"]["reasons"] == []
        and offline_profiles["replacement"]["compatible"] is True,
        "discovery lost compatible offline capacity",
    )
    routed = json.loads(discover(case, "a_held"))
    rejected = {profile["worker_slot"]: profile for profile in routed["offline_profiles"]}[
        "replacement"
    ]
    require(
        rejected["compatible"] is False
        and {reason["code"] for reason in rejected["reasons"]}
        == {"explicitly_excluded", "slot_mismatch"},
        "discovery lost the hard-policy exclusion or route",
    )
    if not all_offline:
        peer = json.loads(discover(case, "d_peer"))
        require(
            peer["compatible_registered_workers"] ==
            [peer["current_workers"][0]["worker_incarnation"]]
            and peer["current_workers"][0].keys() == {"worker_incarnation", "worker_slot"}
            and not any(profile["compatible"] for profile in peer["offline_profiles"]),
            "discovery confused retained registration with an offline profile or liveness",
        )
    sdk_found = case.run("SDK discover pending", case.sdk("discover_pending", "c_capped"))
    require(json.loads(sdk_found) == blocked, "SDK discovery disagreed with source-free CLI")
    require(case.snapshot() == before, "source-free discovery changed durable state")
    if not all_offline:
        check_damaged_offline_policy(case)
        before = case.snapshot()
    original_source.rename(case.source)

    original_policy_sql = f"SELECT snapshot FROM {case.schema}placement_policy WHERE revision = 1"
    original_policy = case.rows(original_policy_sql)
    imports = case.imports.read_bytes() if case.imports.exists() else None
    case.run(
        "resume without replacement",
        [case.journey.flow, "resume", case.source, *case.storage],
        codes=(2,),
    )
    replacement = policy(replacement=True)
    refusals = [
        (offline | {"expected_revision": 1}, "offline capacity"),
        (replacement | {"expected_revision": 2}, "could not confirm placement activation"),
    ]
    for proposed, message in refusals:
        case.set_policy(proposed)
        case.run("refuse replacement", case.cli("resume"), codes=(2,), error=message)
        require(case.snapshot() == before, "refused resume changed retained state")
    require(
        (case.imports.read_bytes() if case.imports.exists() else None) == imports,
        "stopped reads or refused resume imported task code",
    )
    case.effects(accepted)

    case.release.touch()
    case.set_policy(replacement)
    resume = case.cli("resume") if case.pg else case.sdk("resume")
    claims = successful(
        case, case.run("resume with compatible replacement", resume), 2,
        dict.fromkeys(("a_held", "b_routed", "c_capped"), "replacement")
        | dict.fromkeys(("d_peer", "e_joined"), "peer"),
        {task: 1 if task in accepted else 2 for task in VALUES},
    )
    if accepted:
        require(claims["d_peer"] == initial_attempts[0], "resume replaced peer's fence")
        require(case.rows(receipt_sql) == peer_receipt, "resume changed peer's receipt")
    require(case.rows(original_policy_sql) == original_policy, "resume changed historical policy")
    found = json.loads(discover(case, "c_capped"))
    require(
        found["invocation"] == blocked["invocation"]
        and found["definition"] == blocked["definition"]
        and found["compatible_registered_workers"] == [claims["c_capped"][2]]
        and [profile["worker_slot"] for profile in found["offline_profiles"]] == ["primary"]
        and len(found["attempts"]) == 1
        and found["attempts"][0]["placement_revision"] == 2,
        "replacement did not admit the exact retained invocation under revision 2",
    )


def check_offline_policy_update(case, *, definitions=False):
    accepted = "complete" if case.pg else "accepted"
    active = "active" if case.pg else "dispatch"
    receipt_table = f"{case.schema}acceptance" if case.pg else "accepted"
    receipts_from = f"SELECT * FROM {receipt_table}"
    peer_sql = f"{receipts_from} WHERE task = 'd_peer'"
    queued_sql = (
        f"SELECT task, epoch, state FROM {case.schema}invocation "
        "WHERE task IN ('b_routed', 'c_capped') ORDER BY task"
    )
    queued = [(task, "0" if case.pg else 0, "ready") for task in ("b_routed", "c_capped")]
    policy_sql = f"SELECT snapshot FROM {case.schema}placement_policy WHERE revision = 1"
    initial = policy()
    if definitions:
        def explain_capped():
            return json.loads(case.run("explain definition support",
                                       explain_command(case, "task", "c_capped")))

        case.set_policy(initial)
        case.source.write_bytes(case.exact.replace(b"return 17", b"return 18", 1))
        old_revision = explain_capped()["plan_revision"]
        case.source.write_bytes(case.exact)
        exact_revision = explain_capped()["plan_revision"]
        require(old_revision != exact_revision, "revision test did not change the executable pin")
        supported = {task: exact_revision for task in ("a_held", "b_routed", "c_capped")}
        stale = supported | {"c_capped": old_revision}
        initial["profiles"]["primary"]["supported"] = supported
        initial["profiles"]["replacement"]["supported"] = stale
        initial["profiles"]["peer"]["supported"] = {
            "b_routed": old_revision, "d_peer": exact_revision, "e_joined": exact_revision,
        }

        # The same declaration alone is impossible; an exact offline
        # alternative changes the diagnosis without granting an admission.
        before = case.snapshot()
        for proposal, diagnostic in (
            (initial["profiles"]["replacement"], "impossible configuration"),
            (initial["profiles"]["replacement"] | {"supported": supported}, "offline capacity"),
        ):
            profiles = initial["profiles"] | {
                "primary": initial["profiles"]["primary"] | {"supported": stale},
                "replacement": proposal,
            }
            case.set_policy(initial | {"profiles": profiles})
            matches = {row["worker"]: row for row in explain_capped()["matches"]}
            require(
                matches["primary"]["online"]
                and not matches["primary"]["compatible"]
                and matches["primary"]["reasons"] == [{"code": "unsupported_revision"}]
                and not matches["replacement"]["online"]
                and matches["replacement"]["compatible"] == (diagnostic == "offline capacity"),
                "explain confused unsupported executable support with offline capacity",
            )
            case.run("refuse unsupported or offline revision", case.cli("run"), codes=(2,),
                     error=diagnostic)
            require(case.snapshot() == before and not case.imports.exists(),
                    "definition preflight opened the store or imported source")
    case.set_policy(initial)
    with case.live(case.cli("run")) as original:
        wait_for(case.cwd / "a_held.effect", original)
        wait_for(case.cwd / "d_peer.effect", original)
        deadline = monotonic() + 8
        while not (peer_receipt := case.rows(peer_sql)):
            require(monotonic() < deadline, "peer did not accept before the policy edit")
            sleep(0.02)
        first, peer = case.attempts()
        require(
            first[0] == "a_held" and first[3:] == ("primary", 1, 1, active)
            and peer[0] == "d_peer" and peer[3:] == ("peer", 1, 1, accepted),
            "did not reach the original live fence and peer receipt cut",
        )
        require(case.rows(queued_sql) == queued, "targets were not queued at epoch zero")
        case.effects(("a_held", "d_peer"))

        # Withdraw primary's compatibility while it holds its original fence.
        # The unchanged requirements now have only the offline replacement.
        offline = policy(replacement=True)
        offline["profiles"]["replacement"]["online"] = False
        if definitions:
            offline["group_routes"]["route"] = ["primary", "replacement"]
            offline["profiles"]["peer"] = initial["profiles"]["peer"]
            offline["profiles"]["primary"] = {
                "capabilities": ["write"], "supported": dict.fromkeys(supported, old_revision),
            }
            offline["profiles"]["replacement"]["supported"] = supported
            offline["profiles"]["stale"] = {
                "online": False, "capabilities": ["write"], "supported": stale,
                "allow": {"groups": [{"name": "route", "scope": "recursive"}],
                          "tasks": ["c_capped"]},
                "exclude": {"tasks": ["b_routed"]},
            }
        else:
            offline["profiles"]["primary"] = {"capabilities": []}
        offline["retain_offline"] = True
        imports = case.imports.read_bytes()
        original_policy = case.rows(policy_sql)
        case.set_policy(offline)
        with case.live(case.cli("resume")) as replacement:
            deadline = monotonic() + 8
            while True:
                observed = json.loads(case.inspect())
                if observed["placement_revision"] == 2:
                    break
                if replacement.poll() is not None:
                    case.result("install offline-only policy while original fence is live", replacement)
                    raise AssertionError("replacement exited before installing its policy")
                require(monotonic() < deadline, "offline policy did not install while original was live")
                sleep(0.02)
            found = json.loads(discover(case, "b_routed"))
            capped = json.loads(discover(case, "c_capped"))
            for report in (found, capped):
                require(
                    report["placement_revision"] == 2
                    and report["attempts"] == report["compatible_registered_workers"] == []
                    and {worker["worker_slot"] for worker in report["current_workers"]}
                    == {"peer", "primary"}
                    and {p["worker_slot"] for p in report["offline_profiles"] if p["compatible"]}
                    == {"replacement"},
                    "new policy did not distinguish offline compatibility from admission",
                )
                if definitions:
                    worker = next(w for w in report["current_workers"]
                                  if w["worker_slot"] == "primary")
                    explanation = json.loads(case.run("inspect new incarnation's hard denial", [
                        case.journey.flow, "inspect-placement",
                        *(report["invocation"][key] for key in ("run", "revision", "task")),
                        worker["worker_incarnation"], *case.storage,
                    ]))
                    require(explanation["policy"] == {
                        "status": "denied", "code": "incompatible",
                        "reasons": [{"code": "unsupported_revision"}],
                    }, "new primary was denied for something other than executable support")
            if definitions:
                stale_profile = next(p for p in capped["offline_profiles"]
                                     if p["worker_slot"] == "stale")
                require(not stale_profile["compatible"]
                        and stale_profile["reasons"] == [{"code": "unsupported_revision"}],
                        "an offline stale declaration gained exact executable support")
                excluded = next(p for p in found["offline_profiles"] if p["worker_slot"] == "stale")
                require(not excluded["compatible"] and excluded["reasons"] == [
                    {"code": "explicitly_excluded"}, {"code": "slot_mismatch"},
                ], "exact executable support bypassed group exclusion or the hard route")
            require(
                case.rows(queued_sql) == queued and case.attempts() == [first, peer]
                and case.rows(peer_sql) == peer_receipt,
                "offline update changed an epoch or an original fence",
            )
            require(case.imports.read_bytes() == imports, "offline edit imported task source")
            case.effects(("a_held", "d_peer"))
            case.release.touch()
            offline_report = json.loads(case.result("drain retained offline cut", replacement, (1,)))
            case.result("original fence completes after policy edit", original, (1,))

    require(offline_report.pop("placement_revision") == 2, "wrong offline policy revision")
    check_report(json.dumps(offline_report), {
        task: ("succeeded", value) if task in ("a_held", "d_peer") else ("pending", NO_VALUE)
        for task, value in VALUES.items()
    })
    completed_first = (*first[:-1], accepted)
    require(
        case.attempts() == [completed_first, peer] and case.rows(peer_sql) == peer_receipt
        and case.rows(queued_sql) == queued,
        "offline drain did not preserve the original fence, receipt and queued epoch",
    )
    receipt_sql = f"{receipts_from} WHERE task IN ('a_held', 'd_peer') ORDER BY task"
    receipts = case.rows(receipt_sql)

    # Compare the entire settled store; a renewable live lease would change
    # PostgreSQL's dump independently of the refused proposal.
    before, imports = case.snapshot(), case.imports.read_bytes()
    current = dict(offline, expected_revision=2)
    impossible = current | {
        "profiles": offline["profiles"] | {"replacement": {"online": False}}
    }
    changed_requires = current | {"requires": initial["requires"] | {"c_capped": []}}
    for proposal, diagnostic in (
        (dict(current, retain_offline=False), "offline capacity"),
        (impossible, "impossible configuration"),
        (changed_requires, "could not confirm placement activation"),
        (offline, "could not confirm placement activation"),
    ):
        case.set_policy(proposal)
        case.run("refuse offline policy update", case.cli("resume"), codes=(2,), error=diagnostic)
        require(case.snapshot() == before, "refusal changed the settled offline cut")
    require(case.imports.read_bytes() == imports, "refusal imported task source")
    case.effects(("a_held", "d_peer"))

    # Enable the replacement in place of primary to stay within two online slots.
    online = offline | {
        "expected_revision": 2,
        "profiles": offline["profiles"] | {
            "primary": offline["profiles"]["primary"] | {"online": False},
            "replacement": {"capabilities": ["write"]},
        },
    }
    if definitions:
        online["profiles"]["replacement"]["supported"] = supported
    del online["retain_offline"]
    case.set_policy(online)
    final = successful(
        case, case.run("claim the exact retained work", case.sdk("resume")), 3, REPLACED,
        dict.fromkeys(VALUES, 3) | {"a_held": 1, "d_peer": 1},
    )
    finished = json.loads(discover(case, "b_routed"))
    require(
        finished["invocation"] == found["invocation"] and finished["definition"] == found["definition"]
        and final["a_held"] == completed_first and final["d_peer"] == peer
        and case.rows(receipt_sql) == receipts and case.rows(policy_sql) == original_policy,
        "eligible replacement lost exact invocation or historical admission/receipt",
    )
    print("Offline policy update: original revision 1 accepted; revision 2 target epoch 0; "
          "eligible revision 3 completed once with original receipts", flush=True)


def check_worker_loss(case):
    (case.cwd / "lose-child").touch()
    case.set_policy(policy())
    with case.live(case.cli("run")) as runner:
        wait_for(case.cwd / "a_held.effect", runner)
        wait_for(case.cwd / "d_peer.effect", runner)
        case.release.touch()
        case.result("configured child exchange loss", runner, (2,))
    report = json.loads(case.inspect())
    expected = "pending" if case.pg else "held"
    require(report["tasks"]["a_held"]["status"] == expected, "wrong projection after child loss")
    require(
        {row[0] for row in case.attempts()} == {"a_held", "d_peer"},
        "loss consumed another claim",
    )
    case.effects(("a_held", "d_peer"))


def check_prepared_scalar(case, outcome):
    source = """\
from pathlib import Path
from time import monotonic, sleep
from flow_sdk.local import task

@task(loss_policy="retry_safe")
def producer():
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"once\\n")
    until = monotonic() + 60
    while not Path("release").exists():
        assert monotonic() < until
        sleep(0.02)
    return 42

@task(inputs={"value": "producer"})
def consumer(value):
    assert value == 42
    with Path("consumer.effect").open("ab") as effect:
        effect.write(b"once\\n")
    return None
"""
    case.source.write_text(source, encoding="utf-8")
    case.set_policy({"profiles": {"original": {}}})
    committed = outcome == "committed"
    stale = outcome == "stale"
    pg = case.journey
    pin_sql = """
        SELECT json_build_array(id, epoch, placement_revision, deadline_ms, state,
                                convert_from(preview_completion, 'UTF8'))
        FROM flow_native_v1.attempt WHERE task='producer'
    """

    def attempt():
        return json.loads(pg.sql(case.pg, pin_sql))

    def before_reply():
        if stale:
            case.run("cancel the prepared original fence",
                     [pg.flow, "cancel", "producer", "--postgres"])
        elif not committed:
            # The final statement starts, times out, and cannot later commit.
            pg.sql(case.pg, """
                CREATE FUNCTION public.reject_final() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM pg_sleep(3);
                    RAISE EXCEPTION 'fixture rollback';
                END $$;
                CREATE TRIGGER reject_final BEFORE INSERT ON flow_native_v1.acceptance
                FOR EACH ROW EXECUTE FUNCTION public.reject_final();
            """)

    with _hold_worker_commit_ready(
        pg, "acceptance", commit_number=3 if committed else 2,
        before_reply=before_reply, withhold=committed, idle_timeout=65 if committed else 15,
    ) as (directory, ready, retired):
        proxy = pg.flow_env(case.pg, address=f"host='{directory}'")
        with case.live(case.cli("run"), env=proxy) as original:
            wait_for(case.cwd / "producer.effect", original)
            first = attempt()
            require(first[1:3] == [1, 1], "wrong initial placement fence")
            case.set_policy({"profiles": {"replacement": {}}, "expected_revision": 1})
            if committed:
                with case.live(case.cli("resume")) as replacement:
                    until = monotonic() + 45
                    while time_ns() // 1_000_000 <= first[3]:
                        require(monotonic() < until, "renewal did not reach the first lease deadline")
                        for label, process in (("original", original), ("replacement", replacement)):
                            if process.poll() is not None:
                                stdout, stderr = process.communicate()
                                raise AssertionError(f"{label} exited {process.returncode} before release: "
                                                     f"{stdout}{stderr}")
                        sleep(0.04)
                    renewed = attempt()
                    require(renewed[:3] == first[:3] and renewed[3] > first[3],
                            "replacement did not preserve the renewed original fence")
                    require(json.loads(case.inspect())["placement_revision"] == 2,
                            "replacement did not install its own policy")
                    case.release.touch()
                    observed = json.loads(case.result("original final ACK loss", original, (0, 1)))
                    finished = json.loads(case.result("replacement consumes original receipt", replacement))
            else:
                case.release.touch()
                stdout, stderr = original.communicate(timeout=10)
                require(original.returncode == 2 and (stale or not stdout),
                        "unaccepted publication was acknowledged")
                expected = "completion refused by the native fence" if stale else "completion not confirmed"
                require(expected in stderr, f"wrong publication diagnostic: {stderr}")
        require(ready.is_set() and retired.wait(1), "acceptance owner did not retire at the fault")

    pinned = attempt()
    require(pinned[:3] == first[:3] and pinned[5], "the original prepared envelope was lost")
    commit = json.loads(pinned[5])["completion"]["commit"]
    rows = "SELECT task, attempt, commit_id FROM flow_native_v1.acceptance ORDER BY task"
    if committed:
        require(observed["tasks"]["producer"]["value"] == 42
                and finished["tasks"]["consumer"]["value"] is None
                and pinned[4] == "complete", "readback failed to settle the original result")
        require(("producer", pinned[0], commit) in case.rows(rows),
                "the accepted receipt changed identity")
        require([(row[0], row[4], row[5]) for row in case.attempts()]
                == [("consumer", 1, 2), ("producer", 1, 1)], "old policy admitted new work")
        case.effects(("producer", "consumer"))
    else:
        if not stale:
            require(pinned[4] == "active" and not case.rows(rows),
                    "unconfirmed handoff settled before its lease expired")
            wait_past(pinned[3])
            require(json.loads(case.inspect())["tasks"]["producer"] == {"status": "held"},
                    "expired prepared receipt was exposed as retryable")
        finished = json.loads(case.run("resume with replacement", case.cli("resume"), codes=(1,)))
        require(finished["tasks"] == {"producer": {"status": "held"}, "consumer": {"status": "blocked"}}
                and attempt() == [*pinned[:4], "held", pinned[5]]
                and not case.rows(rows) and len(case.attempts()) == 1,
                "replacement changed the held attempt or replayed its body")
        case.effects(("producer",))
    case.source.unlink()
    require(json.loads(case.inspect()) == finished, "source-free inspection changed the receipts")
    print(f"Configured scalar {outcome}: original fence and prepared completion retained", flush=True)


def check_stale_claim(case, *, replacement_slot="replacement"):
    case.source.write_text("""\
from pathlib import Path
from flow_sdk.local import task

@task
def producer():
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"once\\n")
    return False
""", encoding="utf-8")
    case.set_policy({"profiles": {"original": {}}})
    pg = case.journey
    seen_ready, installed_replacement = Event(), Event()
    release_ready, release_replacement = Event(), Event()

    def pause_reply(entered, release):
        entered.set()
        require(release.wait(5), "fixture did not release the selected PostgreSQL reply")

    # On the old command session, wait at ready-list readback (after attach,
    # revision read and expiry scan). On the replacement, hold owner attachment
    # after the policy publication so neither worker has yet made a claim.
    with _hold_worker_commit_ready(
        pg, "commands", commit_number=4, withhold=False,
        before_reply=lambda: pause_reply(seen_ready, release_ready),
    ) as (old_address, old_ready, _):
        old_env = pg.flow_env(case.pg, address=f"host='{old_address}'")
        with case.live(case.cli("run"), env=old_env) as old:
            try:
                require(seen_ready.wait(8), "original worker did not reach the ready-list cut")
                require(not case.attempts(), "old worker claimed before the ready-list cut")
                [original] = json.loads(discover(case, "producer"))["current_workers"]
                case.set_policy({"profiles": {replacement_slot: {}}, "expected_revision": 1})
                with _hold_worker_commit_ready(
                    pg, "commands", commit_number=1, withhold=False,
                    before_reply=lambda: pause_reply(installed_replacement, release_replacement),
                ) as (new_address, new_ready, _):
                    new_env = pg.flow_env(case.pg, address=f"host='{new_address}'")
                    with case.live(case.cli("resume"), env=new_env) as replacement:
                        try:
                            require(installed_replacement.wait(5), "replacement did not publish its head")
                            [current] = json.loads(discover(case, "producer"))["current_workers"]
                            require(
                                current["worker_slot"] == replacement_slot
                                and current["worker_incarnation"] != original["worker_incarnation"],
                                "replacement reused the original registration",
                            )
                            release_ready.set()
                            report = json.loads(case.result("old ready-list claim on replaced policy", old, (1,)))
                            require(old_ready.is_set() and report == {
                                "version": 1, "placement_revision": 2,
                                "tasks": {"producer": {"status": "pending"}},
                            } and not case.attempts(), "an old ready list granted a stale fresh claim")
                        finally:
                            release_replacement.set()
                        final = json.loads(case.result("first claim under replacement", replacement))
                        require(new_ready.is_set(), "replacement owner missed the fixture cut")
            finally:
                release_ready.set()
    require(final["tasks"]["producer"]["value"] is False
            and [row[2:6] for row in case.attempts()]
            == [(current["worker_incarnation"], replacement_slot, 1, 2)],
            "replacement did not obtain the only fresh fence")
    case.effects(("producer",))
    print("Configured scalar stale ready-list claim: only the replacement admitted the body", flush=True)


DRAIN_DAG = """\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


def hold(name):
    deadline = monotonic() + 30
    while not Path(name + ".release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)


@task
def kept():
    record("kept")
    hold("kept")
    return 11


@task
def revoked():
    record("revoked")
    hold("revoked")
    return 12


@task
def moved():
    record("moved")
    return 13


@task(inputs={"value": "kept"})
def after_kept(value):
    record("after_kept")
    return value + 1


@task(after=["revoked"])
def after_revoked():
    record("after_revoked")
    return 15
"""


def placement_denial(case, task, incarnation):
    found = json.loads(discover(case, task))
    return json.loads(case.run(f"inspect {task} denial", [
        case.journey.flow, "inspect-placement",
        *(found["invocation"][key] for key in ("run", "revision", "task")),
        incarnation, *case.storage,
    ]))["policy"]


def wait_rows(case, statement, expected, proc, label):
    deadline = monotonic() + 10
    while (rows := case.rows(statement)) != expected:
        require(proc is None or proc.poll() is None, f"{label}: runner exited early")
        require(monotonic() < deadline, f"{label}: observed {rows}")
        sleep(0.02)


def check_drain_revocation(case):
    """WP10: drain and capability update with explicit task revocation.

    An ordinary capability/roster edit stops the original incarnations from
    admitting new work but leaves both admitted grants valid: one completes on
    its original fence and its consumer is admitted under the new revision.
    Explicit cancellation is the only revocation; it leaves a native hold that
    rejects the late result, and later policy edits neither clear nor redispatch
    it.
    """
    case.source.write_text(DRAIN_DAG, encoding="utf-8")
    finished = "complete" if case.pg else "accepted"
    active = "active" if case.pg else "dispatch"
    held = "held"
    receipt_table = f"{case.schema}acceptance" if case.pg else "accepted"
    states_sql = f"SELECT task, epoch, state FROM {case.schema}invocation ORDER BY task"
    receipt_sql = f"SELECT * FROM {receipt_table} ORDER BY task"
    requires = {"kept": ["write"], "after_kept": ["write"], "revoked": ["read"],
                "after_revoked": ["read"], "moved": ["move"]}
    # Revision 1: moved has only offline coverage; each online slot admits
    # exactly one held body.
    case.set_policy({
        "requires": requires,
        "profiles": {
            "primary": {"capabilities": ["write"]},
            "peer": {"capabilities": ["read"]},
            "replacement": {"capabilities": ["write", "read", "move"], "online": False},
        },
        "retain_offline": True,
    })
    releases = [case.cwd / "kept.release", case.cwd / "revoked.release"]
    try:
        with case.live(case.cli("run")) as original:
            wait_for(case.cwd / "kept.effect", original)
            wait_for(case.cwd / "revoked.effect", original)
            first = {row[0]: row for row in case.attempts()}
            require(
                first.keys() == {"kept", "revoked"}
                and first["kept"][3:] == ("primary", 1, 1, active)
                and first["revoked"][3:] == ("peer", 1, 1, active),
                f"did not reach two original live fences: {first}",
            )
            # Drain the original roster by a pure capability/roster edit:
            # primary loses write and both original slots are offline. Only
            # the replacement can admit new work under revision 2.
            case.set_policy({
                "requires": requires,
                "profiles": {
                    "primary": {"capabilities": [], "online": False},
                    "peer": {"capabilities": ["read"], "online": False},
                    "replacement": {"capabilities": ["write", "read", "move"]},
                },
                "expected_revision": 1,
            })
            with case.live(case.cli("resume")) as replacement:
                wait_for(case.cwd / "moved.effect", replacement)
                wait_rows(case, f"SELECT task, epoch, state FROM {case.schema}invocation "
                          "WHERE task = 'moved'", [("moved", "1" if case.pg else 1, finished)],
                          replacement, "moved acceptance")
                current = {row[0]: row for row in case.attempts()}
                require(
                    current["kept"] == first["kept"] and current["revoked"] == first["revoked"]
                    and current["moved"][3:6] == ("replacement", 1, 2),
                    f"capability edit changed an admitted grant or missed current policy: {current}",
                )
                found = json.loads(discover(case, "after_kept"))
                workers = {w["worker_slot"]: w["worker_incarnation"]
                           for w in found["current_workers"]}
                require(
                    found["placement_revision"] == 2 and workers.keys() == {"replacement"}
                    and first["kept"][2] not in found["compatible_registered_workers"]
                    and first["revoked"][2] not in found["compatible_registered_workers"],
                    f"drained incarnations remain eligible: {found}",
                )
                original_worker = placement_denial(case, "after_kept", first["kept"][2])
                require(original_worker["status"] == "denied"
                        and original_worker["code"] == "worker_not_accepted",
                        f"drained primary was not stopped: {original_worker}")

                # The ordinary grant survives the edit and completes on its
                # original fence; its consumer is admitted under revision 2.
                releases[0].touch()
                wait_for(case.cwd / "after_kept.effect", replacement)
                wait_rows(case, f"SELECT task, epoch, state FROM {case.schema}invocation "
                          "WHERE task IN ('after_kept', 'kept') ORDER BY task",
                          [(t, "1" if case.pg else 1, finished) for t in ("after_kept", "kept")],
                          original, "original grant acceptance")

                # Explicit revocation is task recovery, not a policy change.
                ack = json.loads(case.run("revoke one admitted task",
                                          [case.journey.flow, "cancel", "revoked", *case.storage]))
                require(ack == {"version": 1, "task": "revoked", "disposition": held},
                        f"wrong revocation acknowledgement: {ack}")
                revoked_view = {row[0]: row for row in case.attempts()}["revoked"]
                require(revoked_view[:-1] == first["revoked"][:-1] and revoked_view[-1] == held,
                        f"revocation did not keep the original fence as a hold: {revoked_view}")
                releases[1].touch()
                late, late_err = original.communicate(timeout=15)
                require(original.returncode == 2,
                        f"late revoked runner: {original.returncode}\n{late}\n{late_err}")
                drained = json.loads(case.result("replacement drains remaining work",
                                                 replacement, (1,)))
        # The revoked fence can be refused at renewal or at final acceptance;
        # neither path may publish the late result.
        diagnostics = ("local worker renewal refused by the native fence",
                       "completion refused by the native fence",
                       "local worker authority could not be confirmed")
        require(any(d in late_err for d in diagnostics)
                and not any(t in late + late_err for t in case.journey.sentinels),
                f"late revoked result was not refused by its fence: {late_err!r}")
    finally:
        for release in releases:
            release.touch()
    # PostgreSQL scalar keeps its bounded report on a definitive fence refusal;
    # it must show the hold, not the late value.
    late_report = json.loads(late) if late.strip() else None
    require(late_report is None or (case.pg and late_report["tasks"]["revoked"] == {"status": held}),
            f"refused runner reported a late outcome: {late!r}")
    require(drained.pop("placement_revision") == 2, "wrong drained policy revision")
    statuses = {task: entry["status"] for task, entry in drained["tasks"].items()}
    require(statuses == {"kept": "succeeded", "after_kept": "succeeded", "moved": "succeeded",
                         "revoked": "held", "after_revoked": "blocked"},
            f"wrong drained outcomes: {drained}")
    require(drained["tasks"]["after_kept"]["value"] == 12, "consumer read the wrong receipt")
    settled = {row[0]: row for row in case.attempts()}
    require(
        settled["kept"][:-1] == first["kept"][:-1] and settled["kept"][-1] == finished
        and settled["revoked"] == revoked_view
        and settled["after_kept"][3:] == ("replacement", 1, 2, finished)
        and settled.keys() == {"kept", "revoked", "moved", "after_kept"},
        f"drain did not keep the original grant or admit by current policy: {settled}",
    )
    case.effects(("kept", "revoked", "moved", "after_kept"))
    receipts = case.rows(receipt_sql)
    states = case.rows(states_sql)

    # A later capability edit does not clear the hold or redispatch it.
    case.set_policy({
        "requires": requires,
        "profiles": {
            "primary": {"capabilities": [], "online": False},
            "peer": {"capabilities": ["read"]},
            "replacement": {"capabilities": ["write", "read", "move"]},
        },
        "expected_revision": 2,
    })
    again = json.loads(case.run("later edit keeps the revocation hold", case.sdk("resume"),
                                codes=(1,)))
    require(again.pop("placement_revision") == 3 and again == drained,
            f"later policy edit changed the revoked hold: {again}")
    require(case.attempts() == list(settled.values()) and case.rows(receipt_sql) == receipts
            and case.rows(states_sql) == states, "later edit changed retained authority")
    case.effects(("kept", "revoked", "moved", "after_kept"))
    print("Drain and capability update: original fence accepted after revision 2; moved and "
          "after_kept admitted under revision 2; revoked held and never redispatched", flush=True)


PIN_DAG = """\
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


@task
def pinned():
    record("pinned")
    return 21


@task
def free():
    record("free")
    return 22
"""


def check_hard_pin_failover(case):
    """WP12: a hard pin waits; only configured eligible failover admits it."""
    case.source.write_text(PIN_DAG, encoding="utf-8")
    finished = "complete" if case.pg else "accepted"
    pin_sql = f"SELECT task, epoch, state FROM {case.schema}invocation WHERE task = 'pinned'"
    waiting = [("pinned", "0" if case.pg else 0, "ready")]
    receipt_table = f"{case.schema}acceptance" if case.pg else "accepted"
    free_sql = f"SELECT * FROM {receipt_table} WHERE task = 'free'"

    def config(route, standby=None, **extra):
        profiles = {
            "pin": {"capabilities": ["device"], "online": False},
            "other": {"capabilities": ["device"]},
        }
        if standby is not None:
            profiles["standby"] = {"capabilities": standby}
        return {
            "groups": {"pinned_group": {"tasks": ["pinned"], "children": []}},
            "group_routes": {"pinned_group": route},
            "requires": {"pinned": ["device"]},
            "profiles": profiles,
        } | extra

    def denial(incarnation):
        return placement_denial(case, "pinned", incarnation)

    def online_workers():
        found = json.loads(discover(case, "pinned"))
        return found, {w["worker_slot"]: w["worker_incarnation"] for w in found["current_workers"]}

    # The named worker is absent. An idle, capable, online peer is outside the
    # pin and must not claim it.
    case.set_policy(config(["pin"], retain_offline=True))
    report = json.loads(case.run("hard pin waits for its absent worker", case.cli("run"),
                                 codes=(1,)))
    require(report.pop("placement_revision") == 1
            and {t: e["status"] for t, e in report["tasks"].items()}
            == {"pinned": "pending", "free": "succeeded"}, f"wrong pinned wait: {report}")
    require(case.rows(pin_sql) == waiting and [r[0] for r in case.attempts()] == ["free"],
            "hard pin failed open or consumed an epoch")
    free_receipt = case.rows(free_sql)
    found, workers = online_workers()
    require(workers.keys() == {"other"} and found["compatible_registered_workers"] == []
            and [(p["worker_slot"], p["compatible"]) for p in found["offline_profiles"]]
            == [("pin", True)], f"pin discovery confused offline capacity: {found}")
    require(denial(workers["other"]) == {"status": "denied", "code": "incompatible",
                                         "reasons": [{"code": "slot_mismatch"}]},
            "the capable peer was not denied by the hard pin")

    # Without an explicit offline opt-in, the same wait is refused, not routed.
    before = case.snapshot()
    case.set_policy(config(["pin"], expected_revision=1))
    case.run("refuse a pin with only offline capacity", case.cli("resume"), codes=(2,),
             error="offline capacity")
    require(case.snapshot() == before, "refused pin changed retained state")

    # Configured failover to an ineligible standby still waits.
    case.set_policy(config(["pin", "standby"], [], expected_revision=1, retain_offline=True))
    report = json.loads(case.run("ineligible failover waits", case.cli("resume"), codes=(1,)))
    require(report.pop("placement_revision") == 2
            and report["tasks"]["pinned"] == {"status": "pending"}, f"failover failed open: {report}")
    require(case.rows(pin_sql) == waiting and [r[0] for r in case.attempts()] == ["free"],
            "ineligible failover admitted the pinned task")
    _, workers = online_workers()
    require(workers.keys() == {"other", "standby"}
            and denial(workers["standby"]) == {"status": "denied", "code": "incompatible",
                                               "reasons": [{"capability": "device",
                                                            "code": "missing_capability"}]}
            and denial(workers["other"])["reasons"] == [{"code": "slot_mismatch"}],
            "failover or peer lost its hard-policy reason")

    # An eligible configured failover admits the exact waiting invocation once.
    case.set_policy(config(["pin", "standby"], ["device"], expected_revision=2))
    report = json.loads(case.run("eligible failover claims", case.cli("resume")))
    require(report.pop("placement_revision") == 3
            and report["tasks"]["pinned"]["value"] == 21, f"failover did not finish: {report}")
    rows = {row[0]: row for row in case.attempts()}
    require(rows["pinned"][3:] == ("standby", 1, 3, finished)
            and rows.keys() == {"pinned", "free"} and case.rows(free_sql) == free_receipt,
            f"failover used the wrong slot or changed the peer receipt: {rows}")
    case.effects(("free", "pinned"))
    print("Hard pin: waited at epoch 0 beside an idle capable peer; ineligible failover waited; "
          "eligible failover admitted once at revision 3", flush=True)


def check_cases(journey, postgres):
    check_cli(Case(journey, "placement_cli", postgres))
    check_sdk(Case(journey, "placement_sdk", postgres))
    check_offline_retention(Case(journey, "placement_offline", postgres))
    check_offline_retention(Case(journey, "placement_all_offline", postgres), all_offline=True)
    check_offline_policy_update(Case(journey, "placement_offline_update", postgres))
    check_offline_policy_update(Case(journey, "placement_definition_update", postgres),
                               definitions=True)
    check_worker_loss(Case(journey, "placement_loss", postgres))
    check_selectors(Case(journey, "placement_selectors", postgres))
    check_selectors(Case(journey, "placement_yaml_selectors", postgres, yaml=True))
    check_eligible_fallback(journey, postgres)
    check_preferred_worker(Case(journey, "placement_preferred", postgres))
    check_busy_fallback(Case(journey, "placement_busy_fallback", postgres))
    check_drain_failover(journey, postgres)


def check_drain_failover(journey, postgres):
    check_drain_revocation(Case(journey, "placement_drain", postgres))
    check_hard_pin_failover(Case(journey, "placement_hard_pin", postgres))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use disposable socket-only PG16"
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PG16 image for --postgres"
    )
    selector = parser.add_mutually_exclusive_group()
    selector.add_argument("--prepared", action="store_true", help="only exercise prepared acceptance faults on PostgreSQL")
    selector.add_argument("--offline-update", action="store_true", help="only exercise the scalar offline policy update")
    selector.add_argument("--definition-update", action="store_true", help="only exercise exact worker definition eligibility and replacement")
    selector.add_argument("--drain-failover", action="store_true", help="only exercise drain/capability update, revocation and hard-pin failover (WP10, WP12)")
    args = parser.parse_args()
    if args.prepared and not args.postgres:
        parser.error("--prepared requires --postgres")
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
                    if args.prepared:
                        cases = [(Case(journey, f"placed_{outcome}", True), outcome)
                                 for outcome in ("committed", "unconfirmed", "stale")]
                        with ThreadPoolExecutor(max_workers=3) as pool:
                            list(pool.map(lambda item: check_prepared_scalar(*item), cases))
                        check_stale_claim(Case(journey, "placed_claim_race", True))
                    elif args.offline_update or args.definition_update:
                        check_offline_policy_update(Case(journey, "placement_offline_update", True),
                                                   definitions=args.definition_update)
                    elif args.drain_failover:
                        check_drain_failover(journey, True)
                    else:
                        check_cases(journey, True)
            else:
                if args.offline_update or args.definition_update:
                    check_offline_policy_update(Case(journey, "placement_offline_update", False),
                                               definitions=args.definition_update)
                elif args.drain_failover:
                    check_drain_failover(journey, False)
                else:
                    check_cases(journey, False)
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
