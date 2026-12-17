"""Check explicit routes, coverage diagnostics and both retained query directions.

Installed ordinary placement on SQLite or private PostgreSQL 16:

- WP05: ``load`` consumes ``extract``'s accepted value on a different slot,
  admitted under its own task route; the extract slot is explained as
  ineligible for it.
- WP06: prospective ``flow explain`` and retained ``discover-placement`` answer
  both task-to-worker and worker-to-task questions with hard-policy reasons,
  including definition support, routes, allow-lists and capabilities.
- WP07: contradictory inherited routes, missing strict coverage and (on
  PostgreSQL) an owned domain without a common eligible profile are explained
  before any store is written; an offline eligible profile queues work.
- WP18: overlapping group routes are resolved by explicit task routes; two
  concurrent policy replacements race on one accepted revision while a task is
  admitted; exactly one installs, later claims use it, and the admitted task
  completes on its original fence and revision.
"""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, sleep

from local_preview import ROOT, require
from ordinary_placement import Case, discover, explain_command
from ordinary_rerun import install
from ordinary_resume import wait_for
from postgres_preview import Journey

SOURCE = b'''\
"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


@task
def extract():
    record("extract")
    return 40


@task(inputs={"value": "extract"})
def load(value):
    record("load")
    deadline = monotonic() + 24
    while not Path("release").is_file():
        if monotonic() >= deadline:
            raise RuntimeError("fixture barrier timed out")
        sleep(0.01)
    return value + 2


@task(inputs={"value": "load"})
def report(value):
    record("report")
    return value
'''
TASKS = ("extract", "load", "report")


def direct(name):
    return {"name": name, "scope": "direct"}


def overlapping():
    """Group routes that overlap: pipeline contains both route groups."""
    return {
        "groups": {
            "ingestion": {"tasks": ["extract"]},
            "loading": {"tasks": ["load", "report"]},
            "pipeline": {"children": ["ingestion", "loading"]},
        },
        "group_routes": {
            "ingestion": ["extractor"],
            "loading": ["loader"],
            "pipeline": ["extractor", "loader"],
        },
        "requires": {"load": ["warehouse"]},
        "profiles": {
            "extractor": {"allow": {"groups": [direct("ingestion")]}},
            "loader": {"capabilities": ["warehouse"], "allow": {"groups": [direct("loading")]}},
        },
    }


def resolved():
    config = overlapping()
    config["task_routes"] = {"extract": ["extractor"], "load": ["loader"], "report": ["loader"]}
    return config


CONTRADICTION = (
    "invalid ordinary placement configuration: contradictory routes: "
    "task extract: group ingestion routes it to [extractor] and group pipeline routes it to "
    "[extractor, loader]; task load: group loading routes it to [loader] and group pipeline "
    "routes it to [extractor, loader]; task report: group loading routes it to [loader] and "
    "group pipeline routes it to [extractor, loader]; add a task_routes entry for each such "
    "task to resolve the overlap explicitly"
)
STRICT = (
    "invalid ordinary placement configuration: missing strict route coverage: no task or "
    "group route for load, report; add task_routes or group_routes entries, or omit "
    "strict_routes for shared mode"
)


def fresh(case):
    case.exact = SOURCE
    case.source.write_bytes(SOURCE)
    return case


def stderr_of(case, label, args):
    result = subprocess.run(
        args, cwd=case.cwd, env=case.env, capture_output=True, text=True, timeout=15, check=False
    )
    require(result.returncode == 2 and not result.stdout.strip(),
            f"{label}: expected a refusal without a report, got {result.returncode}\n"
            f"{result.stdout}\n{result.stderr}")
    return result.stderr


def check_refused_before_store(case, label, config, expected):
    """The run and the query refuse with the same explanation and write nothing."""
    before = case.snapshot()
    case.set_policy(config)
    for args in (case.cli("run"), explain_command(case, "task", "load")):
        diagnostic = stderr_of(case, label, args)
        require(expected in diagnostic, f"{label}: unexplained refusal: {diagnostic}")
    require(case.snapshot() == before, f"{label}: refusal changed or created the store")
    require(not case.imports.exists(), f"{label}: refusal imported task source")
    case.effects(())


def check_coverage_diagnostics(case):
    fresh(case)
    check_refused_before_store(case, "contradictory routes", overlapping(), CONTRADICTION)
    partial = overlapping()
    partial["task_routes"] = {"extract": ["extractor"], "report": ["loader"]}
    check_refused_before_store(
        case, "partly resolved routes", partial,
        "contradictory routes: task load: group loading routes it to [loader] and group "
        "pipeline routes it to [extractor, loader]; add a task_routes",
    )
    strict = resolved()
    strict["group_routes"] = {"ingestion": ["extractor"]}
    strict["task_routes"] = {}
    strict["strict_routes"] = True
    check_refused_before_store(case, "missing strict coverage", strict, STRICT)
    if case.pg:
        domain = resolved()
        domain["domains"] = {"pipeline": {
            "members": {"groups": [{"name": "pipeline", "scope": "recursive"}]},
            "owner_slot": "extractor",
        }}
        check_refused_before_store(
            case, "owned domain without a common profile", domain,
            "impossible configuration: owned domain pipeline has no common eligible profile "
            "for its members extract, load, report: profile extractor cannot run load "
            "(outside_allow_list, slot_mismatch, missing_capability warehouse), report "
            "(outside_allow_list, slot_mismatch); profile loader cannot run extract "
            "(outside_allow_list, slot_mismatch); split the domain, use shared mode or "
            "configure a profile eligible for every member",
        )
    print(f"Coverage diagnostics explained before any store write ({'PostgreSQL' if case.pg else 'SQLite'})",
          flush=True)


def explained_rows(case, direction, name):
    report = json.loads(case.run(f"explain {direction} {name}",
                                 explain_command(case, direction, name)))
    return report["plan_revision"], [
        (row["task"], row["worker"], row["compatible"], [r["code"] for r in row["reasons"]])
        for row in report["matches"]
    ]


def check_prospective_queries(case):
    case.set_policy(resolved())
    plan, by_load = explained_rows(case, "task", "load")
    require(by_load == [
        ("load", "extractor", False, ["outside_allow_list", "slot_mismatch", "missing_capability"]),
        ("load", "loader", True, []),
    ], f"task-to-worker explanation: {by_load}")
    _, by_extractor = explained_rows(case, "worker", "extractor")
    require(by_extractor == [
        ("extract", "extractor", True, []),
        ("load", "extractor", False, ["outside_allow_list", "slot_mismatch", "missing_capability"]),
        ("report", "extractor", False, ["outside_allow_list", "slot_mismatch"]),
    ], f"worker-to-task explanation: {by_extractor}")
    # A definition mismatch: a pin from another DAG revision is not support.
    stale = resolved()
    stale["profiles"]["loader"]["supported"] = {"load": "sha256:" + "0" * 64, "report": plan}
    case.set_policy(stale)
    _, by_loader = explained_rows(case, "worker", "loader")
    require(by_loader == [
        ("extract", "loader", False, ["unsupported_revision", "outside_allow_list", "slot_mismatch"]),
        ("load", "loader", False, ["unsupported_revision"]),
        ("report", "loader", True, []),
    ], f"definition mismatch explanation: {by_loader}")
    case.set_policy(resolved())
    return plan


def worker_discovery(case, worker, **kwargs):
    return case.run(
        f"discover tasks for worker {worker}",
        [case.journey.flow, "discover-placement", "--worker", worker, *case.storage], **kwargs,
    )


def sdk_worker_discovery(case, worker):
    script = (
        "import json, sys; from flow_sdk.local import discover_worker_placement as d; "
        "backend = {'postgres': True} if sys.argv[2] == '--postgres' else {'db': sys.argv[2]}; "
        "print(json.dumps(d(sys.argv[1], **backend)))"
    )
    return json.loads(case.run(
        "SDK worker discovery",
        [case.journey.flow.with_name("python"), "-I", "-c", script, worker,
         "--postgres" if case.pg else str(case.db)],
    ))


def attempts_by_task(case):
    return {row[0]: row for row in case.attempts()}


def check_routes_and_concurrent_edits(case):
    fresh(case)
    plan = check_prospective_queries(case)
    state = "complete" if case.pg else "accepted"

    # Revision 2 candidates. "moved" regroups report into ingestion and routes
    # it to the extractor; "kept" only replaces the roster.
    moved = resolved() | {"expected_revision": 1}
    moved["groups"] = moved["groups"] | {
        "ingestion": {"tasks": ["extract", "report"]}, "loading": {"tasks": ["load"]},
    }
    moved["task_routes"] = moved["task_routes"] | {"report": ["extractor"]}
    kept = resolved() | {"expected_revision": 1}
    moved_file, kept_file = case.cwd / "moved.json", case.cwd / "kept.json"
    moved_file.write_text(json.dumps(moved), encoding="utf-8")
    kept_file.write_text(json.dumps(kept), encoding="utf-8")

    def resume_with(path):
        args = case.cli("resume")
        args[args.index(case.config)] = path
        return args

    case.set_policy(resolved())
    with case.live(case.cli("run")) as original:
        wait_for(case.cwd / "load.effect", original)
        admitted = attempts_by_task(case)
        require(
            admitted.keys() == {"extract", "load"}
            and admitted["extract"][3:6] == ("extractor", 1, 1)
            and admitted["load"][3:] == ("loader", 1, 1, "active" if case.pg else "dispatch"),
            f"load did not take its own route while extract ran elsewhere: {admitted}",
        )
        queued = json.loads(discover(case, "report"))
        require(queued["placement_revision"] == 1 and queued["attempts"] == [],
                "report was admitted before its input was accepted")
        before_edit = case.rows(f"SELECT revision FROM {case.schema}placement_policy ORDER BY revision")

        # Two replacements race on the same accepted revision while load is admitted.
        racers = [
            subprocess.Popen(resume_with(path), cwd=case.cwd, env=case.env, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True, start_new_session=True)
            for path in (moved_file, kept_file)
        ]
        try:
            deadline = monotonic() + 15
            loser = winner = None
            while loser is None and monotonic() < deadline:
                for index, proc in enumerate(racers):
                    if proc.poll() is not None:
                        loser, winner = index, racers[1 - index]
                        break
                sleep(0.02)
            require(loser is not None, "neither concurrent replacement was refused")
            stdout, stderr = racers[loser].communicate(timeout=5)
            require(racers[loser].returncode == 2 and not stdout.strip()
                    and "could not confirm placement activation" in stderr,
                    f"losing replacement was not refused by the revision check: {stderr}")
            require(winner.poll() is None, "both concurrent replacements exited")
            winner_moved = loser == 1
            deadline = monotonic() + 8
            while json.loads(case.inspect()).get("placement_revision") != 2:
                require(monotonic() < deadline and winner.poll() is None,
                        "winning replacement did not install revision 2")
                sleep(0.02)
            revisions = case.rows(f"SELECT revision FROM {case.schema}placement_policy ORDER BY revision")
            require([int(r[0]) for r in revisions] == [1, 2] and len(before_edit) == 1,
                    f"concurrent edits installed {revisions}")
            mid = attempts_by_task(case)
            require(mid == admitted, "a policy edit changed an admitted attempt")
            case.release.touch()
            stdout, stderr = winner.communicate(timeout=20)
            require(winner.returncode == 0, f"winning replacement failed: {stdout}\n{stderr}")
            completed = json.loads(stdout)
        finally:
            for proc in racers:
                if proc.poll() is None:
                    os.killpg(proc.pid, 9)
                    proc.communicate(timeout=5)
        case.result("superseded original run", original, (0, 1))

    require(completed["placement_revision"] == 2
            and completed["tasks"]["load"]["value"] == 42
            and completed["tasks"]["report"]["value"] == 42
            and completed["tasks"]["extract"]["value"] == 40, f"wrong outcome: {completed}")
    final = attempts_by_task(case)
    report_slot = "extractor" if winner_moved else "loader"
    require(
        final["extract"] == admitted["extract"]
        and final["load"][:-1] == admitted["load"][:-1] and final["load"][-1] == state
        and final["report"][3:] == (report_slot, 1, 2, state),
        f"admitted authority changed or report ignored revision 2: {final}",
    )
    case.effects(TASKS)

    # Retained task-to-worker: every current worker is listed with its reasons.
    load = json.loads(discover(case, "load"))
    current = {w["worker_slot"]: w["worker_incarnation"] for w in load["current_workers"]}
    require(set(current.values()).isdisjoint({admitted["extract"][2], admitted["load"][2]}),
            "replacement reused an incarnation")
    explained = {w["worker_incarnation"]: (w["compatible"], [r["code"] for r in w["reasons"]])
                 for w in load["registered_workers"]}
    require(
        explained == {
            current["extractor"]: (False, ["outside_allow_list", "slot_mismatch", "missing_capability"]),
            current["loader"]: (True, []),
        } and load["compatible_registered_workers"] == [current["loader"]]
        and [a["placement_revision"] for a in load["attempts"]] == [1],
        f"retained task discovery did not explain the excluded worker: {load}",
    )

    # Retained worker-to-task, for the current extractor and the original loader.
    by_worker = json.loads(worker_discovery(case, current["extractor"]))
    rows = {row["invocation"]["task"]: row for row in by_worker["tasks"]}
    expected_report = (True, []) if winner_moved else (False, ["outside_allow_list", "slot_mismatch"])
    require(
        by_worker["worker_slot"] == "extractor" and by_worker["accepted"] is True
        and by_worker["placement_revision"] == 2 and list(rows) == list(TASKS)
        and all(row["definition"] == plan for row in rows.values())
        and (rows["extract"]["compatible"], rows["extract"]["reasons"]) == (True, [])
        and [r["code"] for r in rows["load"]["reasons"]]
        == ["outside_allow_list", "slot_mismatch", "missing_capability"]
        and (rows["report"]["compatible"], [r["code"] for r in rows["report"]["reasons"]])
        == expected_report
        and [a["placement_revision"] for a in rows["report"]["attempts"]]
        == ([2] if winner_moved else [])
        and rows["extract"]["attempts"] == rows["load"]["attempts"] == [],
        f"worker discovery for the current extractor: {by_worker}",
    )
    original_loader = admitted["load"][2]
    old = json.loads(worker_discovery(case, original_loader))
    old_rows = {row["invocation"]["task"]: row for row in old["tasks"]}
    require(
        old["accepted"] is False and old["worker_slot"] == "loader"
        and all("compatible" not in row and "reasons" not in row for row in old_rows.values())
        and [(a["attempt_epoch"], a["placement_revision"]) for a in old_rows["load"]["attempts"]]
        == [(1, 1)]
        and old_rows["extract"]["attempts"] == old_rows["report"]["attempts"] == [],
        f"replaced worker discovery lost its admission or claimed current eligibility: {old}",
    )
    historical = json.loads(case.run(
        "inspect original load admission",
        [case.journey.flow, "inspect-placement", load["invocation"]["run"],
         load["invocation"]["revision"], "load", original_loader, *case.storage,
         "--attempt-epoch", "1"],
    ))
    require(historical["policy"] == {"status": "compatible"} and historical["placement_revision"] == 1,
            f"original admission authority changed: {historical}")
    require(sdk_worker_discovery(case, current["extractor"]) == by_worker,
            "SDK worker discovery disagreed with the CLI")
    before = case.snapshot()
    require(not worker_discovery(case, "absent", codes=(2,),
                                 error="registration or deployment is stale or absent"),
            "unknown incarnation returned a report")
    require(case.snapshot() == before, "retained discovery changed the store")
    print(f"Routes and concurrent edits ({'PostgreSQL' if case.pg else 'SQLite'}): "
          f"load on its own route at revision 1; {'moved' if winner_moved else 'kept'} replacement won; "
          f"report admitted by {report_slot} at revision 2", flush=True)


def check_offline_queue(case):
    """An offline eligible profile leaves work queued; it never fails open."""
    fresh(case)
    config = resolved() | {"retain_offline": True}
    config["profiles"]["loader"]["online"] = False
    case.set_policy(config)
    case.release.touch()
    output = json.loads(case.run("offline loader queues", case.cli("run"), codes=(1,)))
    require(output["tasks"]["extract"]["value"] == 40
            and output["tasks"]["load"] == {"status": "pending"}
            and output["tasks"]["report"] == {"status": "pending"},
            f"offline eligible work did not stay queued: {output}")
    attempts = attempts_by_task(case)
    require(list(attempts) == ["extract"], f"offline work consumed a claim: {attempts}")
    pending = json.loads(discover(case, "load"))
    require(pending["attempts"] == [] and pending["compatible_registered_workers"] == []
            and pending["offline_profiles"] == [{"worker_slot": "loader", "compatible": True, "reasons": []}],
            f"queued task discovery did not explain offline capacity: {pending}")
    case.effects(("extract",))


def run_cases(journey, postgres):
    check_coverage_diagnostics(fresh(Case(journey, "routes_diagnostics", postgres)))
    check_routes_and_concurrent_edits(Case(journey, "routes_concurrent", postgres))
    check_offline_queue(Case(journey, "routes_offline", postgres))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image for --postgres")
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
        with tempfile.TemporaryDirectory(prefix="rf-routes-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve() if docker else None)
            install(root, wheel, journey.env)
            if args.postgres:
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108, "use a shorter TMPDIR")
                with journey.server(args.image) as version:
                    backend = f"PostgreSQL {version}"
                    run_cases(journey, True)
            else:
                run_cases(journey, False)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed placement routes ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed placement routes ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
