"""Fresh initial partition-refusal calls, not whole journeys or profile approval."""
import argparse
import copy
import json
import os
from pathlib import Path
import platform
import shutil
import sys
import time

from diagnose_predecessor_capacity import (
    OBSERVER,
    ROOT,
    PredecessorGroupsExecution,
    content_id,
    digest,
    observed_call,
    retain_evidence,
    save,
)
from store_fixtures import database


def run_case(out, frontend, work, baseline):
    destination = out / f"{frontend}-{work}"
    destination.mkdir()
    profile = copy.deepcopy(json.loads(baseline.read_bytes()))
    assert profile["status"] == "CANDIDATE_UNQUALIFIED"
    assert profile["approval_id"] is None
    del profile["profile_id"]
    profile["limits"]["parser_work"] = str(work)
    profile["profile_id"] = content_id("profile", profile)
    profile_path = (destination / "measurement-profile.json").resolve()
    save(profile_path, profile)
    case = PredecessorGroupsExecution(
        f"test_{frontend}_groups_refuse_correct_restate_and_replay_source_free"
    )
    case.id = lambda: f"FreshInitialPartitionRefusal.{frontend}.{work}"
    case.profile = profile_path
    case.observations = []
    setup_complete = False
    data = dict(
        scope="FRESH_INITIAL_PARTITION_REFUSAL_ONLY_NOT_QUALIFICATION",
        result="INTERRUPTED",
        frontend=frontend,
        work=work,
        support_profile_selected=False,
        baseline_profile=str(baseline.relative_to(ROOT)),
        baseline_sha256=digest(baseline),
        profile_sha256=digest(profile_path),
        host=platform.platform(),
        proc_cpu_ticks_per_second=os.sysconf("SC_CLK_TCK"),
        tool_sha256=digest(Path(__file__)),
        observer_tool_sha256=digest(ROOT / "tools/diagnose_predecessor_capacity.py"),
        observations=case.observations,
        limitations=[
            "Initial refusal only; no twelve-capture/restatement/source-free journey claim.",
            "Whole public run call includes preparation, builder and refusal; not isolated writer/commit cost.",
            "One sample per case, not performance qualification or calibrated work weights.",
            "Proc CPU counters are tick-quantized; native and waited-child CPU are distinct.",
            "parser_work also changes the existing derived JSON-node bound.",
            "wait4 RSS may include the launcher floor; not heap or concurrent process-tree memory.",
            "OS block/I/O counters are not verified physical durable-media traffic.",
            "No allocator measurement or within-phase interruption guarantee.",
        ],
    )
    try:
        case.setUp()
        setup_complete = True
        assert case.profile == profile_path
        binary_hash = digest(case.flow)
        archive = out / f"native-{binary_hash}"
        if not archive.exists():
            shutil.copy2(case.flow, archive)
        assert digest(archive) == binary_hash
        case.flow = archive.resolve()
        data.update(executed_binary=str(case.flow), executed_binary_sha256=binary_hash)
        case.register_chain()
        case.prepare_group(frontend, 2, missing=True)
        metrics = (destination / "call.json").resolve()
        case.command_prefix = [sys.executable, "-I", "-S", "-c", OBSERVER, str(metrics)]
        started = time.perf_counter_ns()
        response = observed_call(case)
        elapsed = time.perf_counter_ns() - started
        data["measurement"] = json.loads(metrics.read_bytes())
        data["measurement"]["enclosing_wall_ns"] = elapsed
        data["public_response"] = json.loads(response.stdout)
        code = data["public_response"]["error"]["code"]
        data["observed_error"] = code
        case.assertNotEqual(response.returncode, 0)
        # Retain the original oracle: RESOURCE_LIMIT is not an acceptable
        # substitute for the deliberate deterministic predecessor rejection.
        case.assertEqual(code, "PREDECESSOR_STATE_SET_MISMATCH")
        with database(case.workspace / "metadata.sqlite") as connection:
            for table in ("workflows", "runtime_admissions", "task_completions"):
                case.assertEqual(
                    connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )
            case.assertEqual(connection.execute(
                "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NOT NULL"
            ).fetchone()[0], 1)
            case.assertEqual(connection.execute(
                "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
            ).fetchone()[0], 1)
        data["result"] = "INITIAL_REFUSAL_ASSERTIONS_PASS_NOT_QUALIFICATION"
    except Exception as error:
        data["result"] = f"{type(error).__name__}: {error}"
    finally:
        # Partial setup is failed evidence too. The shared helper preserves the
        # original if reading/copying this partial workspace cannot complete.
        root = getattr(case, "root", None)
        retain_evidence(
            case, destination, data, setup_complete or (root is not None and root.exists())
        )
    print(json.dumps({
        key: data.get(key) for key in ("frontend", "work", "result", "observed_error")
    }), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--work", type=int, nargs="+", default=[100000, 150000, 200000])
    args = parser.parse_args()
    if not 1 <= len(args.work) <= 8 or len(set(args.work)) != len(args.work) or any(
        not 1 <= work <= 1000000 for work in args.work
    ):
        parser.error("require 1–8 distinct diagnostic budgets in 1..1000000")
    out = args.out.resolve()
    if not out.is_relative_to(ROOT / "target"):
        parser.error("diagnostic output must be under target/")
    out.mkdir(parents=True, exist_ok=False)
    baseline = ROOT / "profiles/candidates/prepared-python-linux.json"
    before = digest(baseline)
    try:
        PredecessorGroupsExecution.setUpClass()
        for frontend in ("python", "yaml"):
            for work in args.work:
                run_case(out, frontend, work, baseline)
    finally:
        after = digest(baseline)
        save(out / "preserved-profiles.json", dict(before=before, after=after))
        assert before == after


if __name__ == "__main__":
    main()
