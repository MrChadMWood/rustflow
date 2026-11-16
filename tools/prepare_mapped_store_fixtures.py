"""Create fresh invocation:3 native meter fixtures; never relabel older stores."""

import hashlib
import argparse
import json
from pathlib import Path
import shutil
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools/tests"))


def copy_store(case, name):
    destination = ROOT / "tests/fixtures/store" / name
    destination.mkdir()
    manifest = json.loads((case.workspace / "format.json").read_bytes()[5:])
    assert (
        manifest["record_contracts"]["required_contracts"]["partition-invocation"] == 3
    )
    if name.startswith("required-window-inputs-one-"):
        assert (
            manifest["record_contracts"]["required_contracts"][
                "partition-window-inputs"
            ]
            == 1
        )
    if name.startswith("partition-time-two-"):
        assert manifest["record_contracts"]["required_contracts"]["partition-time"] == 2
        assert (
            manifest["record_contracts"]["required_contracts"][
                "partition-window-inputs"
            ]
            == 1
        )
    if name.startswith("partition-predecessors-one-"):
        required = manifest["record_contracts"]["required_contracts"]
        assert required["partition-predecessors"] == 1
        assert required["partition-time"] == 2
        assert required["partition-window-inputs"] == 1
    if name.startswith("workflow-members-one-"):
        required = manifest["record_contracts"]["required_contracts"]
        assert required["workflow-members"] == 1
        assert required["partition-predecessors"] == 1
        assert required["partition-time"] == 2
        assert required["partition-window-inputs"] == 1
    files = {}
    for path in sorted(case.workspace.iterdir()):
        if path.is_dir():
            assert not list(path.iterdir())
            continue
        if path.name.endswith(("-wal", "-shm")):
            if path.name.endswith("-wal") and path.stat().st_size:
                raise ValueError("Refusing fixture copy with a nonempty WAL")
            continue
        target = destination / path.name
        shutil.copy2(path, target)
        files[path.name] = dict(
            sha256=hashlib.sha256(target.read_bytes()).hexdigest(),
            size_bytes=target.stat().st_size,
        )
    return destination, files


def write_manifest(
    destination,
    files,
    profile="profiles/candidates/prepared-python-linux.json",
    **values,
):
    with (destination / "manifest.json").open("x") as stream:
        json.dump(
            dict(
                files=files,
                generator=str(Path(__file__).relative_to(ROOT)),
                profile=profile,
                profile_sha256=hashlib.sha256(
                    (ROOT / profile).read_bytes()
                ).hexdigest(),
                provenance="Fresh native invocation:3 execution; historical fixtures unchanged",
                record_contracts=json.loads(
                    (destination / "format.json").read_bytes()[5:]
                )["record_contracts"],
                **values,
            ),
            stream,
            indent=2,
        )
        stream.write("\n")


def prepare_source(prefix="partition-invocation-three"):
    import test_registered_targets as source_fixture

    source_fixture.RegisteredTargets.setUpClass()
    case = source_fixture.RegisteredTargets(
        "test_terminal_composed_pins_match_frontends_without_historical_or_current_production"
    )
    case.setUp()
    try:
        case.test_terminal_composed_pins_match_frontends_without_historical_or_current_production()
        destination, files = copy_store(case, prefix + "-source-meter")
        last = next(
            item
            for item in reversed(case.observations)
            if "argv" in item
            and "declare-source" in item["argv"]
            and json.loads(item["stdout"]).get("data", {}).get("scope")
            == "NATIVE_VIRTUAL_ALIAS_DECLARATION"
        )
        summary = next(
            item
            for item in reversed(case.observations)
            if item.get("scope") == "COMPOSED_EXACT_REGISTERED_TARGETS"
        )
        write_manifest(
            destination,
            files,
            scope="CONTROLLED_NATIVE_INVOCATION_THREE_SOURCE_FIXTURE",
            request=json.loads((case.root / "asset-proposal.json").read_bytes()),
            replay_intent=last["argv"][last["argv"].index("--intent") + 1],
            targets=summary["definitions"][-1]["payload"]["asset_graph"]["registered"],
        )
    finally:
        case.doCleanups()


def prepare_coverage(
    prefix="partition-invocation-three",
    profile="profiles/candidates/prepared-python-linux.json",
):
    import test_partition_completeness as coverage_fixture

    coverage_fixture.PartitionCompleteness.setUpClass()
    case = coverage_fixture.PartitionCompleteness(
        "test_new_membership_invalidates_old_accepted_completeness_without_rewriting_history"
    )
    case.profile = ROOT / profile
    case.setUp()
    try:
        case.test_new_membership_invalidates_old_accepted_completeness_without_rewriting_history()
        destination, files = copy_store(case, prefix + "-completeness-meter")
        summary = next(
            item
            for item in reversed(case.observations)
            if item.get("scope") == "NATIVE_STALE_EXPECTED_MEMBERSHIP_COVERAGE"
        )
        requests = {
            name: {
                key: summary[name][key]
                for key in (
                    "expected_space_revision_id",
                    "asset_key_id",
                    "scope",
                    "acceptance_event_id",
                )
            }
            for name in ("first", "stale", "complete")
        }
        write_manifest(
            destination,
            files,
            scope="CONTROLLED_NATIVE_INVOCATION_THREE_COVERAGE_FIXTURE",
            profile=profile,
            executed_binary_sha256=hashlib.sha256(case.flow.read_bytes()).hexdigest(),
            requests=requests,
            expected={
                name: dict(
                    status=summary[name]["status"],
                    assessment_id=summary[name]["assessment_id"],
                )
                for name in requests
            },
        )
    except Exception as error:
        from diagnose_predecessor_capacity import retain_evidence

        retained = Path(
            tempfile.mkdtemp(prefix="coverage-fixture-error-", dir=ROOT / "target")
        )
        retain_evidence(
            case,
            retained,
            dict(
                result="ERROR",
                error=f"{type(error).__name__}: {error}",
                observations=case.observations,
                profile=profile,
            ),
            True,
        )
        print(f"Failed coverage fixture retained at {retained}", file=sys.stderr)
        raise
    finally:
        case.doCleanups()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=("source", "completeness"))
    parser.add_argument("--window-inputs", action="store_true")
    parser.add_argument("--future-rules", action="store_true")
    parser.add_argument("--predecessor-inputs", action="store_true")
    parser.add_argument("--workflow-construction", action="store_true")
    parser.add_argument("--dx008-envelope", action="store_true")
    options = parser.parse_args()
    if options.dx008_envelope and options.only != "completeness":
        parser.error(
            "--dx008-envelope requires --only completeness; historical fixtures stay unchanged"
        )
    selected = [options.only] if options.only else ["source", "completeness"]
    prefix = (
        "workflow-members-one-dx008"
        if options.dx008_envelope
        else "workflow-members-one"
        if options.workflow_construction
        else "partition-predecessors-one"
        if options.predecessor_inputs
        else "partition-time-two"
        if options.future_rules
        else "required-window-inputs-one"
        if options.window_inputs or options.future_rules
        else "partition-invocation-three"
    )
    for name in selected:
        if (ROOT / "tests/fixtures/store" / f"{prefix}-{name}-meter").exists():
            raise FileExistsError(name)
    if "source" in selected:
        prepare_source(prefix)
    if "completeness" in selected:
        prepare_coverage(
            prefix,
            "profiles/candidates/prepared-python-linux-dx008.json"
            if options.dx008_envelope
            else "profiles/candidates/prepared-python-linux.json",
        )
