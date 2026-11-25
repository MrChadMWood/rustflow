"""Create fresh compile/rejected/run native authorization controls, not approval."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fresh_output(parser, option, path):
    target = ROOT / "target"
    path = ROOT / path
    if path.parent != target or path.resolve() != path or path.exists():
        parser.error(f"{option} must name a fresh directory directly under target/, without symlinks")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--fixture-out", type=Path, required=True)
    parser.add_argument("--flow", type=Path, required=True)
    parser.add_argument("--flow-sha256", required=True)
    parser.add_argument("--interpreter", type=Path, required=True)
    args = parser.parse_args()
    out = fresh_output(parser, "--out", args.out)
    fixture = fresh_output(parser, "--fixture-out", args.fixture_out)
    if fixture == out:
        parser.error("--out and --fixture-out must be distinct")
    for option, path in [("--flow", args.flow), ("--interpreter", args.interpreter)]:
        if not path.is_absolute() or not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"{option} must name an absolute executable file")
    if digest(args.flow) != args.flow_sha256:
        parser.error("--flow-sha256 does not match --flow")

    sys.path.insert(0, str(ROOT / "tools/tests"))
    from test_source_cli import SourceCli
    from diagnose_predecessor_capacity import observed_call

    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    case = SourceCli("test_public_run_source_emits_one_result_and_survives_native_inspection")
    case.root = out / "journey"
    case.root.mkdir(mode=0o700)
    case.workspace = case.root / "workspace"
    case.source = case.root / "ordinary.py"
    case.marker = case.root / "task-executed"
    case.profile = ROOT / "profiles/candidates/builder-linux.json"
    original_profile = digest(case.profile)
    case.flow = out / "flow"
    shutil.copy2(args.flow, case.flow)
    if digest(case.flow) != args.flow_sha256:
        parser.error("copied CLI does not match --flow-sha256")
    case.observations = []
    initialized = subprocess.run([
        str(case.flow), "init", "--workspace", str(case.workspace), "--profile",
        str(case.profile), "--candidate-profile", "--intent", "command:r128:" + "a" * 32, "--json",
    ], capture_output=True, text=True, timeout=20)
    case.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
    valid = (
        "from pathlib import Path\nfrom flow_sdk import DAG,task\n@task\n"
        f"def unit():\n    Path({str(case.marker)!r}).write_text('executed')\n    return 9\n"
        "with DAG('authorization') as workflow: unit()\n"
    )
    invalid = """from flow_sdk import DAG,task
@task(task_id='same')
def unit(): raise RuntimeError('task must not execute')
with DAG('duplicate') as workflow:
    unit()
    unit()
"""
    scenarios = {}
    try:
        for name, operation, source, number in [
            ("compile", "compile", valid, 2300),
            ("rejected", "run", invalid, 2301),
            ("run", "run", valid, 2302),
        ]:
            case.source = case.root / f"{name}.py"
            case.source.write_text(source)
            intent = "command:r128:" + f"{number:032x}"
            result = observed_call(case, operation, intent=intent, interpreter=str(args.interpreter))
            value = json.loads(result.stdout)
            if name == "rejected":
                case.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                case.assertEqual(value["error"]["code"], "INVALID_AUTHORING_DEFINITION")
            else:
                case.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                case.assertEqual(value["data"]["command"]["operation"], f"{operation}_source")
                if name == "compile":
                    case.assertIsNone(value["data"]["workflow"])
            case.assertEqual(case.marker.exists(), name == "run")
            scenarios[name] = dict(source_command_id=intent, public_envelope=value)
            case.source.unlink()
        for name, item in scenarios.items():
            replay = observed_call(case, "inspect", intent=item["source_command_id"], interpreter="/nonexistent")
            value = json.loads(replay.stdout)
            if name == "rejected":
                case.assertEqual(value["error"], item["public_envelope"]["error"])
            else:
                case.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
                case.assertEqual(value["data"], item["public_envelope"]["data"])
    finally:
        (out / "observations.json").write_text(json.dumps(case.observations, indent=2) + "\n")
    assert digest(case.profile) == original_profile
    backup = out / "inactive-metadata.sqlite"
    with sqlite3.connect(f"file:{case.workspace / 'metadata.sqlite'}?mode=ro", uri=True) as source:
        for item in scenarios.values():
            construction, birth = source.execute(
                "SELECT construction_id,intended_sequence FROM source_construction_links WHERE source_command_id=?",
                (item["source_command_id"],),
            ).fetchone()
            terminal, body = source.execute(
                "SELECT s.terminal_sequence,f.canonical_body FROM source_commands s JOIN facts f ON f.sequence=s.terminal_sequence WHERE s.command_id=?",
                (item["source_command_id"],),
            ).fetchone()
            item.update(construction_id=construction, intended_sequence=birth, terminal_sequence=terminal, terminal_body=json.loads(body))
        assert source.execute("SELECT count(*) FROM task_completions").fetchone()[0] == 1
        assert source.execute("SELECT count(*) FROM workflows").fetchone()[0] == 1
        with sqlite3.connect(backup) as target:
            source.backup(target)
    fixture.mkdir(mode=0o700, parents=True, exist_ok=False)
    files = {}
    for path in sorted(case.workspace.iterdir()):
        if path.is_file() and path.name not in ("metadata.sqlite-wal", "metadata.sqlite-shm"):
            original = backup if path.name == "metadata.sqlite" else path
            shutil.copyfile(original, fixture / path.name)
            (fixture / path.name).chmod(0o600)
            files[path.name] = dict(sha256=digest(original), size_bytes=original.stat().st_size)
    manifest = dict(
        scope="NATIVE_AUTHORIZATION_CONTROLS_NOT_QUALIFICATION",
        generator="tools/prepare_authorization_fixture.py",
        profile="profiles/candidates/builder-linux.json", profile_sha256=original_profile,
        executed_binary_sha256=digest(case.flow), files=files, scenarios=scenarios,
        source_head=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        source_scope="HEAD plus preserved mixed tree; selected input hashes, not full qualification closure",
        selected_input_sha256={str(path.relative_to(ROOT)): digest(path) for path in [
            Path(__file__).resolve(), ROOT / "Cargo.lock", ROOT / "crates/flow-store/src/source_commands.rs",
            ROOT / "crates/flow-store/src/builder_rejections.rs", ROOT / "crates/flow-store/src/launch_record.rs",
        ]},
    )
    (fixture / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(fixture)


if __name__ == "__main__":
    main()
