"""Create a new native reuse-control fixture; never replace historical fixtures."""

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
sys.path.insert(0, str(ROOT / "tools/tests"))
from test_workflow_reuse import WorkflowReuse
from diagnose_predecessor_capacity import observed_call


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--fixture-out", type=Path, required=True,
                        help="fresh absolute fixture directory for side-by-side generation")
    args = parser.parse_args()
    fixture = args.fixture_out
    if not fixture.is_absolute():
        parser.error("--fixture-out requires an absolute path")
    out = args.out.resolve()
    if not out.is_relative_to(ROOT / "target"):
        parser.error("retained execution evidence belongs under target/")
    resolved_fixture = fixture.resolve()
    named_fixture = Path(os.path.abspath(fixture))
    named_out = Path(os.path.abspath(args.out))
    for version in ("v2", "v3"):
        protected = ROOT / f"tests/fixtures/store/workflow-members-one-reuse-meter-{version}"
        for root in (protected, protected.resolve()):
            if any(path.is_relative_to(root) for path in (
                named_fixture, resolved_fixture, named_out, out,
            )):
                parser.error(f"outputs must be outside the protected {version} fixture tree")
    for out_path, fixture_path in ((named_out, named_fixture), (out, resolved_fixture)):
        if fixture_path.is_relative_to(out_path) or out_path.is_relative_to(fixture_path):
            parser.error("--fixture-out and --out must not overlap")
    if not fixture.parent.is_dir():
        parser.error("--fixture-out requires an existing parent directory")
    if fixture.exists() or fixture.is_symlink():
        parser.error("fixture already exists; do not replace fixture evidence")
    if args.out.exists() or args.out.is_symlink():
        parser.error("execution evidence directory already exists")
    out.mkdir(parents=True, exist_ok=False)
    WorkflowReuse.setUpClass()
    case = WorkflowReuse("test_combined_coordinate_selection_history_remains_usable")
    case.root = out / "native-journey"
    case.root.mkdir(mode=0o700)
    case.workspace = case.root / "workspace"
    case.source = case.root / "ordinary.py"
    case.marker = case.root / "body"
    case.profile = ROOT / "profiles/candidates/builder-linux.json"
    case.observations = []
    original_profile = digest(case.profile)
    archive = out / "rflow"
    shutil.copy2(case.flow, archive)
    case.flow = archive
    initialized = subprocess.run([
        str(case.flow), "init", "--workspace", str(case.workspace),
        "--profile", str(case.profile), "--candidate-profile", "--intent",
        "command:r128:" + "a" * 32, "--json",
    ], capture_output=True, text=True, timeout=20)
    case.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
    case.program()
    replies = []
    try:
        for number, action in [(2200, "EXECUTE"), (2201, "REUSE")]:
            response = observed_call(case, intent="command:r128:" + f"{number:032x}")
            case.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            value = json.loads(response.stdout)["data"]
            case.assertEqual(value["workflow"]["reuse"]["action"], action)
            replies.append(value)
        case.source.unlink()
        replay = observed_call(case, "inspect", intent="command:r128:" + f"{2201:032x}", interpreter="/nonexistent")
        case.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        case.assertEqual(json.loads(replay.stdout)["data"], replies[-1])
    finally:
        (out / "observations.json").write_text(json.dumps(case.observations, indent=2) + "\n")
    assert digest(case.profile) == original_profile
    # A read-only CLI may leave WAL sidecars even after all commands terminate.
    # Use SQLite's coherent backup, never a raw database-file-only WAL copy.
    backup = out / "inactive-metadata.sqlite"
    with sqlite3.connect(f"file:{case.workspace / 'metadata.sqlite'}?mode=ro", uri=True) as source:
        with sqlite3.connect(backup) as target:
            source.backup(target)
    fixture.mkdir(mode=0o700)
    files = {}
    # All native commands exited and released their writer before copying.
    for path in sorted(case.workspace.iterdir()):
        if path.is_file() and path.name not in ("metadata.sqlite-wal", "metadata.sqlite-shm"):
            input_path = backup if path.name == "metadata.sqlite" else path
            shutil.copyfile(input_path, fixture / path.name)
            (fixture / path.name).chmod(0o600)
            files[path.name] = dict(sha256=digest(input_path), size_bytes=input_path.stat().st_size)
    manifest = dict(
        scope="NATIVE_REUSED_TERMINAL_CONTROLS_NOT_QUALIFICATION",
        generator="tools/prepare_reused_terminal_fixture.py",
        profile="profiles/candidates/builder-linux.json",
        profile_sha256=original_profile,
        executed_binary_sha256=digest(archive),
        source_head=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        source_scope="HEAD plus preserved mixed tree; executable and selected inputs hashed, not a qualification closure",
        selected_input_sha256={str(path.relative_to(ROOT)): digest(path) for path in [
            Path(__file__).resolve(), ROOT / "Cargo.lock", ROOT / "crates/flow-store/src/workflows.rs",
            ROOT / "crates/flow-store/src/workflow_reuse.rs", ROOT / "tools/tests/test_workflow_reuse.py",
        ]},
        files=files,
        workflow_id=replies[-1]["workflow"]["workflow_id"],
        expected=replies[-1]["workflow"],
    )
    (fixture / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(fixture)


if __name__ == "__main__":
    main()
