"""Fresh native backup/inactive restore journeys; retain every owned fixture."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import shutil
import select
import tempfile
import time
import unittest

from current_cli import build_current_cli, build_current_lib_tests
from historical_inputs import historical_executable, provisioned_path

ROOT = Path(__file__).resolve().parents[2]
FLOW = Path(os.environ["FLOW_BINARY"]) if os.environ.get("FLOW_BINARY") else None
# Task bodies run in this interpreter, which imports the checkout's flow_sdk.
INTERPRETER = Path(sys.executable)
PROFILE = ROOT / "profiles/candidates/builder-linux-dx008.json"


def setUpModule():
    global FLOW
    if FLOW is None:
        # Optimized: the runs below stay inside the profile's task deadlines.
        FLOW = build_current_cli(ROOT, release=True)


def backup_store_tests():
    """FLOW_BACKUP_STORE_TEST_BINARY, or the current flow-store unit-test executable."""
    selected = os.environ.get("FLOW_BACKUP_STORE_TEST_BINARY")
    return selected or build_current_lib_tests(ROOT, "flow-store")


def file_state(root):
    return {str(p.relative_to(root)): dict(mode=p.stat().st_mode, digest=hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else None) for p in sorted(root.rglob("*"))}


def wrapper_variants(restored, parent):
    for case in ("missing", "renamed", "substituted"):
        path = parent / ("wrapper-" + case)
        shutil.copytree(restored, path)
        (path / "format.json").rename(parent / ("saved-wrapper-" + case))
        if case == "renamed":
            shutil.copyfile(parent / ("saved-wrapper-" + case), path / "renamed-envelope.json")
        if case == "substituted":
            shutil.copyfile(path / "historical-format.json", path / "format.json")
        yield case, path


class NativeBackup(unittest.TestCase):
    def setUp(self):
        parent = os.environ.get("RUSTFLOW_BACKUP_TEST_OUTPUT")
        self.directory = Path(tempfile.mkdtemp(prefix="rustflow-native-backup-", dir=parent))
        self.transcript = []

    def command(self, *args):
        command = [str(FLOW), *map(str, args), "--json"]
        run = subprocess.run(command, capture_output=True, text=True, timeout=30)
        self.transcript.append(dict(command=command, exit=run.returncode,
                                    stdout=run.stdout, stderr=run.stderr))
        (self.directory / "transcript.json").write_text(json.dumps(self.transcript, indent=2))
        self.assertEqual(run.returncode, 0, self.transcript[-1])
        return json.loads(run.stdout)["data"]

    def test_completed_workflow_source_free_restore(self):
        source = self.directory / "workflow.py"
        source.write_text("""from flow_sdk import DAG, task
@task
def produce():
    return {'value': 7, 'opaque': 'definition:sha256:' + 'f' * 64}
with DAG('backup') as workflow:
    produce()
""")
        workspace = self.directory / "workspace"
        common = ["--profile", PROFILE, "--candidate-profile"]
        self.command("init", "--workspace", workspace, *common,
                     "--intent", "command:r128:" + "1" * 32)
        self.command("run", source, "--workspace", workspace, *common,
                     "--interpreter", INTERPRETER, "--trust-project",
                     "--intent", "command:r128:" + "2" * 32)
        copied = self.command("backup", "--workspace", workspace,
                              "--output", self.directory / "backup", *common)
        manifest = json.loads((self.directory / "backup/backup-manifest.json").read_bytes())
        for entry in manifest["payloads"]:
            raw = (self.directory / "backup" / entry["locator"]).read_bytes()
            self.assertEqual(entry["digest"], "sha256:" + hashlib.sha256(raw).hexdigest())
            self.assertEqual(entry["byte_count"], len(raw))
        restored = self.command("restore", "--input", self.directory / "backup",
                                "--output", self.directory / "restored", *common)
        self.assertNotEqual(restored["restoration"]["incarnation"], restored["historical_incarnation"])
        source.rename(self.directory / "source-removed.py")
        view = self.command("inspect", "--workspace", self.directory / "restored", *common,
                            "--intent", "command:r128:" + "2" * 32)
        self.assertIn("workflow", view)
        plan = self.command("restore", "--plan", "--workspace", self.directory / "restored", *common)
        self.assertEqual(plan["automatic_continuation"], "FORBIDDEN")
        self.assertEqual(plan["historical_workspace"]["read_cut"], copied["read_cut"])

    def test_file_payload_and_inactive_run_refusal(self):
        source = self.directory / "file.py"
        marker = self.directory / "executions"
        source.write_text(f"""from flow_sdk import DAG,task,Output,TaskContext
from pathlib import Path
@task(outputs={{'data':Output(codec='file')}},max_bytes=1024)
def produce(*,context:TaskContext):
    Path({str(marker)!r}).open('a').write('executed\\n')
    with context.output_file('data').open() as stream:
        stream.write(b'exact native file payload')
    return {{'data':context.output_file('data')}}
with DAG('backup-file') as workflow:
    produce()
""")
        workspace = self.directory / "workspace"
        common = ["--profile", PROFILE, "--candidate-profile"]
        self.command("init", "--workspace", workspace, *common, "--intent", "command:r128:" + "1" * 32)
        self.command("run", source, "--workspace", workspace, *common, "--interpreter", INTERPRETER, "--trust-project", "--intent", "command:r128:" + "2" * 32)
        self.command("backup", "--workspace", workspace, "--output", self.directory / "backup", *common)
        self.command("restore", "--input", self.directory / "backup", "--output", self.directory / "restored", *common)
        blobs = list((self.directory / "restored").glob("blob-*"))
        self.assertEqual([p.read_bytes() for p in blobs], [b'exact native file payload'])
        count = marker.read_bytes()
        refused = subprocess.run([str(FLOW), "run", str(source), "--workspace", str(self.directory / "restored"), *map(str, common), "--interpreter", str(INTERPRETER), "--trust-project", "--intent", "command:r128:" + "2" * 32, "--json"], capture_output=True, text=True, timeout=10)
        (self.directory / "inactive-refusal.json").write_text(json.dumps(dict(exit=refused.returncode, stdout=refused.stdout, stderr=refused.stderr)))
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(json.loads(refused.stdout)["error"]["code"], "INACTIVE_WORKSPACE")
        self.assertEqual(marker.read_bytes(), count)
        controls = []
        for case, path in wrapper_variants(self.directory / "restored", self.directory):
            before = file_state(path)
            for operation in ("inspect", "init", "run"):
                argv = [str(FLOW), operation]
                if operation == "run":
                    argv += [str(source), "--interpreter", str(INTERPRETER), "--trust-project"]
                argv += ["--workspace", str(path), *map(str, common), "--json"]
                if operation != "inspect":
                    argv += ["--intent", "command:r128:" + "2" * 32]
                run = subprocess.run(argv, capture_output=True, text=True, timeout=15)
                controls.append(dict(case=case, command=argv, exit=run.returncode, stdout=run.stdout, stderr=run.stderr, before=before, after=file_state(path)))
                (self.directory / "wrapper-controls.json").write_text(json.dumps(controls, indent=2))
                self.assertNotEqual(run.returncode, 0)
                self.assertEqual(json.loads(run.stdout)["error"]["code"], "INACTIVE_WORKSPACE")
                self.assertEqual(before, file_state(path))
                self.assertEqual(marker.read_bytes(), count)

    def test_live_running_cut_is_passive_after_restore(self):
        source = self.directory / "running.py"
        ready = self.directory / "ready"
        release = self.directory / "release"
        source.write_text(f"""from flow_sdk import DAG,task
from pathlib import Path
import time
@task
def paused():
    Path({str(ready)!r}).open('a').write('executed')
    while not Path({str(release)!r}).exists():
        time.sleep(0.005)
    return 7
with DAG('running-backup') as workflow:
    paused()
""")
        workspace = self.directory / "workspace"
        common = ["--profile", PROFILE, "--candidate-profile"]
        self.command("init", "--workspace", workspace, *common, "--intent", "command:r128:" + "1" * 32)
        command = [str(FLOW), "run", str(source), "--workspace", str(workspace), *map(str, common), "--interpreter", str(INTERPRETER), "--trust-project", "--intent", "command:r128:" + "2" * 32, "--json"]
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            deadline = time.monotonic() + 5
            while not ready.exists():
                self.assertIsNone(process.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.005)
            # Deliberately omit the live WAL: this is the named invalid mechanism,
            # compared below with the actual online snapshot taken at this pause.
            shutil.copyfile(workspace / "metadata.sqlite", self.directory / "main-only.sqlite")
            self.command("backup", "--workspace", workspace, "--output", self.directory / "backup", *common)
        finally:
            release.touch()
            stdout, stderr = process.communicate(timeout=15)
            (self.directory / "running-source.json").write_text(json.dumps(dict(command=command, exit=process.returncode, stdout=stdout, stderr=stderr)))
        self.assertEqual(process.returncode, 0, stdout + stderr)
        invalid = self.directory / "main-only-backup"
        shutil.copytree(self.directory / "backup", invalid)
        raw = (self.directory / "main-only.sqlite").read_bytes()
        (invalid / "historical.sqlite").write_bytes(raw)
        manifest = json.loads((invalid / "backup-manifest.json").read_bytes())
        metadata = next(e for e in manifest["payloads"] if e["role"] == "native_metadata")
        metadata.update(digest="sha256:" + hashlib.sha256(raw).hexdigest(), byte_count=len(raw))
        encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        (invalid / "backup-manifest.json").write_bytes(encoded)
        outer = json.loads((invalid / "format.json").read_bytes()[6:])
        outer["manifest_digest"] = "sha256:" + hashlib.sha256(encoded).hexdigest()
        (invalid / "format.json").write_bytes(b"lf/b2\n" + json.dumps(outer, sort_keys=True, separators=(",", ":")).encode())
        refused = subprocess.run([str(FLOW), "restore", "--input", str(invalid), "--output", str(self.directory / "invalid-restored"), *map(str, common), "--json"], capture_output=True, text=True, timeout=15)
        (self.directory / "main-only-refusal.json").write_text(json.dumps(dict(exit=refused.returncode, stdout=refused.stdout, stderr=refused.stderr)))
        self.assertNotEqual(refused.returncode, 0, refused.stdout)
        self.assertFalse((self.directory / "invalid-restored").exists())
        self.command("restore", "--input", self.directory / "backup", "--output", self.directory / "restored", *common)
        plan = self.command("restore", "--plan", "--workspace", self.directory / "restored", *common)
        self.assertEqual(plan["automatic_continuation"], "FORBIDDEN")
        self.assertTrue(any(launch["historical_state"] == "PERMITTED" for launch in plan["launches"]), plan)
        self.command("inspect", "--workspace", self.directory / "restored", *common)
        self.assertEqual(ready.read_text(), "executed")
        controls = []
        for case, path in wrapper_variants(self.directory / "restored", self.directory):
            before = file_state(path)
            argv = [str(FLOW), "run", str(source), "--workspace", str(path), *map(str, common), "--interpreter", str(INTERPRETER), "--trust-project", "--intent", "command:r128:" + "2" * 32, "--json"]
            run = subprocess.run(argv, capture_output=True, text=True, timeout=15)
            controls.append(dict(case=case, command=argv, exit=run.returncode, stdout=run.stdout, stderr=run.stderr, before=before, after=file_state(path)))
            (self.directory / "running-wrapper-controls.json").write_text(json.dumps(controls, indent=2))
            self.assertNotEqual(run.returncode, 0)
            self.assertEqual(json.loads(run.stdout)["error"]["code"], "INACTIVE_WORKSPACE")
            self.assertEqual(before, file_state(path))
            self.assertEqual(ready.read_text(), "executed")

    def test_corrupt_missing_foreign_and_early_inventory_never_restore(self):
        source = self.directory / "workflow.py"
        source.write_text("from flow_sdk import DAG,task\n@task\ndef value():\n    return 7\nwith DAG('negative-backup') as workflow:\n    value()\n")
        workspace = self.directory / "workspace"
        common = ["--profile", PROFILE, "--candidate-profile"]
        self.command("init", "--workspace", workspace, *common, "--intent", "command:r128:" + "1" * 32)
        self.command("run", source, "--workspace", workspace, *common, "--interpreter", INTERPRETER, "--trust-project", "--intent", "command:r128:" + "2" * 32)
        self.command("backup", "--workspace", workspace, "--output", self.directory / "valid", *common)
        results = []
        for case in ("missing", "corrupt", "foreign", "truncated-metadata", "bad-seal", "early-inventory"):
            damaged = self.directory / case
            shutil.copytree(self.directory / "valid", damaged)
            manifest_path = damaged / "backup-manifest.json"
            manifest = json.loads(manifest_path.read_bytes())
            entry = next(e for e in manifest["payloads"] if e["role"] == "captured_source")
            payload = damaged / entry["locator"]
            if case == "missing":
                payload.rename(self.directory / "saved-missing-source")
            elif case == "corrupt":
                raw = payload.read_bytes()
                payload.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
            elif case == "foreign":
                payload.rename(self.directory / "saved-foreign-source")
                payload.symlink_to(self.directory / "saved-foreign-source")
            elif case == "truncated-metadata":
                metadata = damaged / "historical.sqlite"
                metadata.write_bytes(metadata.read_bytes()[:4096])
            elif case == "bad-seal":
                format_path = damaged / "format.json"
                format_path.write_bytes(format_path.read_bytes()[:-1])
            else:
                # Named negative: a checksum-consistent early enumeration misses
                # a source still required by the completed metadata snapshot.
                manifest["payloads"].remove(entry)
                payload.rename(self.directory / "saved-early-source")
                raw = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
                manifest_path.write_bytes(raw)
                outer = json.loads((damaged / "format.json").read_bytes()[6:])
                outer["manifest_digest"] = "sha256:" + hashlib.sha256(raw).hexdigest()
                (damaged / "format.json").write_bytes(b"lf/b2\n" + json.dumps(outer, sort_keys=True, separators=(",", ":")).encode())
            destination = self.directory / (case + "-restored")
            command = [str(FLOW), "restore", "--input", str(damaged), "--output", str(destination), *map(str, common), "--json"]
            run = subprocess.run(command, capture_output=True, text=True, timeout=15)
            results.append(dict(case=case, command=command, exit=run.returncode, stdout=run.stdout, stderr=run.stderr))
            (self.directory / "negative-results.json").write_text(json.dumps(results, indent=2))
            self.assertNotEqual(run.returncode, 0, results[-1])
            self.assertFalse(destination.exists())
            if case == "early-inventory":
                self.assertEqual(json.loads(run.stdout)["error"]["code"], "SOURCE_BYTES_UNAVAILABLE")
        self.command("restore", "--input", self.directory / "valid", "--output", self.directory / "positive", *common)

    def test_blueprint_validator_registry_and_task_bytes_survive_source_removal(self):
        from flow_sdk.prepare import prepare
        from test_blueprints import manifests
        profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        common = ["--profile", profile, "--candidate-profile"]
        module = self.directory / "tasks.py"
        marker = self.directory / "calls"
        module.write_text(f"from flow_sdk import task\nfrom pathlib import Path\n@task\ndef inc(x):\n    Path({str(marker)!r}).open('a').write('call\\n')\n    return x+1\ndef valid(config, inputs):\n    return config['seed']>=0\n")
        manifest = manifests("sha256:" + hashlib.sha256(module.read_bytes()).hexdigest())[0]
        manifest["name"] = "single"
        manifest["builder"]["tasks"] = manifest["builder"]["tasks"][:1]
        manifest["builder"]["outputs"] = {"result": {"output": ["inc", "result"]}}
        registry = self.directory / "registry.json"
        registry.write_text(json.dumps([manifest]))
        entry = self.directory / "entry.py"
        entry.write_text("from flow_sdk import DAG\nfrom flow_sdk.blueprint import Registry\nfrom tasks import inc\ndef build_definition(context):\n    with DAG('backup-blueprint') as workflow:\n        value=Registry.captured().instantiate('local.single@v1',instance_id='component',config={'seed':1},inputs={},construction_inputs={})\n        inc(value['result'])\n    return workflow.definition(context)\n")
        prepared = self.directory / "prepared.py"
        prepare(entry, [("tasks", module)], [], prepared, blueprint_registry=registry)
        workspace = self.directory / "workspace"
        self.command("init", "--workspace", workspace, *common, "--intent", "command:r128:" + "1" * 32)
        self.command("run", prepared, "--workspace", workspace, *common, "--interpreter", INTERPRETER, "--trust-project", "--prepared-project", "--intent", "command:r128:" + "2" * 32)
        self.assertEqual(marker.read_text(), "call\ncall\n")

        self.command("backup", "--workspace", workspace, "--output", self.directory / "backup", *common)
        self.command("restore", "--input", self.directory / "backup", "--output", self.directory / "restored", *common)
        removed = self.directory / "removed-inputs"
        removed.mkdir()
        for path in (entry, module, registry, prepared):
            path.rename(removed / path.name)
        self.command("inspect", "--workspace", self.directory / "restored", *common, "--intent", "command:r128:" + "2" * 32, "--blueprint-provenance")
        self.assertEqual(marker.read_text(), "call\ncall\n")

    def test_shared_radix_publication_online_head_change(self):
        from test_publication_journey import PublicationJourney
        fixture = PublicationJourney()
        fixture.root = self.directory
        fixture.workspace = self.directory / "workspace"
        fixture.source = self.directory / "publication.py"
        fixture.profile = PROFILE
        fixture.flow = FLOW
        fixture.observations = []
        fixture.counter = 100
        fixture.scope = dict(name=["production"], account_scope="local", resource_scope="demo")
        self.addCleanup(lambda: (self.directory / "publication-transcript.json").write_text(json.dumps(fixture.observations, indent=2)))
        common = ["--profile", PROFILE, "--candidate-profile"]
        self.command("init", "--workspace", fixture.workspace, *common, "--intent", "command:r128:" + "1" * 32)
        materialized, _, _, accepted, _ = fixture.bootstrap()
        candidate = fixture.native("asset", "prepare-publication", write=dict(expected_parent=accepted["event_id"], materializations=[materialized["record_id"]], removals=[]))["data"]
        environment = dict(os.environ, FLOW_BACKUP_RACE_SOURCE=str(fixture.workspace), FLOW_BACKUP_RACE_DESTINATION=str(self.directory / "backup"), FLOW_BACKUP_INIT_PROFILE=str(PROFILE), FLOW_BACKUP_RACE_CANDIDATE=candidate["candidate_id"])
        command = [str(backup_store_tests()), "--exact", "workspace::backup::tests::publication_race_fixture", "--ignored", "--nocapture"]
        result = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=20)
        (self.directory / "race-process.json").write_text(json.dumps(dict(command=command, exit=result.returncode, stdout=result.stdout, stderr=result.stderr)))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.command("restore", "--input", self.directory / "backup", "--output", self.directory / "restored", *common)
        original = fixture.native("asset", "published")["data"]
        fixture.workspace = self.directory / "restored"
        copied = fixture.native("asset", "published")["data"]
        self.assertEqual(copied, original)

    def test_real_process_kills_before_seal_before_publish_and_after_publish(self):
        observations = []
        common = ["--profile", PROFILE, "--candidate-profile"]
        for phase in ("metadata", "after_write", "published"):
            root = self.directory / phase
            root.mkdir(mode=0o700)
            environment = dict(os.environ, FLOW_BACKUP_CRASH_ROOT=str(root), FLOW_BACKUP_CRASH_PHASE=phase)
            command = [str(backup_store_tests()), "--exact", "workspace::backup::tests::crash_fixture", "--ignored", "--nocapture"]
            process = subprocess.Popen(command, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = time.monotonic() + 10
                while not (root / "paused.json").exists():
                    self.assertIsNone(process.poll())
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.005)
                paused = json.loads((root / "paused.json").read_bytes())
                self.assertEqual(paused["phase"], phase)
                process.kill()
            finally:
                if process.poll() is None:
                    process.kill()
                stdout, stderr = process.communicate(timeout=10)
            self.assertEqual(process.returncode, -9)
            observations.append(dict(phase=phase, pid=process.pid, exit=process.returncode, stdout=stdout, stderr=stderr, boundary=paused))
            (self.directory / "crash-observations.json").write_text(json.dumps(observations, indent=2))
            if phase == "published":
                self.command("restore", "--input", root / "backup", "--output", root / "restored", *common)
            else:
                self.assertFalse((root / "backup").exists())
                if phase == "metadata":
                    self.assertFalse(any(p.joinpath("format.json").exists() for p in root.glob(".rustflow-backup-*")))
            # New backup on the same source proves process death released handles;
            # residue is retained rather than recursively erased/adopted.
            self.command("backup", "--workspace", root / "source", "--output", root / "after-kill", *common)

    def test_concurrent_destinations_and_no_replace_winner(self):
        common = ["--profile", PROFILE, "--candidate-profile"]
        source = self.directory / "source"
        self.command("init", "--workspace", source, *common, "--intent", "command:r128:" + "1" * 32)
        # Keep a real native read handle open so this tests concurrent copies and
        # NOREPLACE, not SQLite's transient last-close/first-open WAL recovery.
        holder_command = [str(Path(os.environ["CARGO_TARGET_DIR"]) / "debug/examples/qualification"), "snapshot", str(source), str(PROFILE), "command:r128:" + "3" * 32]
        holder = subprocess.Popen(holder_command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        def release_holder():
            stdout, stderr = holder.communicate("release\n", timeout=10)
            (self.directory / "native-read-holder.json").write_text(json.dumps(dict(command=holder_command, exit=holder.returncode, stdout=stdout, stderr=stderr)))
            self.assertEqual(holder.returncode, 0, stderr)
        self.addCleanup(release_holder)
        self.assertTrue(select.select([holder.stdout], [], [], 10)[0])
        (self.directory / "native-read-ready.json").write_text(holder.stdout.readline())
        self.assertIsNone(holder.poll())
        results = []
        for destinations in (("first", "second"), ("shared", "shared")):
            processes = []
            for destination in destinations:
                command = [str(FLOW), "backup", "--workspace", str(source), "--output", str(self.directory / destination), *map(str, common), "--json"]
                processes.append((command, subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)))
            exits = []
            for command, process in processes:
                stdout, stderr = process.communicate(timeout=20)
                exits.append(process.returncode)
                results.append(dict(command=command, exit=process.returncode, stdout=stdout, stderr=stderr))
            self.assertEqual(sorted(exits), [0, 0] if destinations[0] != destinations[1] else [0, 2], results)
        (self.directory / "concurrent-results.json").write_text(json.dumps(results, indent=2))
        for name in ("first", "second", "shared"):
            self.command("restore", "--input", self.directory / name, "--output", self.directory / (name + "-restored"), *common)

    def test_actual_predecessor_reader_refuses_restore_without_mutation(self):
        old = historical_executable(provisioned_path("FLOW_BACKUP_OLD_FLOW"),
                                    "bf36f7c4e37658810f45593d4fae7f10a1c213403d6794e0cbd193e59011d76d")
        common = ["--profile", PROFILE, "--candidate-profile"]
        self.command("init", "--workspace", self.directory / "source", *common, "--intent", "command:r128:" + "1" * 32)
        self.command("backup", "--workspace", self.directory / "source", "--output", self.directory / "backup", *common)
        self.command("restore", "--input", self.directory / "backup", "--output", self.directory / "restored", *common)
        restored = self.directory / "restored"
        before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in restored.iterdir()}
        results = []
        for operation in ("inspect", "init"):
            command = [str(old), operation, "--workspace", str(restored), *map(str, common), "--json"]
            if operation == "init":
                command += ["--intent", "command:r128:" + "3" * 32]
            result = subprocess.run(command, capture_output=True, text=True, timeout=10)
            results.append(dict(command=command, exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(json.loads(result.stdout)["error"]["code"], "UNSUPPORTED_FORMAT")
            self.assertEqual(before, {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in restored.iterdir()})
        (self.directory / "predecessor-refusal.json").write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    unittest.main()
