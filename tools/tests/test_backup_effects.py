"""Coupled backup controls using the existing native effects/fake-service fixture.

The workspace is born through the native initializer with explicit test-only
contracts, rather than rewriting a populated header or genesis with SQL.
"""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from current_cli import build_current_cli, build_current_example
import test_native_controls
from test_native_backup import backup_store_tests, wrapper_variants, file_state
from wall_clock_profile import bound_profile, wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux-dx008.json"


# Effect, backup and reconciliation oracles, not elapsed time: the native
# initializer, drivers and commands bind the candidate with only its wall-clock
# lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class BackupEffects(unittest.TestCase):
    def setUp(self):
        parent = os.environ.get("RUSTFLOW_BACKUP_TEST_OUTPUT")
        self.root = Path(tempfile.mkdtemp(prefix="rustflow-backup-effects-", dir=parent))
        native = test_native_controls.NativeControls()
        self.native = native
        native.root = self.root
        native.workspace = self.root / "workspace"
        native.profile = bound_profile(self, PROFILE, self.root)
        native.source = self.root / "builder.py"
        native.input = self.root / "builder-input.json"
        native.import_marker = self.root / "imported"
        native.task_marker = self.root / "task-ran"
        native.driver = build_current_example(ROOT, "flow-runtime", "trusted_builder", release=True)
        native.effect_driver = build_current_example(ROOT, "flow-runtime", "external_effect", release=True)
        native.policy_driver = build_current_example(ROOT, "flow-store", "execution_policy", release=True)
        native.flow = build_current_cli(ROOT, release=True)
        native.observations = []
        native.transcript = []
        native.enable_effects = lambda: None  # Already declared by native genesis.
        self.addCleanup(native.doCleanups)
        self.addCleanup(lambda: (self.root / "native-transcript.json").write_text(json.dumps(native.transcript + native.observations, indent=2)))
        environment = dict(os.environ, FLOW_BACKUP_INIT_WORKSPACE=str(native.workspace), FLOW_BACKUP_INIT_PROFILE=str(native.profile))
        command = [str(backup_store_tests()), "--exact", "workspace::backup::tests::initialize_effect_fixture", "--ignored", "--nocapture"]
        initialized = subprocess.run(command, env=environment, capture_output=True, text=True)
        (self.root / "initialization.json").write_text(json.dumps(dict(command=command, exit=initialized.returncode, stdout=initialized.stdout, stderr=initialized.stderr)))
        self.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
        native.source.write_text(native.builder_source())
        description = subprocess.run([str(native.policy_driver), "describe-capture", str(native.workspace), str(native.profile), "command:r128:" + "0" * 32, str(native.input)], capture_output=True, text=True)
        self.assertEqual(description.returncode, 0, description.stderr)
        import sys
        native.input.write_text(json.dumps(dict(interpreter=sys.executable, source_path=str(native.source), cwd=str(self.root), capture_policy_id=json.loads(description.stdout)["record_id"])))

    def command(self, *args):
        command = [str(self.native.flow), *map(str, args), "--profile", str(self.native.profile), "--candidate-profile", "--json"]
        result = subprocess.run(command, capture_output=True, text=True)
        self.native.transcript.append(dict(command=command, exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
        self.assertEqual(result.returncode, 0, self.native.transcript[-1])
        return json.loads(result.stdout)["data"]

    def journey(self, mode):
        n = self.native
        n.construct([("account-a", "original-key", None, mode)])
        ran = n.invoke("run")
        self.assertEqual(ran.returncode, 0, ran.stderr)
        native_result = json.loads(ran.stdout)
        if mode == "lost":
            self.assertEqual(native_result["outcome"], {"error": "EFFECT_UNCERTAIN"})
            approval = native_result["approval"]
            observed = n.invoke("reconcile", dict(command_id=approval["command_id"], operation_id=approval["operation_id"], certainty="UNKNOWN", evidence={"source": "backup-fixture-lost-reply"}))
            self.assertEqual(observed.returncode, 0, observed.stderr)
        commits = n.remote_commits()
        self.assertEqual(commits, [("account-a", "original-key")])
        self.command("backup", "--workspace", n.workspace, "--output", self.root / "backup")
        self.command("restore", "--input", self.root / "backup", "--output", self.root / "restored")
        plan = self.command("restore", "--plan", "--workspace", self.root / "restored")
        self.assertEqual(plan["automatic_continuation"], "FORBIDDEN")
        self.assertEqual(plan["effects"][0]["approval"]["request"]["operation_key"], "original-key")
        if mode == "lost":
            self.assertEqual(plan["effects"][0]["certainty"], "UNKNOWN")
        # Re-submit the original full native command/approval request against the
        # restored path. No callback/service request is permitted by the wrapper.
        n.workspace = self.root / "restored"
        refused = n.invoke("run")
        self.assertNotEqual(refused.returncode, 0)
        self.assertEqual(refused.stderr.strip(), "INACTIVE_WORKSPACE")
        self.assertEqual(n.remote_commits(), commits)
        for case, path in wrapper_variants(self.root / "restored", self.root):
            n.workspace = path
            before = file_state(path)
            refused = n.invoke("run")
            self.assertNotEqual(refused.returncode, 0)
            self.assertEqual(refused.stderr.strip(), "INACTIVE_WORKSPACE")
            self.assertEqual(file_state(path), before)
            self.assertEqual(n.remote_commits(), commits)
            (self.root / ("wrapper-" + case + "-state.json")).write_text(json.dumps(dict(before=before, after=file_state(path), remote_commits=n.remote_commits()), indent=2))

    def test_completed_effect(self):
        self.journey("success")

    def test_unknown_observer_preserves_key_without_relaunch(self):
        self.journey("lost")


if __name__ == "__main__":
    unittest.main()
