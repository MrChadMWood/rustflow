"""Native ordinary-workflow archive journey; prepared tools only, retained fixtures."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
FLOW = Path(os.environ.get("FLOW_BINARY", "/tmp/opencode/warchive-build/debug/flow"))
PROFILE = ROOT / "profiles/candidates/builder-linux.json"


class PassiveArchives(unittest.TestCase):
    def command(self, *args, path=None):
        env = dict(os.environ)
        if path is not None:
            env["PATH"] = path
        result = subprocess.run([str(FLOW), *map(str, args), "--json"], env=env,
                                capture_output=True, text=True, timeout=40)
        data = json.loads(result.stdout)
        (self.directory / f"command-{self.counter}.json").write_text(
            json.dumps({"args": list(map(str, args)), "exit": result.returncode,
                        "stdout": data, "stderr": result.stderr}, indent=2))
        self.counter += 1
        return result.returncode, data

    def setUp(self):
        base = ROOT / "ownlogs" / "passive-archives-native"
        base.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix="journey-", dir=base))
        self.counter = 0

    def test_success_and_failure_offline(self):
        for fail in (False, True):
            directory = self.directory / str(fail)
            directory.mkdir()
            source = directory / "workflow.py"
            source.write_text("from flow_sdk import DAG, task\n"
                              "@task\ndef produce():\n    return 7\n"
                              "@task\ndef consume(value):\n    "
                              + ("raise ValueError('retained failure')" if fail else "return value + 1")
                              + "\nwith DAG('archive') as workflow:\n    consume(produce())\n")
            workspace = directory / "workspace"
            common = ["--workspace", workspace, "--profile", PROFILE, "--candidate-profile"]
            code, result = self.command("init", *common, "--intent", "command:r128:" + "1" * 32)
            self.assertEqual(code, 0, result)
            code, result = self.command("run", source, *common, "--interpreter", ROOT / ".venv-dev/bin/python",
                                        "--trust-project", "--intent", "command:r128:" + "2" * 32)
            self.assertEqual(result["outcomes"]["execution"], "FAILED" if fail else "SUCCEEDED", result)
            workflow_id = result["data"]["workflow"]["command"]["command_id"]
            archive_dir = directory / "export"
            code, exported = self.command("archive", "export", *common, "--workflow", workflow_id,
                                          "--output", archive_dir, "--archive-budget", "development-20261116")
            self.assertEqual(code, 0, exported)
            source.rename(directory / "source-removed")
            workspace.rename(directory / "workspace-removed")
            args = ["--input", archive_dir / "archive.lfar", "--profile", PROFILE, "--candidate-profile",
                    "--archive-budget", "development-20261116"]
            code, inspected = self.command("archive", "inspect", *args, path="/nonexistent")
            self.assertEqual(code, 0, inspected)
            self.assertEqual(inspected["data"]["terminal"], result["data"]["workflow"])
            for suffix in ("first", "regenerated"):
                code, report = self.command("archive", "report", *args, "--output", directory / suffix,
                                             path="/nonexistent")
                self.assertEqual(code, 0, report)
            self.assertEqual((directory / "first/report.html").read_bytes(),
                             (directory / "regenerated/report.html").read_bytes())


if __name__ == "__main__":
    unittest.main()
