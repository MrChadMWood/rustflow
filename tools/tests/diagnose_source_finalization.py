"""Rejected fault experiment: production disables persistent SQLite triggers.

This diagnostic intentionally retains its failing STORAGE_IO assertion. It does
not qualify first-finalization rollback; use test_source_finalization_repeat for
the separate live-owner repeat control. Original failure/workspace are retained.
"""

import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import unittest

from store_fixtures import database

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"


class SourceFinalization(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for package, target in [
            ("flow-cli", ["--bin", "flow"]),
            ("flow-runtime", ["--example", "source_finalization"]),
        ]:
            built = subprocess.run(
                ["cargo", "build", "--locked", "--offline", "-p", package, *target],
                cwd=ROOT,
                env=dict(os.environ, CARGO_HOME=str(ROOT / ".cargo-home")),
                capture_output=True,
                text=True,
                timeout=120,
            )
            if built.returncode:
                raise AssertionError(built.stdout + built.stderr)
        target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target") / "debug"
        cls.flow = target / "flow"
        cls.driver = target / "examples/source_finalization"

    def test_same_owner_finish_rolls_back_actual_faults_and_repeats_without_execution(self):
        root = Path(tempfile.mkdtemp(prefix="source-finalization-", dir=ROOT / "target"))
        print(f"source_finalization_workspace={root}", flush=True)
        workspace = root / "workspace"
        source = root / "ordinary.py"
        marker = root / "executed"
        source.write_text(
            "from pathlib import Path\nfrom flow_sdk import DAG, task\n"
            "@task\ndef produce():\n"
            f"    Path({str(marker)!r}).open('a').write('produce\\n')\n"
            "    return 7\n"
            "@task\ndef consume(value):\n"
            f"    Path({str(marker)!r}).open('a').write('consume\\n')\n"
            "    return value + 1\n"
            "with DAG('finish-control') as workflow:\n    consume(produce())\n"
        )
        initialized = subprocess.run(
            [str(self.flow), "init", "--workspace", str(workspace), "--profile", str(PROFILE),
             "--candidate-profile", "--intent", "command:r128:" + "a" * 32, "--json"],
            capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
        db = workspace / "metadata.sqlite"
        with database(db) as connection:
            workspace_id, incarnation, profile_id = connection.execute(
                "SELECT workspace_id,incarnation,profile_id FROM workspace_header"
            ).fetchone()
        source_id = "command:r128:" + "b" * 32
        command = dict(
            schema_version=1, command_id=source_id, workspace=workspace_id,
            operation="run_source", profile_id=profile_id, trust_grants=[],
            expected_incarnation=incarnation,
            arguments=dict(source=str(source), interpreter=sys.executable,
                           cwd=str(root), trust_project=True),
        )
        request = root / "request.json"
        request.write_text(json.dumps(command))
        observations = []
        stderr_path = root / "driver.stderr"
        with stderr_path.open("w+") as stderr:
            process = subprocess.Popen(
                [str(self.driver), str(workspace), str(PROFILE), str(request)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr,
                text=True,
            )
            try:
                def receive():
                    ready, _, _ = select.select([process.stdout], [], [], 20)
                    self.assertTrue(ready, "driver response timed out")
                    line = process.stdout.readline()
                    self.assertTrue(line, stderr_path.read_text())
                    value = json.loads(line)
                    observations.append(value)
                    return value

                def send(action):
                    process.stdin.write(action + "\n")
                    process.stdin.flush()
                    return receive()

                def image():
                    with database(db) as connection:
                        return {
                            table: connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid').fetchall()
                            for (table,) in connection.execute(
                                "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name"
                            ).fetchall()
                        }

                def install(statement):
                    with database(db) as connection:
                        connection.execute(statement)

                opened = receive()
                self.assertEqual(opened["state"], "OPENED")
                # Add the fixture fault only AFTER native physical-schema admission.
                # It targets SOURCE completion, not construction/task/workflow writes.
                install("CREATE TRIGGER finish_fault BEFORE INSERT ON facts "
                        "WHEN NEW.kind='SOURCE_COMMAND_COMPLETED' "
                        "BEGIN SELECT RAISE(ABORT,'source finish control'); END")
                self.assertEqual(send("execute"), {"error": "STORAGE_IO"})
                install("DROP TRIGGER finish_fault")
                self.assertEqual(marker.read_text(), "produce\nconsume\n")
                with database(db) as connection:
                    self.assertEqual(connection.execute(
                        "SELECT terminal_sequence FROM source_commands WHERE command_id=?", (source_id,)
                    ).fetchone(), (None,))
                    self.assertEqual(connection.execute(
                        "SELECT count(*) FROM facts WHERE kind='WORKFLOW_COMPLETED'"
                    ).fetchone()[0], 1)
                    self.assertEqual(connection.execute(
                        "SELECT count(*) FROM task_completions"
                    ).fetchone()[0], 2)
                    self.assertEqual(connection.execute(
                        "SELECT generation FROM workspace_header"
                    ).fetchone()[0], opened["generation"])
                before = image()
                # Refuse writes at the first fact, after fact/header writes, after
                # both projections, and at the final terminal-index update.
                faults = [
                    "BEFORE INSERT ON facts WHEN NEW.kind='SOURCE_COMMAND_COMPLETED'",
                    "BEFORE UPDATE OF last_sequence ON workspace_header",
                    "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='" + source_id + "'",
                    "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace'",
                    "BEFORE UPDATE OF terminal_sequence ON source_commands",
                ]
                for boundary in faults:
                    install("CREATE TRIGGER finish_fault " + boundary +
                            " BEGIN SELECT RAISE(ABORT,'source finish control'); END")
                    self.assertEqual(send("finish"), {"error": "STORAGE_IO"}, boundary)
                    install("DROP TRIGGER finish_fault")
                    self.assertEqual(image(), before, boundary)
                    self.assertEqual(marker.read_text(), "produce\nconsume\n")
                # Native finishing needs neither the authoring source nor any task
                # re-execution. Keep the same live owner for success and repeat.
                source.unlink()
                result = send("finish")["result"]
                self.assertEqual(result["command"], command)
                self.assertEqual(result["workflow"]["tasks"]["consume"]["outputs"]["result"]["result"]["payload"]["value"],
                                 {"tag": "int", "decimal": "8"})
                completed = image()
                self.assertEqual(send("finish"), {"result": result})
                self.assertEqual(image(), completed)
                self.assertEqual(marker.read_text(), "produce\nconsume\n")
                process.stdin.write("close\n")
                process.stdin.flush()
                process.wait(timeout=5)
                self.assertEqual(process.returncode, 0, stderr_path.read_text())
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                process.stdin.close()
                process.stdout.close()
                (root / "observations.json").write_text(json.dumps(observations, indent=2) + "\n")
        # A new passive reader replays the exact immutable receipt without source
        # or interpreter access; it does not take over or resume pending work.
        inspected = subprocess.run(
            [str(self.flow), "inspect", "--workspace", str(workspace), "--profile", str(PROFILE),
             "--candidate-profile", "--intent", source_id, "--json"],
            env={"PATH": "/nonexistent", "HOME": str(root)},
            capture_output=True, text=True, timeout=20,
        )
        (root / "inspection.json").write_text(inspected.stdout)
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], result)
        self.assertEqual(image(), completed)
        self.assertEqual(marker.read_text(), "produce\nconsume\n")
