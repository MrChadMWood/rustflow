"""Exact dedicated predecessor fence, including field-omitted histories."""

import copy
import json
import subprocess
import unittest

import test_mapped_execution as mapped
from reader_fixtures import owned_reader


class PredecessorReaders(unittest.TestCase):
    setUpClass = classmethod(mapped.MappedExecution.setUpClass.__func__)
    setUp = mapped.MappedExecution.setUp
    argv = mapped.MappedExecution.argv
    call = mapped.MappedExecution.call
    asset = mapped.MappedExecution.asset
    seal = mapped.MappedExecution.seal
    register = mapped.MappedExecution.register
    prepare_mapped = mapped.MappedExecution.prepare_mapped

    def test_populated_readers_differ_only_by_required_predecessor_key(self):
        self.reader_pair(
            "partition-predecessors",
            "qualification/progress/LF-T011/future-calendars-development-v2/receipt.json",
            "qualification/progress/LF-DX008/predecessor-activation-v1/focused-cut.json",
        )

    def test_populated_readers_differ_only_by_workflow_members_key(self):
        self.reader_pair(
            "workflow-members",
            "qualification/progress/LF-DX008/predecessor-activation-v1/focused-cut.json",
            "qualification/progress/LF-T011/dx008-clean-partition-exit-v1/receipt.json",
        )

    def initialize_reader(self, executable, workspace):
        result = subprocess.run(
            [
                str(executable),
                "init",
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "e" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def reader_pair(self, key, previous_origin, current_origin=None):
        current, current_workspace = self.flow, self.workspace
        if current_origin is not None:
            current = owned_reader(self, current_origin, "historical-successor")
            current_workspace = self.root / "historical-successor-workspace"
            self.initialize_reader(current, current_workspace)
        previous = owned_reader(
            self,
            previous_origin,
            "historical-predecessor",
        )
        old_workspace = self.root / "predecessor-free-workspace"
        self.initialize_reader(previous, old_workspace)
        for executable, workspace in (
            (previous, old_workspace),
            (current, current_workspace),
        ):
            self.flow, self.workspace = executable, workspace
            self.prepare_mapped()
            self.assertNotIn("partition_predecessors", self.source.read_text())
            result = self.call()
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(
                json.loads(result.stdout)["data"]["workflow"]["execution"], "SUCCEEDED"
            )
            self.assertEqual(self.call("inspect").returncode, 0)
        old = json.loads((old_workspace / "format.json").read_bytes()[5:])
        new = json.loads((current_workspace / "format.json").read_bytes()[5:])
        first, second = (
            copy.deepcopy(old["record_contracts"]),
            copy.deepcopy(new["record_contracts"]),
        )
        self.assertNotIn(key, first["required_contracts"])
        self.assertEqual(second["required_contracts"].pop(key), 1)
        self.assertEqual(first, second)
        for key in ("ddl_source_digest", "schema_digest", "schema_version"):
            self.assertEqual(old[key], new[key])
        for executable, workspace in (
            (current, old_workspace),
            (previous, current_workspace),
        ):
            before = {
                path.name: path.read_bytes()
                for path in workspace.iterdir()
                if path.is_file()
            }
            self.flow, self.workspace = executable, workspace
            result = self.call("inspect")
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(
                json.loads(result.stdout)["error"]["code"], "UNSUPPORTED_STORE_CONTRACT"
            )
            self.assertEqual(
                {
                    path.name: path.read_bytes()
                    for path in workspace.iterdir()
                    if path.is_file()
                },
                before,
            )


if __name__ == "__main__":
    unittest.main()
