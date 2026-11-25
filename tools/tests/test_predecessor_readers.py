"""Exact dedicated predecessor fence, including field-omitted histories."""

import copy
import json
import unittest

import test_mapped_execution as mapped
from reader_fixtures import bind_reader, reader_workspace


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
            "required-window-time-2",
            "partition-predecessors",
        )

    def test_populated_readers_differ_only_by_workflow_members_key(self):
        self.reader_pair(
            "workflow-members",
            "partition-predecessors",
            "workflow-members-pre-cancellation",
        )

    def reader_pair(self, key, previous_role, successor_role):
        successor = reader_workspace(self, successor_role, "successor-workspace")
        predecessor = reader_workspace(self, previous_role, "predecessor-workspace")
        current, current_workspace = successor.flow, successor.workspace
        previous, old_workspace = predecessor.flow, predecessor.workspace
        for executable, workspace in (
            (previous, old_workspace),
            (current, current_workspace),
        ):
            bound = bind_reader(self, executable, workspace)
            bound.prepare_mapped()
            self.assertNotIn("partition_predecessors", self.source.read_text())
            result = bound.call()
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(
                json.loads(result.stdout)["data"]["workflow"]["execution"], "SUCCEEDED"
            )
            self.assertEqual(bound.call("inspect").returncode, 0)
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
            bound = bind_reader(self, executable, workspace)
            result = bound.call("inspect")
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
