"""The `flow` CLI verbs of the shared v2 reader map onto `flow-local __engine_read`.

Only request construction is checked here; tests/browser/views/engine_export.py
runs the verbs on an installed wheel against SQLite and PostgreSQL engine runs.
"""

import contextlib
import io
import os
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, local


class EngineReadRequests(unittest.TestCase):
    def native_args(self, argv):
        with patch.object(local, "_native") as native:
            native.return_value.returncode = 0
            native.return_value.stdout = b"{}"
            self.assertEqual(_local_cli.main(argv), 0)
        (request,), _ = native.call_args
        args, frame = request
        self.assertIsNone(frame)
        return args

    def test_export_engine_selects_sqlite_sources_or_postgres(self):
        self.assertEqual(
            self.native_args(["catalog", "export-engine", "out", "--db", "a.db", "--db", "b.db"]),
            ["__engine_read", "export-workspace", os.path.abspath("out"),
             "--db", os.path.abspath("a.db"), "--db", os.path.abspath("b.db")],
        )
        self.assertEqual(
            self.native_args(["catalog", "export-engine", "out", "--postgres"]),
            ["__engine_read", "export-workspace", os.path.abspath("out"), "--postgres"],
        )

    def test_failure_messages_are_an_explicit_opt_in(self):
        self.assertEqual(
            self.native_args(["catalog", "export-engine", "out", "--postgres", "--failure-messages"]),
            ["__engine_read", "export-workspace", os.path.abspath("out"), "--postgres",
             "--failure-messages"],
        )
        self.assertEqual(
            self.native_args(["catalog", "openlineage-engine", "--db", "e.db", "--failure-messages"]),
            ["__engine_read", "openlineage", "--failure-messages", "--db", os.path.abspath("e.db")],
        )
        self.assertEqual(
            self.native_args(["catalog", "export-workspace", "out", "a.db", "--failure-messages"]),
            ["__catalog_export_workspace_sqlite", "--failure-messages", os.path.abspath("out"),
             os.path.abspath("a.db")],
        )
        self.assertEqual(
            self.native_args(["catalog", "export-workspace-postgres", "out", "p.json"]),
            ["__catalog_export_workspace_postgres", os.path.abspath("out"), os.path.abspath("p.json")],
        )

    def test_history_openlineage_and_inspect(self):
        self.assertEqual(
            self.native_args(["history", "export-engine", "arch", "--db", "e.db", "--limit", "4"]),
            ["__engine_read", "history", os.path.abspath("arch"), "--limit", "4",
             "--db", os.path.abspath("e.db")],
        )
        self.assertEqual(
            self.native_args(["catalog", "openlineage-engine", "--postgres", "--run-id", "r1"]),
            ["__engine_read", "openlineage", "--run", "r1", "--postgres"],
        )
        args = self.native_args(["inspect", "--run-id", "r1", "--attempts", "--db", "e.db"])
        self.assertEqual(args[:4], ["__engine_read", "inspect", "--run", "r1"])
        # Without --attempts the engine's own report is unchanged.
        args = self.native_args(["inspect", "--run-id", "r1", "--db", "e.db"])
        self.assertEqual(args[:3], ["inspect", "--run", "r1"])

    def test_refusals_never_launch_the_engine(self):
        for argv in (
            ["catalog", "export-engine", "out"],
            ["catalog", "export-engine", "out", "--db", "a", "--postgres"],
            ["catalog", "export-engine", "out", *[x for n in range(9) for x in ("--db", f"{n}.db")]],
            ["history", "export-engine", "arch", "--db", "e.db", "--limit", "999"],
            ["catalog", "openlineage-engine"],
        ):
            with self.subTest(argv=argv), patch.object(local, "_native") as native:
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    _local_cli.main(argv)
                native.assert_not_called()


if __name__ == "__main__":
    unittest.main()
