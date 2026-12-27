"""`rflow backfills` (AU-07) through the Python CLI and a built ``flow-local``.

Every case uses a built ``flow-local`` (``RUSTFLOW_LOCAL_ENGINE`` or the
current debug build) on a SQLite target: create (range and ``--keys``),
replay, the refusals, list with ``started_by``, show with coverage, pause,
resume and cancel. Workers and runs are exercised by the installed journeys
``tests/installed/engine_backfill.py`` and ``engine_backfill_hold.py``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from rflow import _local_cli
from local_plan_check import use_engine

_FLOW = "from rflow.local import task\n@task()\ndef a(): return 1\n"


class SqliteBackfills(unittest.TestCase):
    def setUp(self):
        use_engine(self)
        self.dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.out = self.dir / "stdout"
        (self.dir / "flows").mkdir()
        (self.dir / "flows" / "orders.py").write_text(_FLOW, encoding="utf-8")
        (self.dir / "rflow_project.yml").write_text(
            "version: 1\nname: team\ntargets:\n  lite:\n    backend: {sqlite: lite.db}\n",
            encoding="utf-8")
        self.where = ("--target", "lite", "--project", str(self.dir))

    def cli(self, *args):
        err = io.StringIO()
        with (self.out.open("w+") as out, patch("sys.stdout", out),
              contextlib.redirect_stderr(err)):
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(list(args))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        return code, self.out.read_text(), err.getvalue()

    def ok(self, *args):
        code, text, err = self.cli(*args, *self.where)
        self.assertEqual(code, 0, err)
        return json.loads(text)

    def test_create_list_show_pause_resume_cancel(self):
        self.ok("deploy", "init")
        plan = self.dir / "plan.json"
        self.assertEqual(self.cli("project", "plan", *self.where, "--out", str(plan))[0], 0)
        self.assertEqual(self.cli("project", "apply", str(plan), *self.where)[0], 0)
        create = ("backfills", "create", "orders", "--every", "1h", "--from", "2026-12-01",
                  "--to", "2026-12-01T03:00:00Z", "--name", "dec")
        first = self.ok(*create)
        self.assertTrue(first["created"])
        self.assertEqual(first["backfill"]["started_by"], "operator")
        self.assertEqual(first["backfill"]["values"]["membership.kind"], "every")
        self.assertFalse(self.ok(*create)["created"])
        code, _, err = self.cli("backfills", "create", "orders", "--every", "2h", "--from",
                                "2026-12-01", "--to", "2026-12-02", "--name", "dec",
                                *self.where)
        self.assertEqual(code, 2, err)
        code, _, _ = self.cli("backfills", "create", "orders", "--from", "2026-12-01",
                              *self.where)
        self.assertEqual(code, 2)
        keys = self.dir / "keys.txt"
        keys.write_text("# days\nd1\nd2\n\nd3\n", encoding="utf-8")
        listed = self.ok("backfills", "create", "orders", "--keys", str(keys),
                         "--order", "sequential", "--on-failure", "fail")
        self.assertEqual(listed["members_written"], 3)
        name = listed["backfill"]["name"]
        self.assertTrue(name.startswith("orders.bf-"), name)
        rows = self.ok("backfills", "list")["backfills"]
        self.assertEqual(sorted(r["name"] for r in rows), sorted(["dec", name]))
        self.assertTrue(all(r["started_by"] == "operator" for r in rows))
        shown = self.ok("backfills", "show", "dec")
        self.assertEqual(shown["backfill"]["state"], "active")
        self.assertEqual(shown["coverage"]["requests"], 0)
        self.assertEqual(self.ok("backfills", "pause", "dec")["backfill"]["state"], "paused")
        self.assertEqual(self.ok("backfills", "resume", "dec")["backfill"]["state"], "active")
        self.assertEqual(self.cli("backfills", "cancel", "dec", *self.where)[0], 2)
        cancelled = self.ok("backfills", "cancel", "dec", "--reason", "wrong range")
        self.assertEqual(cancelled["backfill"]["state"], "cancelled")
        self.assertEqual(cancelled["backfill"]["cancel"]["reason"], "wrong range")
        self.assertEqual(self.cli("backfills", "show", "absent", *self.where)[0], 2)
        self.assertEqual(self.cli("backfills", "repair", "dec", "k", *self.where)[0], 2)


if __name__ == "__main__":
    unittest.main()
