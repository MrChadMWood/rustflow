"""`flow deploy`, `flow worker` and `flow workers` (shared deployments).

Argument handling is checked without a native build. With
``RUSTFLOW_LOCAL_ENGINE`` naming a built ``flow-local``, a SQLite profile is
initialized, refused a second time, given a run, inspected and listed, and
insecure or malformed profiles are refused before anything is written. The
TLS and multi-node journeys are ``tests/installed/shared_deployment_workers.py``.
"""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import _local_cli, _local_deployment, local

_DAG = """\
from flow_sdk.local import task
@task(loss_policy="retry_safe")
def a(): return 1
@task(inputs={"x": "a"})
def b(x): return x + 1
"""


class Arguments(unittest.TestCase):
    def test_profile_paths_become_absolute_and_run_id_is_native(self):
        args = _local_deployment._profile_args(
            ["deploy", "inspect", "--run-id", "r", "--profile", "rel/p.json"]
        )
        self.assertEqual(args[:4], ["deploy", "inspect", "--run", "r"])
        self.assertEqual(args[4], "--profile")
        self.assertTrue(os.path.isabs(args[5]) and args[5].endswith("rel/p.json"))

    def test_help_and_missing_operation(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(_local_cli.main(["deploy", "--help"]), 0)
            self.assertEqual(_local_cli.main(["workers"]), 2)
        self.assertIn("flow worker (--backend NAME | --profile FILE)", out.getvalue())


@unittest.skipUnless(os.environ.get("RUSTFLOW_LOCAL_ENGINE"), "RUSTFLOW_LOCAL_ENGINE names no built flow-local")
class SqliteProfile(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(local, "_NATIVE", Path(os.environ["RUSTFLOW_LOCAL_ENGINE"])))
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.profiles = self.directory / "profiles"
        self.profiles.mkdir()
        self.enterContext(patch.dict(os.environ, {"RUSTFLOW_PROFILE_DIR": str(self.profiles)}))
        self.profile("team", backend="sqlite", path=str(self.directory / "team.db"),
                     namespace="team")
        self.source = self.directory / "dag.py"
        self.source.write_text(_DAG, encoding="utf-8")

    def profile(self, name, **fields):
        path = self.profiles / f"{name}.json"
        path.write_text(json.dumps({"version": 1, **fields}))
        path.chmod(0o600)
        return path

    def flow(self, *args):
        # The native child writes to the process's descriptors.
        stdout = self.directory / "stdout"
        with stdout.open("w+") as out, patch("sys.stdout", out):
            saved = os.dup(1)
            os.dup2(out.fileno(), 1)
            try:
                code = _local_cli.main(list(args))
            finally:
                os.dup2(saved, 1)
                os.close(saved)
        text = stdout.read_text()
        return code, json.loads(text) if text.strip() else None

    def test_init_submit_inspect_and_registry(self):
        code, created = self.flow("deploy", "init", "--backend", "team")
        self.assertEqual(code, 0)
        self.assertEqual((created["namespace"], created["deployment"]["backend"]), ("team", "sqlite"))
        self.assertEqual(self.flow("deploy", "init", "--backend", "team")[0], 2)
        code, report = self.flow("deploy", "submit", str(self.source), "--run-id", "r1",
                                 "--backend", "team")
        self.assertEqual(code, 0)
        self.assertEqual((report["run"], report["state"]), ("r1", "active"))
        self.assertEqual(report["tasks"]["a"]["state"], "ready")
        # Idempotent.
        self.assertEqual(self.flow("deploy", "submit", str(self.source), "--run-id", "r1",
                                   "--backend", "team")[0], 0)
        code, inspected = self.flow("deploy", "inspect", "--run-id", "r1", "--backend", "team")
        self.assertEqual(inspected["revision"], report["revision"])
        code, status = self.flow("deploy", "status", "--backend", "team")
        self.assertEqual((status["runs"], status["workers"]), (1, []))
        code, listed = self.flow("workers", "list", "--backend", "team")
        self.assertEqual((code, listed["workers"], listed["next"]), (0, [], None))
        code, drained = self.flow("workers", "drain", "nobody", "--backend", "team")
        self.assertEqual((code, drained["found"]), (1, False))

    def test_unsafe_profiles_are_refused_before_anything_is_written(self):
        cases = {
            "url_password": dict(backend="postgres", schema="rf",
                                 url="postgresql://u:secret@%2Ftmp/x"),
            "no_verify": dict(backend="postgres", schema="rf",
                              url="postgresql://u@db/x?sslmode=require"),
            "fallback": dict(backend="postgres", schema="rf",
                             url="postgresql://u@db/x?sslmode=prefer&sslrootcert=/ca.pem"),
            "no_schema": dict(backend="postgres", url="postgresql://u@%2Ftmp/x"),
            "bad_schema": dict(backend="postgres", schema="pg_x", url="postgresql://u@%2Ftmp/x"),
            "relative": dict(backend="sqlite", path="team.db"),
            "unknown": dict(backend="sqlite", path="/tmp/x.db", extra=1),
        }
        for name, fields in cases.items():
            with self.subTest(name=name):
                self.profile(name, **fields)
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    self.assertEqual(self.flow("deploy", "init", "--backend", name)[0], 2)
        loose = self.profile("loose", backend="sqlite", path=str(self.directory / "loose.db"))
        loose.chmod(0o644)
        self.assertEqual(self.flow("deploy", "init", "--backend", "loose")[0], 2)
        self.assertFalse((self.directory / "loose.db").exists())
        self.assertEqual(self.flow("deploy", "init", "--backend", "absent")[0], 2)


if __name__ == "__main__":
    unittest.main()
