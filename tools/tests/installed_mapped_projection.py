"""Source-staged stock console, using one disposable owner-provisioned workspace."""

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from flow_sdk import local


def digest(data):
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


class InstalledMappedProjection(unittest.TestCase):
    def test_original_operation_and_lost_output(self):
        workspace = Path(os.environ["RF_MAPPED_ORIGIN_FIXTURE"])
        database = Path(os.environ["RF_MAPPED_OPERATOR_DATABASE"])
        engine = Path(local.__file__).parent / "_bin" / "flow-local"
        selector = engine.parent / ".mapped"
        selector.mkdir(mode=0o700)
        reference_path = selector / "reference.json"
        reviewed = (workspace / "mapped-origin-test.json").read_bytes()
        manifest = json.loads(reviewed)
        source = (workspace / f"source-{manifest['executable']['source'][7:]}.utf8").read_bytes()
        approvals = Path(self.enterContext(tempfile.TemporaryDirectory()))
        reviewed_path = approvals / "reviewed.json"
        reviewed_path.write_bytes(reviewed)
        source_path = approvals / "source.utf8"
        source_path.write_bytes(source)
        probe = (
            Path(__file__).resolve().parents[2]
            / "crates/flow-cli/src/bin/local_preview/port_origin/mapped_loader.py"
        ).read_bytes()
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            (incarnation,) = db.execute("SELECT incarnation FROM deployment").fetchone()
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (101,))
        reference = {
            "version": 1,
            "name": "approved-projection",
            "owner_uid": os.getuid(),
            "native_db": str(database),
            "incarnation": incarnation,
            "operation": "original-tick",
            "resource": manifest["writes"]["resource"],
            "workspace": str(workspace),
            "reviewed": str(reviewed_path),
            "reviewed_digest": digest(reviewed),
            "source": str(source_path),
            "python": str(Path(os.environ["RF_MAPPED_ORIGIN_PYTHON"]).resolve()),
            "loader_digest": digest(probe),
        }
        for path in (source_path, reviewed_path):
            path.chmod(0o600)

        def provision(**changed):
            reference_path.write_text(json.dumps(reference | changed), encoding="utf-8")
            reference_path.chmod(0o600)

        command = [sys.executable, "-IB", "-m", "flow_sdk._local_cli", "mapped"]

        def call(verb, *args, stdout=subprocess.PIPE):
            return subprocess.run(
                [*command, verb, reference["name"], *args],
                stdin=subprocess.DEVNULL, stdout=stdout, stderr=subprocess.PIPE,
                timeout=15, check=False,
            )

        def refuse(code, *args):
            proc = call("project", *args)
            self.assertNotEqual(proc.returncode, 0, proc.stdout)
            self.assertEqual(proc.stdout, b"")
            self.assertIn(code.encode(), proc.stderr)

        def read():
            with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
                return {
                    table: db.execute(f"SELECT * FROM {table}").fetchall()
                    for table in (
                        "mapped_admission", "invocation", "worker", "attempt",
                        "write_reservation", "accepted", "outcome_outbox",
                    )
                }

        with patch.dict(os.environ, {"RUSTFLOW_MAPPED_REFERENCE": str(reviewed_path)}):
            refuse("MAPPED_OPERATOR_REFERENCE_REFUSED")
        provision()
        self.assertEqual(json.loads(call("inspect").stdout)["evidence"], {"state": "not_admitted"})
        empty = read()
        refuse("invalid command arguments", "--db", str(database))
        source_path.write_bytes(source + b"\n")
        refuse("MAPPED_NATIVE_ENTRY_MISMATCH")
        source_path.write_bytes(source)
        provision(loader_digest=digest(b"other loader"))
        refuse("MAPPED_NATIVE_LOADER_REFUSED")
        provision(python=str(Path(os.environ["RF_MAPPED_ORIGIN_WRONG_PYTHON"]).resolve()))
        refuse("MAPPED_NATIVE_LOADER_REFUSED")
        provision(incarnation="wrong-incarnation")
        refuse("MAPPED_OPERATOR_REFERENCE_REFUSED")

        # A changed offered document has no authority. Even against a new
        # owner reference it must match the exact value from the accepted cut.
        manifest["value_bytes"] = '{"tag":"text","value":"substitute"}'
        substitute = json.dumps(manifest).encode()
        reviewed_path.write_bytes(substitute)
        provision()
        refuse("MAPPED_OPERATOR_REFERENCE_REFUSED")
        provision(reviewed_digest=digest(substitute))
        refuse("MAPPED_NATIVE_INPUT_MISMATCH")
        reviewed_path.write_bytes(reviewed)
        self.assertEqual(read(), empty)
        provision()

        # Fail the public response write after native acceptance has committed.
        with open("/dev/full", "wb") as broken_response:
            self.assertNotEqual(call("project", stdout=broken_response).returncode, 0)
        accepted = read()
        for table in accepted:
            self.assertEqual(len(accepted[table]), 1, table)
        status = call("inspect")
        self.assertEqual(status.returncode, 0, status.stderr)
        evidence = json.loads(status.stdout)["evidence"]
        self.assertEqual(evidence["state"], "accepted")
        receipt = evidence["receipt"]["completion"]
        self.assertEqual(receipt["fence"]["epoch"], 1)
        selected = json.loads(reviewed)["value_bytes"].encode()
        self.assertEqual(evidence["value"], int(hashlib.sha256(selected).hexdigest()[:12], 16))
        repeat = call("project")
        self.assertEqual(repeat.returncode, 0, repeat.stderr)
        self.assertEqual(repeat.stdout, status.stdout)
        self.assertEqual(read(), accepted)

        # The original operation remains readable with launch inputs gone.
        reviewed_path.unlink()
        source_path.unlink()
        self.assertEqual(call("inspect").stdout, status.stdout)
        self.assertEqual(read(), accepted)


if __name__ == "__main__":
    unittest.main()
