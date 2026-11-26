"""Known native failure-source references, distinct from opaque D03 application data."""

import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from current_cli import build_current_cli
from test_passive_archives import ROOT, bind_view, pack, unpack


class ArchiveFailureContext(unittest.TestCase):
    def test_native_failed_fixture_and_resealed_source_context(self):
        release = any(key in os.environ for key in (
            "RUSTFLOW_CURRENT_RELEASE_CLI", "RUSTFLOW_CURRENT_RELEASE_CLI_SHA256"
        ))
        if release and any(key in os.environ for key in (
            "RUSTFLOW_CURRENT_DEBUG_CLI", "RUSTFLOW_CURRENT_DEBUG_CLI_SHA256"
        )):
            self.fail("Supply only one current CLI build profile")
        flow = build_current_cli(ROOT, release=release, legacy_setting="FLOW_BINARY")
        profile = ROOT / "profiles/candidates/builder-linux-dx008.json"
        fixture = ROOT / "tests/fixtures/archive/native-failed-200k.lfar"
        ordinary = ROOT / "tests/fixtures/archive/native-ordinary-200k.lfar"
        manifest, members = unpack(fixture.read_bytes())
        original = json.loads(members[0])
        foreign = json.loads(unpack(ordinary.read_bytes())[1][0])
        foreign_id = foreign["initial"]["construction"]["bindings"]["source_id"]
        scratch = tempfile.TemporaryDirectory(prefix="failure-context-")
        self.addCleanup(scratch.cleanup)
        directory = Path(scratch.name)
        for case, expected in (
            ("intact", None),
            ("absent-foreign-source", "TASK_FAILURE_SOURCE_MISMATCH"),
            ("present-foreign-source", "INVALID_ARCHIVE_SEMANTICS"),
            ("missing-required-source-record", "ARCHIVE_REFERENCE_UNAVAILABLE"),
            ("missing-diagnostic-source", "INVALID_FIELDS"),
            ("null-diagnostic-source", "INVALID_FIELDS"),
        ):
            with self.subTest(case=case):
                view = copy.deepcopy(original)
                actual_source = view["initial"]["construction"]["bindings"]["source_id"]
                task = view["tasks"]["consume"]
                diagnostic = task["completion_proposal"]["payload"]["entries"][
                    "failure"
                ]["entries"]
                self.assertEqual(diagnostic["kind"]["value"], "USER_EXCEPTION")
                self.assertEqual(diagnostic["exception_type"]["value"], "ValueError")
                self.assertEqual(
                    diagnostic["captured_source_id"]["value"], actual_source
                )
                if case == "absent-foreign-source":
                    wrong = "source_snapshot:sha256:" + "f" * 64
                    self.assertNotIn(wrong, view["records"])
                    diagnostic["captured_source_id"]["value"] = wrong
                elif case == "present-foreign-source":
                    self.assertNotEqual(foreign_id, actual_source)
                    view["records"][foreign_id] = copy.deepcopy(
                        foreign["records"][foreign_id]
                    )
                    diagnostic["captured_source_id"]["value"] = foreign_id
                elif case == "missing-required-source-record":
                    del view["records"][actual_source]
                elif case == "missing-diagnostic-source":
                    del diagnostic["captured_source_id"]
                elif case == "null-diagnostic-source":
                    diagnostic["captured_source_id"] = {"tag": "null"}
                proposal = json.dumps(
                    task["completion_proposal"], sort_keys=True, separators=(",", ":")
                ).encode()
                task["completion_digest"] = (
                    "sha256:" + hashlib.sha256(proposal).hexdigest()
                )
                view["terminal"]["tasks"] = copy.deepcopy(view["tasks"])
                changed = copy.deepcopy(manifest)
                body = json.dumps(view, sort_keys=True, separators=(",", ":")).encode()
                changed["members"][0].update(
                    size=str(len(body)),
                    digest="sha256:" + hashlib.sha256(body).hexdigest(),
                )
                bind_view(changed, view)
                path = directory / f"{case}.lfar"
                path.write_bytes(pack(changed, [body]))
                command = [
                    str(flow),
                    "archive",
                    "inspect",
                    "--input",
                    str(path),
                    "--profile",
                    str(profile),
                    "--candidate-profile",
                    "--archive-budget",
                    "development-20261116",
                    "--json",
                ]
                result = subprocess.run(
                    command,
                    capture_output=True,
                    text=True,
                    timeout=40,
                    env={**os.environ, "PATH": "/nonexistent"},
                )
                data = json.loads(result.stdout)
                (directory / f"{case}.json").write_text(
                    json.dumps(
                        {
                            "command": command,
                            "exit": result.returncode,
                            "stdout": data,
                            "stderr": result.stderr,
                        },
                        indent=2,
                    )
                )
                if expected is None:
                    self.assertEqual(result.returncode, 0, data)
                    self.assertEqual(data["data"]["terminal"]["execution"], "FAILED")
                    self.assertEqual(data["data"], original)
                else:
                    self.assertNotEqual(result.returncode, 0, data)
                    self.assertEqual(data["error"]["code"], expected, data)
                print(
                    f"failure/{case}: {expected or 'native FAILED positive'}",
                    flush=True,
                )
