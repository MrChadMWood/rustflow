"""Build and reopen the private, owner-pinned mixed-codec Definition."""

import ast
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import unittest

from store_fixtures import database


ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"
FIXTURE = ROOT / "tests/fixtures/named-codec-definition"


def content_id(domain, payload):
    # Independent canonical preimage for this ASCII fixture. A fresh content
    # ID is not the builder owner's separately provisioned approval.
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    tag = domain.encode()
    framed = b"localflow\0" + struct.pack(">HH", 1, len(tag)) + tag
    return domain + ":sha256:" + sha256(framed + struct.pack(">Q", len(body)) + body).hexdigest()


def rehash(definition):
    definition["record_id"] = content_id("definition", definition["payload"])
    return definition


@unittest.skipUnless(
    os.environ.get("RF_NAMED_CODEC_TARGET") and os.environ.get("RF_NAMED_PLAN_PYTHON"),
    "set RF_NAMED_CODEC_TARGET to the private build and RF_NAMED_PLAN_PYTHON to reviewed CPython",
)
class NamedCodecDefinition(unittest.TestCase):
    def call(self, command, *, error=None):
        result = subprocess.run(command, capture_output=True, text=True, timeout=20)
        if error is not None:
            self.assertEqual((result.returncode, result.stdout, result.stderr),
                             (1, "", error + "\n"))
            return None
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_reviewed_mixed_definition_reopens_with_exact_selected_codec(self):
        binary = Path(os.environ["RF_NAMED_CODEC_TARGET"]).resolve(strict=True) / "debug"
        builder = binary / "examples/trusted_builder"
        python = Path(os.environ["RF_NAMED_PLAN_PYTHON"]).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="named-codec-") as tmp:
            path = Path(tmp)
            workspace = path / "workspace"
            self.call([binary / "flow", "init", "--workspace", workspace, "--profile", PROFILE,
                       "--candidate-profile", "--intent", "command:r128:" + "a" * 32, "--json"])
            capture_policy = self.call([binary / "examples/execution_policy", "describe-capture",
                                        workspace, PROFILE, "unused", "unused"])["record_id"]
            definition = json.loads((FIXTURE / "definition.json").read_bytes())
            self.assertEqual(rehash(deepcopy(definition)), definition)
            source = path / "implementation.py"
            source_bytes = (FIXTURE / source.name).read_bytes()
            source.write_bytes(source_bytes)
            offered = path / "definition.json"
            request = path / "request.json"
            arguments = {
                "source_path": str(source), "interpreter": str(python),
                "cwd": str(path), "capture_policy_id": capture_policy,
            }
            request.write_text(json.dumps(arguments), encoding="utf-8")
            offered.write_text(json.dumps(definition), encoding="utf-8")
            command = [builder, "build-reviewed-named-codec", workspace, PROFILE, request,
                       "--trust-project", offered]
            self.call(command[:5], error="TRUST_REQUIRED")

            for field, value in (("codec", "json"), ("codec_version", "2"), ("max_bytes", 31)):
                with self.subTest(field=field):
                    changed = deepcopy(definition)
                    changed["payload"]["tasks"][1]["outputs"][1][field] = value
                    offered.write_text(json.dumps(changed), encoding="utf-8")
                    self.call(command, error="NAMED_PLAN_DEFINITION_MISMATCH")
                    offered.write_text(json.dumps(rehash(changed)), encoding="utf-8")
                    self.call(command, error="NAMED_CODEC_DEFINITION_NOT_REVIEWED")
            changed = deepcopy(definition)
            changed["payload"]["edges"][0]["output_name"] = "left"
            changed["payload"]["tasks"][0]["bindings"]["payload"]["output_name"] = "left"
            offered.write_text(json.dumps(rehash(changed)), encoding="utf-8")
            self.call(command, error="NAMED_CODEC_DEFINITION_NOT_REVIEWED")
            offered.write_text(json.dumps(definition), encoding="utf-8")

            changed_source = source_bytes + b"\n# Same AST, different capture.\n"
            self.assertEqual(ast.dump(ast.parse(source_bytes)), ast.dump(ast.parse(changed_source)))
            source.write_bytes(changed_source)
            self.call(command, error="NAMED_CODEC_SOURCE_NOT_REVIEWED")
            source.write_bytes(source_bytes)
            changed_python = path / "unreviewed-python"
            changed_python.write_bytes(python.read_bytes() + b"\0")
            changed_python.chmod(0o700)
            request.write_text(json.dumps(arguments | {"interpreter": str(changed_python)}),
                               encoding="utf-8")
            self.call(command, error="UNREVIEWED_INTERPRETER")
            request.write_text(json.dumps(arguments), encoding="utf-8")
            changed_profile = json.loads(PROFILE.read_bytes())
            del changed_profile["profile_id"]
            changed_profile["limits"]["query_rows"] = "127"
            changed_profile["profile_id"] = content_id("profile", changed_profile)
            other_profile = path / "different-profile.json"
            other_profile.write_text(json.dumps(changed_profile), encoding="utf-8")
            self.call(command[:3] + [other_profile] + command[4:],
                      error="NAMED_CODEC_ENVIRONMENT_NOT_REVIEWED")

            db_uri = f"file:{workspace}/metadata.sqlite?mode=ro"
            with database(db_uri, uri=True) as sql:
                for table in ("constructions", "launches", "source_capture_intents"):
                    self.assertEqual(sql.execute(f"SELECT count(*) FROM {table}").fetchone(), (0,))

            report = self.call(command)
            receipt, plan = report["receipt"], report["plan"]
            self.assertEqual(receipt["state"], "COMMITTED")
            self.assertIs(receipt["execution_authorized"], False)
            self.assertEqual(receipt["definition"], definition)
            self.assertEqual(receipt["command"]["named_codec"], {
                "definition_id": definition["record_id"],
                "source_digest": "sha256:" + sha256(source_bytes).hexdigest(),
            })
            self.assertEqual(plan["definition_id"], definition["record_id"])
            self.assertEqual(plan["selected_output"], {
                "owner": {"definition_id": definition["record_id"], "task_path": "producer"},
                "direction": "output", "kind": "named_output", "name": "right",
            })
            self.assertEqual(plan["consumer_input"], {
                "owner": {"definition_id": definition["record_id"], "task_path": "consumer"},
                "direction": "input", "name": "payload",
            })
            self.assertEqual(plan["slots"], {
                "left": {"id": "json", "version": 1, "max_bytes": 8},
                "right": {"id": "pickle", "version": 1, "max_bytes": 32},
            })
            self.assertEqual(plan["consumer_input_codec"], plan["slots"]["right"])
            self.assertEqual(plan["consumer_result_codec"],
                             {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024})
            self.assertIs(plan["decode_authorized"], False)
            self.assertIs(plan["execution_authorized"], False)
            self.assertEqual(self.call(command), report)

            # The unmodified SDK named-plan route cannot use this construction.
            selection = path / "selector.json"
            selection.write_text(json.dumps({
                "construction_id": receipt["intent_id"], "request_digest": receipt["request_digest"],
                "cut": int(receipt["committed_sequence"]), "definition_id": definition["record_id"],
                "producer": "producer", "slot": "right", "consumer": "consumer", "parameter": "payload",
            }), encoding="utf-8")
            self.call([builder, "named-plan", workspace, PROFILE, selection],
                      error="UNSUPPORTED_OUTPUT_CONTRACT")
            with database(db_uri, uri=True) as sql:
                self.assertEqual(sql.execute("SELECT count(*) FROM constructions").fetchone(), (1,))
                self.assertEqual(sql.execute("SELECT count(*) FROM launches").fetchone(), (1,))
                for table in ("runtime_admissions", "task_completions"):
                    self.assertEqual(sql.execute(f"SELECT count(*) FROM {table}").fetchone(), (0,))

            # A new owner reopening an exact request verifies the retained
            # capture as well as the currently offered bytes.
            retained = workspace / f"source-{sha256(source_bytes).hexdigest()}.utf8"
            retained.chmod(0o600)
            retained.write_bytes(source_bytes.replace(b"producer", b"pRoducer"))
            self.call(command, error="CORRUPT_SOURCE_BYTES")
