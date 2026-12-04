"""Build and reopen the private, owner-pinned mixed-codec Definition."""

import ast
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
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

    @unittest.skipUnless(os.environ.get("RF_NAMED_DECODER_INSTALLED"),
                         "set RF_NAMED_DECODER_INSTALLED to an offline installed SDK")
    def test_decoder_approval_is_for_one_exact_live_attempt(self):
        binary = Path(os.environ["RF_NAMED_CODEC_TARGET"]).resolve(strict=True) / "debug"
        builder = binary / "examples/trusted_builder"
        ordinary_builder = Path(os.environ["RF_NAMED_DECODER_DEFAULT_BUILDER"]).resolve(strict=True)
        python = Path(os.environ["RF_NAMED_PLAN_PYTHON"]).resolve(strict=True)
        installed = Path(os.environ["RF_NAMED_DECODER_INSTALLED"]).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="named-decoder-") as tmp:
            root = Path(tmp)
            workspace = root / "workspace"
            self.call([binary / "flow", "init", "--workspace", workspace, "--profile", PROFILE,
                       "--candidate-profile", "--intent", "command:r128:" + "a" * 32, "--json"])
            policy = self.call([binary / "examples/execution_policy", "describe-capture",
                                workspace, PROFILE, "unused", "unused"])["record_id"]
            request = root / "request.json"
            request.write_text(json.dumps({
                "source_path": str(FIXTURE / "implementation.py"), "interpreter": str(python),
                "cwd": str(root), "capture_policy_id": policy,
            }), encoding="utf-8")
            constructed = self.call([builder, "build-reviewed-named-codec", workspace, PROFILE,
                                     request, "--trust-project", FIXTURE / "definition.json"])
            receipt = constructed["receipt"]
            self.assertIs(constructed["plan"]["decode_authorized"], False)
            selector = root / "selector.json"
            selector.write_text(json.dumps({
                "construction_id": receipt["intent_id"], "request_digest": receipt["request_digest"],
                "cut": int(receipt["committed_sequence"]), "definition_id": receipt["definition"]["record_id"],
                "producer": "producer", "slot": "right", "consumer": "consumer", "parameter": "payload",
            }), encoding="utf-8")
            for reader in (builder, ordinary_builder):
                self.call([reader, "named-plan", workspace, PROFILE, selector],
                          error="UNSUPPORTED_OUTPUT_CONTRACT")

            mode = "reviewed-named-decoder-fixture"
            refused = root / "default-refusal"
            arguments = [mode, workspace, PROFILE, selector, refused, python, installed, "exact"]
            self.call([ordinary_builder, *arguments], error="TRUST_REQUIRED")
            for name, status, message in (
                ("flow", 3, "UNSUPPORTED_COMMAND\n"),
                ("flow-local", 2, "flow-local: usage:"),
            ):
                run = subprocess.run([binary / name, *arguments], capture_output=True,
                                     text=True, timeout=20)
                self.assertEqual((run.returncode, run.stdout), (status, ""))
                self.assertTrue(run.stderr.startswith(message), run.stderr)
            self.assertFalse(refused.exists())

            def run_case(case, *, error=None, case_python=python, sdk=installed, tag=None):
                scratch = root / (tag or case)
                result = self.call([builder, mode, workspace, PROFILE,
                                    selector, scratch, case_python, sdk, case], error=error)
                return result, scratch

            result, scratch = run_case("exact")
            self.assertEqual(result["value"], 42)
            fence = result["consumer_fence"]
            accepted = result["producer_receipt"]["completion"]
            self.assertEqual(fence["epoch"], 1)
            self.assertEqual(fence["invocation"]["task"], "consumer")
            self.assertEqual(accepted["fence"]["invocation"]["task"], "producer")
            self.assertEqual(fence["invocation"]["revision"], accepted["fence"]["invocation"]["revision"])
            with database(f"file:{scratch}/native.db?mode=ro", uri=True) as sql:
                self.assertEqual(sql.execute("SELECT commit_id FROM accepted").fetchall(),
                                 [(accepted["commit"],)])
                link, state = sql.execute(
                    "SELECT named_input,state FROM attempt WHERE id=?",
                    (fence["attempt"],)
                ).fetchone()
                self.assertEqual(state, "dispatch")
                self.assertEqual(json.loads(link)["consumer"], fence)
                self.assertEqual(json.loads(link)["producer"], result["producer_receipt"])

            for case, reason in (
                ("wrong-role", "APPROVAL_REFUSED"), ("other-attempt", "APPROVAL_REFUSED"),
                ("wrong-descriptor", "APPROVAL_REFUSED"), ("wrong-receipt", "APPROVAL_REFUSED"),
                ("wrong-decoder", "APPROVAL_REFUSED"), ("wrong-environment", "APPROVAL_REFUSED"),
                ("expired", "APPROVAL_REFUSED"), ("inactive", "ATTEMPT_NOT_LIVE"),
                ("corrupt-bytes", "BYTES_MISMATCH"), ("different-reference", "BYTES_MISMATCH"),
            ):
                with self.subTest(case=case):
                    _, scratch = run_case(case, error="NAMED_DECODER_" + reason)
                    with database(f"file:{scratch}/native.db?mode=ro", uri=True) as sql:
                        self.assertEqual(sql.execute("SELECT task FROM accepted").fetchall(),
                                         [("producer",)])

            changed_sdk = root / "changed-sdk"
            (changed_sdk / "flow_sdk").mkdir(parents=True)
            codec = (installed / "flow_sdk/_local_object.py").read_bytes()
            (changed_sdk / "flow_sdk/_local_object.py").write_bytes(codec + b"\n# changed\n")
            _, scratch = run_case("exact", sdk=changed_sdk, tag="changed-codec",
                                  error="NAMED_INSTALLED_CODEC_MISMATCH")
            self.assertFalse((scratch / "native.db").exists())

            changed = root / "changed-runtime"
            shutil.copytree(python.parent.parent, changed)
            changed_python = changed / "bin/python3.13"
            with changed_python.open("ab") as executable:
                executable.write(b"\0")
            _, scratch = run_case("exact", case_python=changed_python, tag="changed-image",
                                  error="UNREVIEWED_INTERPRETER")
            self.assertFalse((scratch / "native.db").exists())
            shutil.copyfile(python, changed_python)
            (changed / "lib/python3.13/not-reviewed.py").write_text("# added", encoding="utf-8")
            _, scratch = run_case("exact", case_python=changed_python, tag="changed-stdlib",
                                  error="INTERPRETER_LOCATION_MISMATCH")
            self.assertFalse((scratch / "native.db").exists())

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
