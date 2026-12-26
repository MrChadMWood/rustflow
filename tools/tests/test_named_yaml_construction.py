"""Retain one reviewed YAML graph using a separately authenticated Python capture."""

import ast
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from store_fixtures import database


ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"
FIXTURE = ROOT / "tests/fixtures/named-yaml-construction"


@unittest.skipUnless(
    os.environ.get("RF_NAMED_YAML_TARGET") and os.environ.get("RF_NAMED_PLAN_PYTHON"),
    "set RF_NAMED_YAML_TARGET and RF_NAMED_PLAN_PYTHON to the private build and reviewed Python",
)
class NamedYamlConstruction(unittest.TestCase):
    def call(self, command, *, error=None):
        result = subprocess.run(command, capture_output=True, text=True, timeout=20)
        if error is not None:
            self.assertEqual((result.returncode, result.stdout, result.stderr),
                             (1, "", error + "\n"))
            return None
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_retained_yaml_graph_binds_exact_reviewed_implementation(self):
        binary = Path(os.environ["RF_NAMED_YAML_TARGET"]).resolve(strict=True) / "debug"
        builder = binary / "examples/trusted_builder"
        with tempfile.TemporaryDirectory(prefix="named-yaml-") as tmp:
            path = Path(tmp)
            workspace = path / "workspace"
            witness_workspace = path / "witness"
            for target in (workspace, witness_workspace):
                self.call([binary / "rflow", "init", "--workspace", target, "--profile", PROFILE,
                           "--candidate-profile", "--intent", "command:r128:" + "a" * 32, "--json"])
            capture_policy = self.call([binary / "examples/execution_policy", "describe-capture",
                                        workspace, PROFILE, "unused", "unused"])["record_id"]
            source = path / "implementation.py"
            graph = path / "graph.yaml"
            review_file = path / "review.json"
            for file in (source, graph, review_file):
                shutil.copyfile(FIXTURE / file.name, file)
            review = json.loads(review_file.read_bytes())
            raw_source = source.read_bytes()
            raw_graph = graph.read_bytes()
            request = path / "request.json"
            request.write_text(json.dumps({
                "source_path": str(source),
                "interpreter": os.environ["RF_NAMED_PLAN_PYTHON"],
                "cwd": str(path),
                "capture_policy_id": capture_policy,
            }), encoding="utf-8")
            command = [builder, "build-reviewed-named-yaml", workspace, PROFILE, request,
                       "--trust-project", graph, review_file]
            self.call(command[:5], error="TRUST_REQUIRED")

            # A byte substitution invisible to the AST still cannot be approved.
            changed_source = raw_source + b"\n# a different capture\n"
            self.assertEqual(ast.dump(ast.parse(raw_source)), ast.dump(ast.parse(changed_source)))
            source.write_bytes(changed_source)
            self.call(command, error="NAMED_YAML_SOURCE_REVIEW_MISMATCH")
            source.write_bytes(raw_source)
            for old, new in ((b"dag_id: reviewed_yaml", b"dag_id: another_name"),
                             (b"rustflow_captured.", b"other_module."),
                             (b"output: right", b"output: left")):
                with self.subTest(substitution=new):
                    self.assertIn(old, raw_graph)
                    graph.write_bytes(raw_graph.replace(old, new))
                    self.call(command, error="NAMED_YAML_REVIEW_MISMATCH")
            graph.write_bytes(raw_graph.replace(b"rustflow_captured.producer",
                                                b"rustflow_captured.imposter"))
            self.call(command, error="YAML_INVALID_CALLABLE")
            graph.write_bytes(raw_graph)
            review_file.write_text(json.dumps(review | {
                "environment_id": "environment:sha256:" + "0" * 64,
            }), encoding="utf-8")
            self.call(command, error="NAMED_YAML_ENVIRONMENT_REVIEW_MISMATCH")
            review_file.write_text(json.dumps(review), encoding="utf-8")
            db_uri = f"file:{workspace}/metadata.sqlite?mode=ro"
            with database(db_uri, uri=True) as sql:
                for table in ("constructions", "launches", "source_capture_intents"):
                    self.assertEqual(sql.execute(f"SELECT count(*) FROM {table}").fetchone(), (0,))

            receipt = self.call(command)
            self.assertEqual(receipt["state"], "COMMITTED")
            self.assertIs(receipt["execution_authorized"], False)
            self.assertEqual(receipt["command"]["named_yaml"], {
                "digest": "sha256:" + sha256(raw_graph).hexdigest(), "review": review,
            })
            self.assertEqual(receipt["implementation_identity"], review["implementation_identity"])
            self.assertEqual(receipt["bindings"]["environment_id"], review["environment_id"])
            self.assertEqual(receipt["source_map"]["payload"], {
                "source_snapshot_ids": [receipt["bindings"]["source_id"]], "entries": [],
            })
            definition = receipt["definition"]
            self.assertEqual(definition["record_id"], review["definition_id"])
            self.assertEqual(definition["payload"]["dag_id"], "reviewed_yaml")
            self.assertEqual(definition["payload"]["edges"], [{
                "kind": "DATA", "from_task": "producer", "output_name": "right",
                "to_task": "consumer", "input_name": "payload",
            }])
            self.assertEqual(self.call(command), receipt)
            source.write_bytes(changed_source)
            self.call(command, error="NAMED_YAML_SOURCE_REVIEW_MISMATCH")
            source.write_bytes(raw_source)
            graph.write_bytes(raw_graph + b"\n# same graph, different request bytes\n")
            self.call(command, error="INTENT_COLLISION")
            graph.write_bytes(raw_graph)

            # Positive control: the same real Python compile declares another
            # graph. The witness did not choose the retained Definition or port.
            witness = self.call([builder, "build", witness_workspace, PROFILE, request,
                                 "--trust-project"])["receipt"]
            self.assertEqual(witness["implementation_identity"], receipt["implementation_identity"])
            self.assertEqual(witness["bindings"]["source_id"], receipt["bindings"]["source_id"])
            self.assertEqual(witness["definition"]["payload"]["dag_id"], "python_witness")
            self.assertEqual(witness["definition"]["payload"]["edges"][0]["output_name"], "left")
            self.assertNotEqual(witness["definition"]["record_id"], definition["record_id"])

            # The named-plan process needs neither authoring file nor review.
            for file in (source, graph, review_file, request):
                file.unlink()
            selector = {key: review[key] for key in
                        ("definition_id", "producer", "slot", "consumer", "parameter")}
            selector |= {
                "construction_id": receipt["intent_id"],
                "request_digest": receipt["request_digest"],
                "cut": int(receipt["committed_sequence"]),
            }
            selection = path / "selection.json"
            read = [builder, "named-plan", workspace, PROFILE, selection]
            for fields, error in (
                ({"slot": "left"}, "PORT_CONSUMER_EDGE_MISMATCH"),
                ({"producer": "imposter"}, "PORT_CONSUMER_EDGE_MISMATCH"),
                ({"cut": selector["cut"] - 1}, "PORT_CONSTRUCTION_NOT_AT_CUT"),
                ({"request_digest": "sha256:" + "0" * 64}, "PORT_NAMED_CONSTRUCTION_MISMATCH"),
            ):
                selection.write_text(json.dumps(selector | fields), encoding="utf-8")
                self.call(read, error=error)
            selection.write_text(json.dumps(selector), encoding="utf-8")
            proof = self.call(read)
            self.assertEqual(proof["source_digest"], review["source_digest"])
            self.assertEqual(proof["source_snapshot_id"], receipt["bindings"]["source_id"])
            self.assertEqual(proof["implementation_identity"], review["implementation_identity"])
            self.assertEqual(proof["environment_id"], review["environment_id"])
            self.assertEqual(proof["definition_id"], review["definition_id"])
            self.assertEqual(proof["construction_cut"], selector["cut"])
            self.assertEqual(proof["module"], "rustflow_captured")
            self.assertEqual(proof["producer_qualname"], "producer.__wrapped__")
            self.assertEqual(proof["consumer_qualname"], "consumer.__wrapped__")
            self.assertEqual(proof["selected_output"]["name"], "right")
            self.assertEqual(proof["consumer_input"]["name"], "payload")
            codec = {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024}
            self.assertEqual(proof["slots"], {"left": codec, "right": codec})
            self.assertEqual(proof["consumer_result_codec"], codec)
            self.assertEqual(proof["private_consumer_selection"],
                             "PORT_EXECUTABLE_ENVIRONMENT_MISMATCH")
            self.assertIs(proof["execution_authorized"], False)
            with database(db_uri, uri=True) as sql:
                self.assertEqual(sql.execute("SELECT count(*) FROM launches").fetchone(), (1,))
                for table in ("runtime_admissions", "task_completions"):
                    self.assertEqual(sql.execute(f"SELECT count(*) FROM {table}").fetchone(), (0,))

            retained_source = workspace / f"source-{sha256(raw_source).hexdigest()}.utf8"
            retained_source.chmod(0o600)
            retained_source.write_bytes(raw_source.replace(b"producer", b"pRoducer"))
            self.call(read, error="CORRUPT_SOURCE_BYTES")
