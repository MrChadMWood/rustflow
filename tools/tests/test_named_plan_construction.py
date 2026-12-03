"""Exact SDK named planning from a genuine retained trusted construction."""

from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest

from current_cli import build_current_cli, build_current_example
from identity_reference import canonical
from store_fixtures import database
from test_named_output_authoring import SOURCE


ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"


@unittest.skipUnless(
    os.environ.get("RF_NAMED_PLAN_PYTHON"),
    "set RF_NAMED_PLAN_PYTHON to the reviewed builder interpreter",
)
class NamedPlanConstruction(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.flow = build_current_cli(ROOT)
        cls.builder = build_current_example(ROOT, "flow-runtime", "trusted_builder")
        cls.policy = build_current_example(ROOT, "flow-store", "execution_policy")

    def call(self, command):
        result = subprocess.run(command, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_retained_construction_binds_exact_named_plan(self):
        for slot in ("left", "right"):
            with (
                self.subTest(slot=slot),
                tempfile.TemporaryDirectory(prefix="named-plan-") as tmp,
            ):
                self.check_construction(Path(tmp), slot)

    def check_construction(self, path, slot):
        workspace = path / "workspace"
        self.call(
            [
                self.flow,
                "init",
                "--workspace",
                workspace,
                "--profile",
                PROFILE,
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ]
        )
        capture_policy = self.call(
            [self.policy, "describe-capture", workspace, PROFILE, "unused", "unused"]
        )
        code = SOURCE.replace('producer()["right"]', f'producer()["{slot}"]')
        source = path / "named.py"
        source.write_text(code, encoding="utf-8")
        request = path / "request.json"
        request.write_text(
            json.dumps(
                {
                    "source_path": str(source),
                    "interpreter": os.environ["RF_NAMED_PLAN_PYTHON"],
                    "cwd": str(path),
                    "capture_policy_id": capture_policy["record_id"],
                }
            ),
            encoding="utf-8",
        )
        build = [self.builder, "build", workspace, PROFILE, request, "--trust-project"]
        result = self.call(build)
        retained = result["receipt"]
        bindings = retained["bindings"]
        definition_id = retained["definition"]["record_id"]
        self.assertEqual(retained["state"], "COMMITTED")
        self.assertIs(result["execution_authorized"], False)
        cut = int(retained["committed_sequence"])
        selector = {
            "construction_id": retained["intent_id"],
            "request_digest": retained["request_digest"],
            "cut": cut,
            "definition_id": definition_id,
            "producer": "producer",
            "slot": slot,
            "consumer": "consumer",
            "parameter": "payload",
        }
        selection_file = path / "selection.json"
        selection_file.write_text(json.dumps(selector), encoding="utf-8")
        read = [self.builder, "named-plan", workspace, PROFILE, selection_file]
        source.unlink()
        initial = self.call(read)
        # Reacquire the writer generation via exact construction replay. This
        # does not run the builder or require the author's original file.
        self.assertIs(self.call(build)["replayed"], True)
        self.assertEqual(self.call(read), initial)
        self.check_verified_loader(read, slot)
        with database(f"file:{workspace}/metadata.sqlite?mode=ro", uri=True) as db:
            workspace_id, generation, head = db.execute(
                "SELECT workspace_id,generation,last_sequence FROM workspace_header"
            ).fetchone()
            self.assertGreater(generation, int(retained["owner_generation"]))
            self.assertGreater(head, cut)
            for table in ("runtime_admissions", "task_completions"):
                self.assertEqual(
                    db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('asset_binding','result')"
                ).fetchone()[0],
                0,
            )
            environment = json.loads(
                db.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (bindings["environment_id"],),
                ).fetchone()[0]
            )
        (sdk_bundle,) = [
            entry
            for entry in environment["dependency_files"]
            if entry["path"] == "builtin:flow_sdk/bundle-v1"
        ]
        self.assertEqual(sdk_bundle["role"], "TRUSTED_BOOTSTRAP")
        self.assertGreater(int(sdk_bundle["size_bytes"]), 0)
        codec = {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024}
        source_hash = sha256(code.encode()).hexdigest()
        self.assertEqual(
            initial,
            {
                "workspace": workspace_id,
                "construction_id": retained["intent_id"],
                "construction_request_digest": retained["request_digest"],
                "construction_cut": cut,
                "definition_id": definition_id,
                "source_snapshot_id": bindings["source_id"],
                "source_digest": f"sha256:{source_hash}",
                "implementation_identity": retained["implementation_identity"],
                "environment_id": bindings["environment_id"],
                "abi": environment["abi"],
                "sdk_bundle": sdk_bundle,
                "module": "rustflow_captured",
                "producer_qualname": "producer.__wrapped__",
                "consumer_qualname": "consumer.__wrapped__",
                "selected_output": {
                    "owner": {"definition_id": definition_id, "task_path": "producer"},
                    "direction": "output",
                    "kind": "named_output",
                    "name": slot,
                },
                "consumer_input": {
                    "owner": {"definition_id": definition_id, "task_path": "consumer"},
                    "direction": "input",
                    "name": "payload",
                },
                "slots": {"left": codec, "right": codec},
                "consumer_result_codec": codec,
                "private_consumer_selection": "PORT_EXECUTABLE_ENVIRONMENT_MISMATCH",
                "execution_authorized": False,
            },
        )
        native_db = path / "named-native.db"
        native = [
            self.builder,
            "named-native-plan",
            workspace,
            PROFILE,
            selection_file,
            native_db,
        ]
        wrong = selector | {"slot": "right" if slot == "left" else "left"}
        selection_file.write_text(json.dumps(wrong), encoding="utf-8")
        self.assert_refused(native, "PORT_CONSUMER_EDGE_MISMATCH")
        self.assertFalse(native_db.exists())
        selection_file.write_text(json.dumps(selector), encoding="utf-8")
        self.check_native_projection(self.call(native), initial, native_db)
        sibling = "right" if slot == "left" else "left"
        for change, error in (
            ({"cut": cut - 1}, "PORT_CONSTRUCTION_NOT_AT_CUT"),
            ({"cut": head}, "PORT_CONSTRUCTION_NOT_AT_CUT"),
            ({"slot": sibling}, "PORT_CONSUMER_EDGE_MISMATCH"),
            (
                {"request_digest": "sha256:" + "f" * 64},
                "PORT_NAMED_CONSTRUCTION_MISMATCH",
            ),
            (
                {"definition_id": "definition:sha256:" + "f" * 64},
                "PORT_CONSUMER_DEFINITION_MISMATCH",
            ),
        ):
            selection_file.write_text(json.dumps(selector | change), encoding="utf-8")
            self.assert_refused(read, error)
        selection_file.write_text(json.dumps(selector), encoding="utf-8")
        capture = workspace / f"source-{source_hash}.utf8"
        capture.chmod(0o600)
        capture.write_text(code.replace("20", "21"), encoding="utf-8")
        self.assert_refused(read, "CORRUPT_SOURCE_BYTES")

    def assert_refused(self, command, error):
        result = subprocess.run(command, capture_output=True, text=True, timeout=20)
        self.assertEqual(
            (result.returncode, result.stdout, result.stderr), (1, "", error + "\n")
        )

    def check_native_projection(self, result, retained, db):
        self.assertEqual(result["private_submission"], "INVALID")
        self.assertIs(result["execution_authorized"], False)
        pin = result["pin"]
        self.assertEqual(pin["workspace"], retained["workspace"])
        self.assertEqual(pin["construction_id"], retained["construction_id"])
        self.assertEqual(pin["request_digest"], retained["construction_request_digest"])
        self.assertEqual(pin["cut"], retained["construction_cut"])
        self.assertEqual(pin["definition_id"], retained["definition_id"])
        self.assertEqual(
            pin["loader"]["source_snapshot_id"], retained["source_snapshot_id"]
        )
        self.assertEqual(pin["loader"]["source_digest"], retained["source_digest"])
        self.assertEqual(pin["loader"]["environment_id"], retained["environment_id"])
        self.assertEqual(pin["loader"]["sdk"], retained["sdk_bundle"])
        self.assertEqual(pin["loader"]["abi"], retained["abi"])
        self.assertEqual(pin["producer"]["qualname"], retained["producer_qualname"])
        self.assertEqual(pin["producer"]["slots"], retained["slots"])
        self.assertEqual(pin["consumer"]["qualname"], retained["consumer_qualname"])
        self.assertEqual(pin["consumer"]["codec"], retained["consumer_result_codec"])
        self.assertEqual(
            pin["edge"],
            {
                "producer": "producer",
                "slot": retained["selected_output"]["name"],
                "consumer": "consumer",
                "parameter": "payload",
            },
        )
        producer, consumer = (
            result[f"{role}_invocation"] for role in ("producer", "consumer")
        )
        self.assertEqual(producer["id"]["task"], "producer")
        self.assertEqual(consumer["id"]["task"], "consumer")
        digest = sha256(b"rustflow/named-sdk-submission-probe/v1\0" + canonical(pin))
        revision = f"sha256:{digest.hexdigest()}"
        for invocation in (producer, consumer):
            self.assertEqual(invocation["id"]["revision"], revision)
            self.assertEqual(invocation["definition"], revision)
        self.assertEqual(producer["output_contract"], result["named_output_contract"])
        self.assertEqual(consumer["inputs"], result["selected_input"])
        self.assertEqual(
            result["consumer_object_plan"],
            {
                "outputs": {"consumer": retained["consumer_result_codec"]},
            },
        )
        with database(f"file:{db}?mode=ro", uri=True) as connection:
            for table in ("invocation", "attempt", "outcome_outbox"):
                self.assertEqual(
                    connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )

    def check_verified_loader(self, read, slot):
        python = os.environ["RF_NAMED_PLAN_PYTHON"]
        fixture = Path(__file__).parent / "fixtures/named_sdk_loader.py"
        for mode, refusal in (
            ("exact", None),
            ("source", "BOOTSTRAP_PROTOCOL_REJECTED"),
            ("sdk-digest", "SDK_HANDLE_REFUSED"),
            ("sdk-size", "SDK_HANDLE_REFUSED"),
            ("abi", "NAMED_FIXTURE_INTERPRETER_MISMATCH"),
            ("image", "NAMED_FIXTURE_INTERPRETER_MISMATCH"),
        ):
            with self.subTest(loader=mode):
                sender, receiver = socket.socketpair()
                with (
                    sender,
                    receiver,
                    subprocess.Popen(
                        [
                            python,
                            "-I",
                            "-S",
                            "-B",
                            fixture,
                            ROOT / "python/rustflow_worker",
                            mode,
                        ],
                        stdin=receiver,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                    ) as child,
                ):
                    receiver.close()
                    sent = subprocess.run(
                        [*read, python],
                        stdin=sender,
                        capture_output=True,
                        text=True,
                        timeout=20,
                    )
                    sender.close()
                    out, err = child.communicate(timeout=20)
                self.assertEqual(sent.returncode, 0, sent.stderr + err)
                if refusal is None:
                    self.assertEqual((child.returncode, err), (0, ""))
                    self.assertEqual(
                        json.loads(out),
                        {"resolved": ["producer", "consumer"], "slot": slot},
                    )
                else:
                    self.assertEqual(
                        (child.returncode, out, err), (1, "", refusal + "\n")
                    )
