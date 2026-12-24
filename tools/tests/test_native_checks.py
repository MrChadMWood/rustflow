"""Independent checks execute natively on exact unpublished materializations."""

import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import unittest

import test_asset_registry as assets
from store_fixtures import database
from test_environment_store import content_id
from wall_clock_profile import wall_clock_incidental


# Borrows AssetRegistry's setUp, so it is marked itself. Verdict, replay and
# refusal oracles; none is elapsed time.
@wall_clock_incidental
class NativeChecks(unittest.TestCase):
    setUpClass = classmethod(assets.AssetRegistry.setUpClass.__func__)
    setUp = assets.AssetRegistry.setUp
    call = assets.AssetRegistry.call
    argv = assets.AssetRegistry.argv
    asset = assets.AssetRegistry.asset
    seal = assets.AssetRegistry.seal
    register = assets.AssetRegistry.register
    produced = assets.AssetRegistry.produced
    asset_definition = assets.AssetRegistry.asset_definition
    application_state = assets.AssetRegistry.application_state

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_NATIVE_CHECK_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(assets.fixture.ROOT / "target"):
                raise AssertionError("Native check evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_INDEPENDENT_CHECKS", observations=cls.observations
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def check(self, action, subject=None, *, write=None, intent=None, expected=0):
        if write is not None:
            subject = self.root / f"check-{self.next_intent}.json"
            subject.write_text(json.dumps(write))
        arguments = [
            str(self.flow),
            "check",
            action,
            str(subject),
            "--profile",
            str(self.profile),
            "--candidate-profile",
            "--json",
        ]
        if action != "seal":
            arguments += ["--workspace", str(self.workspace)]
        if action in ("register", "run"):
            arguments += [
                "--intent",
                intent or "command:r128:" + f"{self.next_intent:032x}",
            ]
        self.next_intent += 1
        result = subprocess.run(
            arguments,
            capture_output=True,
            text=True,
            timeout=15,
            env=dict(os.environ, PATH="/nonexistent"),
        )
        self.observations.append(
            dict(
                case=self.id(),
                argv=arguments,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def declare(
        self,
        predicate,
        subjects=("data",),
        revision="1",
        kind="NATIVE_CHECK_CONTRACT_V1",
    ):
        record = self.check(
            "seal",
            write=dict(
                kind=kind,
                revision=revision,
                subjects=list(subjects),
                predicate=predicate,
            ),
        )["data"]
        self.validator.validate(record)
        self.check("register", write=record)
        self.assertEqual(
            self.check("inspect", record["record_id"])["data"]["record"], record
        )
        return record["record_id"]

    def versions(self, *, file_output=False):
        key, definition, producer, commands, _ = self.produced(file_output=file_output)
        side_key = self.register(
            self.seal("asset_key", dict(namespace="finance", path=["side"]))
        )
        side_definition = self.register(
            self.seal("asset_definition", self.asset_definition(side_key))
        )
        producer["outputs"].append(
            dict(
                asset_key_id=side_key,
                asset_definition_id=side_definition,
                output=dict(task_path="produce", output_name="side"),
            )
        )
        producer_id = self.register(self.seal("producer_binding", producer))
        versions = {}
        for name, key_id, definition_id in [
            ("data", key, definition),
            ("side", side_key, side_definition),
        ]:
            binding = self.register(
                self.seal(
                    "asset_binding",
                    dict(
                        asset_key_id=key_id,
                        asset_definition_id=definition_id,
                        scope=self.scope,
                        partition=None,
                        target=dict(
                            kind="PRODUCED",
                            producer_binding_id=producer_id,
                            output=dict(task_path="produce", output_name=name),
                        ),
                    ),
                )
            )
            materialized = self.asset(
                "materialize",
                write=dict(
                    asset_binding_id=binding,
                    producer_command_id=commands["produce"],
                    metadata={"tag": "map", "entries": {}},
                ),
            )["data"]["record"]
            versions[name] = materialized
        self.source.unlink()
        return versions

    def test_check_existing_data_independently_records_pass_fail_and_replays_same_clock(
        self,
    ):
        versions = self.versions()
        contract = self.declare(
            dict(
                kind="VALUE_EQUALS",
                subject="data",
                expected={"tag": "int", "decimal": "42"},
            )
        )
        request = dict(
            contract_id=contract, subjects={"data": versions["data"]["record_id"]}
        )
        intent = "command:r128:" + "d" * 32
        passed = self.check("run", write=request, intent=intent)["data"]
        self.validator.validate(passed["record"])
        self.assertEqual(passed["record"]["payload"]["verdict"], "PASS")
        self.assertEqual(passed["record"]["payload"]["sampling"], "FULL")
        self.assertEqual(
            passed["record"]["payload"]["subjects"]["data"]["result_id"],
            versions["data"]["payload"]["result_id"],
        )
        self.assertEqual(
            self.check("run", write=request, intent=intent)["data"], passed
        )
        self.assertEqual(
            self.check("inspect", passed["record"]["record_id"])["data"]["record"],
            passed["record"],
        )
        request["subjects"]["data"] = versions["side"]["record_id"]
        self.check("run", write=request, intent=intent, expected=7)
        failed = self.check("run", write=request)["data"]["record"]
        self.assertEqual(failed["payload"]["verdict"], "FAIL")
        self.assertEqual(
            self.check("inspect", failed["record_id"])["data"]["record"], failed
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='check'"
                ).fetchone()[0],
                2,
            )
            self.assertEqual(
                connection.execute("SELECT count(*) FROM accepted_events").fetchone()[
                    0
                ],
                1,
            )

    def test_cross_subjects_and_revised_contract_are_exact_and_missing_subjects_refuse(
        self,
    ):
        versions = self.versions()
        predicate = dict(kind="SUBJECTS_EQUAL", left="left", right="right")
        contract = self.declare(predicate, subjects=("left", "right"))
        revised = self.declare(predicate, subjects=("left", "right"), revision="2")
        self.assertNotEqual(contract, revised)
        request = dict(
            contract_id=contract,
            subjects={
                "left": versions["data"]["record_id"],
                "right": versions["data"]["record_id"],
            },
        )
        passed = self.check("run", write=request)["data"]["record"]
        self.assertEqual(passed["payload"]["verdict"], "PASS")
        request["subjects"]["right"] = versions["side"]["record_id"]
        failed = self.check("run", write=request)["data"]["record"]
        self.assertEqual(failed["payload"]["verdict"], "FAIL")
        self.assertNotEqual(passed["record_id"], failed["record_id"])
        request["contract_id"] = revised
        self.assertEqual(
            self.check("run", write=request)["data"]["record"]["payload"][
                "contract_id"
            ],
            revised,
        )
        del request["subjects"]["right"]
        before = self.application_state()
        refused = self.check("run", write=request, expected=2)
        self.assertEqual(refused["error"]["code"], "CHECK_SUBJECT_MISMATCH")
        self.assertEqual(self.application_state(), before)

    def test_author_cannot_submit_a_verdict_or_relabel_an_existing_result_as_evidence(
        self,
    ):
        contract = dict(
            kind="NATIVE_CHECK_CONTRACT_V1",
            revision="1",
            subjects=["data"],
            predicate=dict(kind="VALUE_TAG", subject="data", tag="int"),
        )
        for mutation in ("verdict", "primitive", "late-predicate", "unknown-subject"):
            malformed = copy.deepcopy(contract)
            if mutation == "verdict":
                malformed["verdict"] = "PASS"
            elif mutation == "primitive":
                malformed = 1
            elif mutation == "late-predicate":
                malformed["predicate"]["unknown"] = True
            else:
                malformed["predicate"]["subject"] = "undeclared"
            with self.subTest(mutation=mutation):
                self.check("seal", write=malformed, expected=2)

    def test_unsupported_real_managed_file_records_error_without_false_pass(self):
        versions = self.versions(file_output=True)
        contract = self.declare(dict(kind="VALUE_TAG", subject="data", tag="int"))
        errored = self.check(
            "run",
            write=dict(
                contract_id=contract, subjects={"data": versions["data"]["record_id"]}
            ),
        )["data"]["record"]
        self.assertEqual(errored["payload"]["verdict"], "ERROR")
        self.assertEqual(
            self.check("inspect", errored["record_id"])["data"]["record"], errored
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM accepted_events").fetchone()[
                    0
                ],
                1,
            )

    def test_consistently_resealed_forged_pass_reaches_native_verdict_rederivation(
        self,
    ):
        versions = self.versions()
        contract = self.declare(
            dict(
                kind="VALUE_EQUALS",
                subject="data",
                expected={"tag": "int", "decimal": "99"},
            )
        )
        failed = self.check(
            "run",
            write=dict(
                contract_id=contract, subjects={"data": versions["data"]["record_id"]}
            ),
        )["data"]
        old_id = failed["record"]["record_id"]
        forged = copy.deepcopy(failed["record"])
        forged["payload"]["verdict"] = "PASS"
        forged["record_id"] = content_id("check", forged["payload"])
        self.validator.validate(forged)
        new_id = forged["record_id"]
        receipt = copy.deepcopy(failed["receipt"])
        receipt["record_id"] = new_id

        def encoded(value):
            raw = json.dumps(
                value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ).encode()
            return raw, "sha256:" + hashlib.sha256(raw).hexdigest()

        payload_raw, payload_digest = encoded(forged["payload"])
        receipt_raw, receipt_digest = encoded(receipt)
        record_raw, record_digest = encoded(forged)
        _, request_digest = encoded(
            dict(
                operation="register_native_check_evidence",
                record_id=new_id,
                profile_id=forged["payload"]["context"]["profile_id"],
            )
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE records SET record_id=?,canonical_body=?,body_digest=? WHERE record_id=?",
                (new_id, payload_raw, payload_digest, old_id),
            )
            connection.execute(
                "UPDATE facts SET entity_id=?,canonical_body=?,body_digest=? WHERE sequence=?",
                (
                    new_id,
                    receipt_raw,
                    receipt_digest,
                    int(receipt["committed_sequence"]),
                ),
            )
            connection.execute(
                "UPDATE intents SET request_digest=?,receipt_body=?,receipt_digest=? WHERE intent_id=?",
                (request_digest, receipt_raw, receipt_digest, receipt["intent_id"]),
            )
            connection.execute(
                "UPDATE read_projection_versions SET entity_key=?,body=?,body_digest=? WHERE entity_key=?",
                (new_id, record_raw, record_digest, old_id),
            )
        before = self.application_state()
        refused = self.check("inspect", new_id, expected=10)
        self.assertEqual(refused["error"]["code"], "CORRUPT_STORE")
        self.assertEqual(self.application_state(), before)

    def test_v2_integer_sum_checks_actual_named_versions_without_extending_v1_grammar(
        self,
    ):
        versions = self.versions()
        predicate = dict(
            kind="INTEGER_SUM_AT_MOST", left="left", right="right", maximum="53"
        )
        old = dict(
            kind="NATIVE_CHECK_CONTRACT_V1",
            revision="1",
            subjects=["left", "right"],
            predicate=predicate,
        )
        refused = self.check("seal", write=old, expected=3)
        self.assertEqual(refused["error"]["code"], "UNSUPPORTED_CHECK_CONTRACT")
        contract = self.declare(
            predicate, subjects=("left", "right"), kind="NATIVE_CHECK_CONTRACT_V2"
        )
        request = dict(
            contract_id=contract,
            subjects={
                "left": versions["data"]["record_id"],
                "right": versions["side"]["record_id"],
            },
        )
        passed = self.check("run", write=request)["data"]["record"]
        self.assertEqual(passed["payload"]["verdict"], "PASS")
        predicate["maximum"] = "52"
        contract = self.declare(
            predicate, subjects=("left", "right"), kind="NATIVE_CHECK_CONTRACT_V2"
        )
        request["contract_id"] = contract
        failed = self.check("run", write=request)["data"]["record"]
        self.assertEqual(failed["payload"]["verdict"], "FAIL")
        self.assertEqual(
            self.check("inspect", failed["record_id"])["data"]["record"], failed
        )
