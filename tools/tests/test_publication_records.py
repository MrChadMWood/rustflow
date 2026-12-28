"""Independent publication wire vectors and actual passive native reader gates."""

import copy
import json
import unittest

from jsonschema import Draft202012Validator
import test_identity_cli as identity
from test_environment_store import content_id
from wall_clock_profile import wall_clock_incidental


# Record oracles, not elapsed time: NativeIdentity's raised profile.
@wall_clock_incidental
class PublicationRecords(unittest.TestCase):
    setUpClass = classmethod(identity.NativeIdentity.setUpClass.__func__)
    setUp = identity.NativeIdentity.setUp
    call = identity.NativeIdentity.call

    def records(self):
        vector = json.loads(
            (identity.ROOT / "contracts/candidate_map/vectors-v1.json").read_text()
        )
        leaf = dict(
            kind="LEAF_V1",
            binding=dict(coordinate=vector["coordinate"], **vector["binding_ids"]),
        )
        singleton = dict(
            format=vector["format"], node_id=vector["leaf_id"], entry_count="1"
        )
        empty = dict(format=vector["format"], node_id=None, entry_count="0")
        values = [
            ("asset_coordinate", vector["coordinate"], vector["coordinate_id"]),
            ("publication_node", leaf, vector["leaf_id"]),
            ("publication_root", singleton, vector["singleton_root_id"]),
            ("publication_root", empty, vector["empty_root_id"]),
        ]
        return [
            dict(
                schema_version=1,
                record_type=domain,
                record_id=record_id,
                payload=payload,
            )
            for domain, payload, record_id in values
        ]

    def test_independent_goldens_match_native_inspection_and_self_contained_schema(
        self,
    ):
        schema = json.loads((identity.ROOT / "schemas/records.schema.json").read_text())
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema)
        for record in self.records():
            with self.subTest(record=record["record_id"]):
                self.assertEqual(
                    content_id(record["record_type"], record["payload"]),
                    record["record_id"],
                )
                validator.validate(record)
                result = self.call("inspect", b"lf/1\n" + json.dumps(record).encode())
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(json.loads(result.stdout), record)

    def test_rehashed_missing_null_unknown_padding_and_count_candidates_refuse(self):
        coordinate, leaf, singleton, empty = self.records()
        malformed = []
        missing = copy.deepcopy(coordinate)
        del missing["payload"]["partition"]
        malformed.append(missing)
        missing = copy.deepcopy(empty)
        del missing["payload"]["node_id"]
        malformed.append(missing)
        wrong = copy.deepcopy(singleton)
        wrong["payload"]["entry_count"] = "0"
        malformed.append(wrong)
        unknown = copy.deepcopy(leaf)
        unknown["payload"]["acceptance_authorized"] = True
        malformed.append(unknown)
        malformed.append(
            dict(
                schema_version=1,
                record_type="publication_node",
                record_id="",
                payload=dict(
                    kind="BRANCH_V1",
                    bit=1,
                    prefix_hex="01",
                    zero=leaf["record_id"],
                    one="publication_node:sha256:" + "5" * 64,
                    entries="2",
                ),
            )
        )
        for record in malformed:
            record["record_id"] = content_id(record["record_type"], record["payload"])
            with self.subTest(payload=record["payload"]):
                result = self.call("inspect", b"lf/1\n" + json.dumps(record).encode())
                self.assertNotEqual(result.returncode, 0, result.stdout)
                if record["payload"].get("prefix_hex") == "01":
                    self.assertIn(b"INVALID_RADIX_PREFIX", result.stderr)

    def test_independent_multilevel_branch_vectors_agree_with_native_and_schema(self):
        vectors = json.loads(
            (
                identity.ROOT / "contracts/candidate_map/branch-vectors-v1.json"
            ).read_text()
        )
        records = []
        for binding, record_id in zip(
            vectors["bindings"], vectors["leaf_ids"], strict=True
        ):
            records.append(
                dict(
                    schema_version=1,
                    record_type="publication_node",
                    record_id=record_id,
                    payload=dict(kind="LEAF_V1", binding=binding),
                )
            )
        records += vectors["branches"] + [vectors["root"]]
        schema = json.loads((identity.ROOT / "schemas/records.schema.json").read_text())
        validator = Draft202012Validator(schema)
        for record in records:
            with self.subTest(record=record["record_id"]):
                self.assertEqual(
                    content_id(record["record_type"], record["payload"]),
                    record["record_id"],
                )
                validator.validate(record)
                result = self.call("inspect", b"lf/1\n" + json.dumps(record).encode())
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(json.loads(result.stdout), record)

    def test_coordinate_bound_policy_is_a_declaration_not_a_self_activation_grant(self):
        coordinate = self.records()[0]["payload"]
        coordinate_id = content_id("asset_coordinate", coordinate)
        payload = dict(
            kind="NATIVE_PUBLICATION_POLICY_V2",
            revision="1",
            mode="NATIVE_JSON_RESULTS_V1",
            members=[
                dict(
                    coordinate=coordinate,
                    producer_rule=dict(mode="AUTHORIZED_NATIVE_SOURCE_RUNS"),
                )
            ],
            requirements=[
                dict(
                    name="quality",
                    contract_id="contract:sha256:" + "4" * 64,
                    applies_to=[coordinate_id],
                    subjects={"data": coordinate_id},
                )
            ],
            release_groups=[dict(name="one", members=[coordinate_id])],
        )
        record = dict(
            schema_version=1,
            record_type="policy",
            record_id=content_id("policy", payload),
            payload=payload,
        )
        schema = json.loads((identity.ROOT / "schemas/records.schema.json").read_text())
        Draft202012Validator(schema).validate(record)
        result = self.call("inspect", b"lf/1\n" + json.dumps(record).encode())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout), record)
        forbidden = copy.deepcopy(record)
        forbidden["payload"]["activated"] = True
        forbidden["record_id"] = content_id("policy", forbidden["payload"])
        self.assertFalse(Draft202012Validator(schema).is_valid(forbidden))
        self.assertNotEqual(
            self.call("inspect", b"lf/1\n" + json.dumps(forbidden).encode()).returncode,
            0,
        )
