"""Accepted native sparse partition coverage, not freshness or preview authority."""

import json
import os
from pathlib import Path
import unittest
from store_fixtures import database
from reader_fixtures import owned_reader

import test_asset_authoring as authoring
import test_time_axes as axes
import test_publication_journey as publication
from test_environment_store import content_id

ROOT = axes.ROOT


class PartitionCompleteness(unittest.TestCase):
    setUpClass = classmethod(authoring.AssetAuthoring.setUpClass.__func__)
    asset = axes.TimeAxes.asset
    seal = axes.TimeAxes.seal
    register = axes.TimeAxes.register
    call = authoring.AssetAuthoring.call
    capture = authoring.AssetAuthoring.capture
    native = publication.PublicationJourney.native
    application_state = axes.TimeAxes.application_state

    def setUp(self):
        if (
            self._testMethodName
            == "test_new_membership_invalidates_old_accepted_completeness_without_rewriting_history"
        ):
            # Positive historical-coverage workload, not a 100k refusal oracle.
            self.profile = getattr(
                self,
                "profile",
                ROOT / "profiles/candidates/prepared-python-linux-dx008.json",
            )
        axes.TimeAxes.setUp(self)
        self.counter = 500
        self.scope = dict(name=["local"], account_scope="local", resource_scope="local")
        self.selected = None

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = authoring.AssetAuthoring.argv(
            self, operation, intent, trust, interpreter
        )
        if operation == "run" and self.selected is not None:
            args += [
                "--partition-space",
                self.selected[0],
                "--partition-index",
                str(self.selected[1]),
            ]
        return args

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_COMPLETENESS_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Completeness evidence path")
            with path.open("x") as stream:
                json.dump(dict(observations=cls.observations), stream, indent=2)
                stream.write("\n")

    def space(self, names, previous=None):
        revision = self.register(
            self.seal(
                "partition_membership",
                dict(
                    axis="tenant",
                    value_type="TEXT",
                    previous_revision_id=previous,
                    active_values=[
                        dict(tag="text", value=name) for name in sorted(names)
                    ],
                    retired_values=[],
                ),
            )
        )
        space = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["tenant"],
                    axis_definitions=dict(
                        tenant=dict(kind="DYNAMIC", membership_revision_id=revision)
                    ),
                    members=[
                        dict(tenant=dict(tag="text", value=name))
                        for name in sorted(names)
                    ],
                ),
            )
        )
        return revision, space

    def produce(self, space, names, base):
        self.source.write_text(
            "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['covered']))\ndef produce(): return 42\n"
        )
        values = []
        for index, _ in enumerate(names):
            self.selected = (space, index)
            intent = "command:r128:" + f"{base + index:032x}"
            result = self.call(intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            values.append(
                self.capture("covered", base + 100 + index, source_intent=intent)
            )
        return values

    def quality(self):
        contract = self.native(
            "check",
            "seal",
            write=dict(
                kind="NATIVE_CHECK_CONTRACT_V1",
                revision="1",
                subjects=["data"],
                predicate=dict(
                    kind="VALUE_EQUALS",
                    subject="data",
                    expected=dict(tag="int", decimal="42"),
                ),
            ),
        )["data"]
        self.native("check", "register", write=contract)
        return contract["record_id"]

    def policy(self, materializations, contract, revision="1"):
        coordinates = [
            dict(
                asset_key_id=value["payload"]["asset_key_id"],
                scope=value["payload"]["scope"],
                partition=value["payload"]["partition"],
            )
            for value in materializations
        ]
        ids = [content_id("asset_coordinate", coordinate) for coordinate in coordinates]
        members = [
            dict(
                coordinate=coordinate,
                producer_rule=dict(mode="AUTHORIZED_NATIVE_SOURCE_RUNS"),
            )
            for coordinate in coordinates
        ]
        members.sort(
            key=lambda item: content_id("asset_coordinate", item["coordinate"])
        )
        requirements = [
            dict(
                name=f"quality{index}",
                contract_id=contract,
                applies_to=[id],
                subjects=dict(data=id),
            )
            for index, id in enumerate(ids)
        ]
        return dict(
            kind="NATIVE_PUBLICATION_POLICY_V2",
            revision=revision,
            mode="NATIVE_JSON_RESULTS_V1",
            members=members,
            requirements=requirements,
            release_groups=[],
        ), ids

    def accept(self, materializations, policy, removals=()):
        parent = self.native("asset", "published")["data"]["head_acceptance"]
        activation = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=parent, policy=policy),
        )["data"]
        prepared = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=activation["event_id"],
                materializations=[value["record_id"] for value in materializations],
                removals=list(removals),
            ),
        )["data"]
        accepted = self.native("asset", "accept", prepared["candidate_id"])["data"]
        return prepared, accepted

    def test_partitioned_publication_requires_exact_membership_and_full_policy_coverage(
        self,
    ):
        _, space = self.space(["a", "b"])
        materializations = self.produce(space, ["a", "b"], 43000)
        contract = self.quality()
        policy, _ = self.policy(materializations, contract)
        prepared, accepted = self.accept(materializations, policy)
        published = self.native("asset", "published")["data"]
        self.assertEqual(published["head_acceptance"], accepted["event_id"])
        self.assertEqual(len(published["bindings"]), 2)
        self.assertTrue(
            all(
                value["coordinate"]["partition"]["space_revision_id"] == space
                for value in published["bindings"]
            )
        )
        self.observations.append(
            dict(
                case=self.id(),
                scope="ACTUAL_PARTITION_PUBLICATION",
                space=space,
                prepared=prepared,
                accepted=accepted,
                published=published,
            )
        )

    def test_new_membership_invalidates_old_accepted_completeness_without_rewriting_history(
        self,
    ):
        revision, old_space = self.space(["a", "b"])
        old_materializations = self.produce(old_space, ["a", "b"], 43100)
        contract = self.quality()
        old_policy, old_coordinates = self.policy(old_materializations, contract)
        _, old_acceptance = self.accept(old_materializations, old_policy)
        request = dict(
            expected_space_revision_id=old_space,
            asset_key_id=old_materializations[0]["payload"]["asset_key_id"],
            scope=self.scope,
            acceptance_event_id=old_acceptance["event_id"],
        )
        before = self.application_state()
        first = self.asset("completeness", write=request)["data"]
        self.assertEqual(first["status"], "COMPLETE")
        self.assertEqual(first["expected_count"], 2)
        self.assertEqual(first["missing_member_indices"], [])
        self.assertEqual(self.application_state(), before)
        _, new_space = self.space(["a", "b", "c"], revision)
        new_request = dict(request, expected_space_revision_id=new_space)
        stale = self.asset("completeness", write=new_request)["data"]
        self.assertEqual(stale["status"], "INCOMPLETE")
        self.assertEqual(stale["missing_member_indices"], [0, 1, 2])
        self.assertEqual(len(stale["other_revision_bindings"]), 2)
        new_materializations = self.produce(new_space, ["a", "b", "c"], 43300)
        self.assertEqual(
            len(
                {
                    value["payload"]["result_id"]
                    for value in old_materializations + new_materializations
                }
            ),
            1,
        )
        # Completed/captured new work does not alter the exact accepted evidence.
        captured_only = self.asset("completeness", write=new_request)["data"]
        self.assertEqual(captured_only["assessment_id"], stale["assessment_id"])
        self.assertEqual(captured_only["status"], "INCOMPLETE")
        new_policy, _ = self.policy(new_materializations, contract, revision="2")
        prepared, new_acceptance = self.accept(
            new_materializations, new_policy, removals=old_coordinates
        )
        final_request = dict(
            new_request, acceptance_event_id=new_acceptance["event_id"]
        )
        complete = self.asset("completeness", write=final_request)["data"]
        self.assertEqual(complete["status"], "COMPLETE")
        self.assertEqual(complete["expected_count"], 3)
        self.assertEqual(complete["missing_member_indices"], [])
        self.source.unlink()
        historical = self.asset("completeness", write=request)["data"]
        self.assertEqual(historical["assessment_id"], first["assessment_id"])
        self.assertEqual(historical["status"], "COMPLETE")
        self.assertEqual(historical["covered"], first["covered"])
        self.observations.append(
            dict(
                case=self.id(),
                scope="NATIVE_STALE_EXPECTED_MEMBERSHIP_COVERAGE",
                first=first,
                stale=stale,
                captured_only=captured_only,
                prepared=prepared,
                complete=complete,
                historical=historical,
            )
        )

    def test_only_exact_data_acceptance_supplies_coverage_and_scope_isolation(self):
        _, space = self.space(["a"])
        materializations = self.produce(space, ["a"], 43600)
        contract = self.quality()
        genesis = self.native("asset", "published")["data"]["head_acceptance"]
        request = dict(
            expected_space_revision_id=space,
            asset_key_id=materializations[0]["payload"]["asset_key_id"],
            scope=self.scope,
            acceptance_event_id=genesis,
        )
        initial = self.asset("completeness", write=request)["data"]
        self.assertEqual(initial["status"], "INCOMPLETE")
        checked = self.native(
            "check",
            "run",
            write=dict(
                contract_id=contract,
                subjects=dict(data=materializations[0]["record_id"]),
            ),
        )
        self.assertEqual(checked["data"]["record"]["payload"]["verdict"], "PASS")
        self.assertEqual(
            self.asset("completeness", write=request)["data"]["assessment_id"],
            initial["assessment_id"],
        )
        policy, _ = self.policy(materializations, contract)
        activation = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=genesis, policy=policy),
        )["data"]
        refused = self.asset(
            "completeness",
            write=dict(request, acceptance_event_id=activation["event_id"]),
            expected=2,
        )
        self.assertEqual(
            refused["error"]["code"], "DATA_PUBLICATION_ACCEPTANCE_REQUIRED"
        )
        prepared = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=activation["event_id"],
                materializations=[materializations[0]["record_id"]],
                removals=[],
            ),
        )["data"]
        self.assertEqual(
            self.asset("completeness", write=request)["data"]["status"], "INCOMPLETE"
        )
        malformed = self.asset(
            "completeness",
            write=dict(request, acceptance_event_id=prepared["candidate_id"]),
            expected=2,
        )
        self.assertEqual(malformed["error"]["code"], "INVALID_PUBLICATION_EVENT")
        unknown = self.asset(
            "completeness",
            write=dict(request, acceptance_event_id="acceptance:r128:" + "f" * 32),
            expected=2,
        )
        self.assertEqual(unknown["error"]["code"], "PUBLICATION_ACCEPTANCE_NOT_FOUND")
        accepted = self.native("asset", "accept", prepared["candidate_id"])["data"]
        data_request = dict(request, acceptance_event_id=accepted["event_id"])
        covered = self.asset("completeness", write=data_request)["data"]
        self.assertEqual(covered["status"], "COMPLETE")
        escaped_scope = dict(
            name=['lo"cal', "café"], account_scope="local", resource_scope="local"
        )
        isolated = self.asset(
            "completeness", write=dict(data_request, scope=escaped_scope)
        )["data"]
        self.assertEqual(isolated["status"], "INCOMPLETE")
        identity = {
            key: isolated[key]
            for key in (
                "kind",
                "workspace_id",
                "incarnation",
                "expected_space_revision_id",
                "asset_key_id",
                "scope",
                "acceptance_event_id",
                "publication_root_id",
            )
        }
        self.assertEqual(isolated["assessment_id"], content_id("fingerprint", identity))
        self.observations.append(
            dict(
                case=self.id(),
                scope="ACCEPTANCE_NOT_CANDIDATE_OR_CHECK_AUTHORITY",
                initial=initial,
                prepared=prepared,
                covered=covered,
                isolated=isolated,
                policy_activation_refused=refused,
            )
        )

    def test_partition_policy_refusals_preserve_full_members_checks_and_producers(self):
        revision, space = self.space(["a", "b"])
        materializations = self.produce(space, ["a", "b"], 43800)
        contract = self.quality()
        policy, _ = self.policy(materializations, contract)
        parent = self.native("asset", "published")["data"]["head_acceptance"]
        import copy

        invalid = copy.deepcopy(policy)
        invalid["members"][0]["coordinate"]["partition"]["values"]["tenant"] = dict(
            tag="text", value="not-registered"
        )
        invalid["members"].sort(
            key=lambda item: content_id("asset_coordinate", item["coordinate"])
        )
        # Rebuild only the role-coordinate IDs so malformed policy ordering or
        # unrelated requirement references cannot mask the membership guard.
        coordinates = [
            content_id("asset_coordinate", item["coordinate"])
            for item in invalid["members"]
        ]
        invalid["requirements"] = [
            dict(
                name=f"quality{index}",
                contract_id=contract,
                applies_to=[id],
                subjects=dict(data=id),
            )
            for index, id in enumerate(coordinates)
        ]
        refused = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=parent, policy=invalid),
            expected=2,
        )
        self.assertEqual(refused["error"]["code"], "PARTITION_NOT_IN_SPACE")
        retired = self.register(
            self.seal(
                "partition_membership",
                dict(
                    axis="tenant",
                    value_type="TEXT",
                    previous_revision_id=revision,
                    active_values=[dict(tag="text", value="a")],
                    retired_values=[dict(tag="text", value="b")],
                ),
            )
        )
        retired_space = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["tenant"],
                    axis_definitions=dict(
                        tenant=dict(kind="DYNAMIC", membership_revision_id=retired)
                    ),
                    members=[dict(tenant=dict(tag="text", value="a"))],
                ),
            )
        )
        retired_policy = copy.deepcopy(policy)
        for member in retired_policy["members"]:
            member["coordinate"]["partition"]["space_revision_id"] = retired_space
        retired_policy["members"].sort(
            key=lambda item: content_id("asset_coordinate", item["coordinate"])
        )
        retired_ids = [
            content_id("asset_coordinate", item["coordinate"])
            for item in retired_policy["members"]
        ]
        retired_policy["requirements"] = [
            dict(
                name=f"quality{index}",
                contract_id=contract,
                applies_to=[id],
                subjects=dict(data=id),
            )
            for index, id in enumerate(retired_ids)
        ]
        refused = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=parent, policy=retired_policy),
            expected=2,
        )
        self.assertEqual(refused["error"]["code"], "PARTITION_NOT_IN_SPACE")
        wrong_subject = copy.deepcopy(policy)
        wrong_subject["requirements"][0]["subjects"] = {
            "wrong_role": next(
                iter(wrong_subject["requirements"][0]["subjects"].values())
            )
        }
        refused = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=parent, policy=wrong_subject),
            expected=2,
        )
        self.assertEqual(refused["error"]["code"], "CHECK_SUBJECT_MISMATCH")
        wrong_producer = copy.deepcopy(policy)
        wrong_producer["members"][0]["producer_rule"] = dict(
            mode="EXACT_PRODUCER_BINDINGS",
            allowed_producers=[
                dict(
                    asset_definition_id="asset_definition:sha256:" + "f" * 64,
                    producer_binding_id=materializations[0]["payload"][
                        "producer_binding_id"
                    ],
                )
            ],
        )
        refused = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=parent, policy=wrong_producer),
            expected=2,
        )
        self.assertEqual(
            refused["error"]["code"], "PUBLICATION_PRODUCER_NOT_AUTHORIZED"
        )
        activation = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=parent, policy=policy),
        )["data"]
        refused = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=activation["event_id"],
                materializations=[materializations[0]["record_id"]],
                removals=[],
            ),
            expected=2,
        )
        self.assertEqual(refused["error"]["code"], "MISSING_PUBLICATION_MEMBER")
        self.assertEqual(
            self.native("asset", "published")["data"]["head_acceptance"],
            activation["event_id"],
        )
        prepared = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=activation["event_id"],
                materializations=[item["record_id"] for item in materializations],
                removals=[],
            ),
        )["data"]
        accepted = self.native("asset", "accept", prepared["candidate_id"])["data"]
        self.observations.append(
            dict(
                case=self.id(),
                scope="PARTITION_PUBLICATION_NATIVE_NEGATIVES",
                accepted=accepted,
            )
        )

    def test_empty_expected_membership_and_unpartitioned_evidence_are_distinct(self):
        _, space = self.space(["a"])
        _, empty = self.space([])
        self.source.write_text(
            "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['covered']))\ndef produce(): return 42\n"
        )
        intent = "command:r128:" + f"{44100:032x}"
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        materialization = self.capture("covered", 44101, source_intent=intent)
        contract = self.quality()
        policy, _ = self.policy([materialization], contract)
        _, accepted = self.accept([materialization], policy)
        request = dict(
            expected_space_revision_id=space,
            asset_key_id=materialization["payload"]["asset_key_id"],
            scope=self.scope,
            acceptance_event_id=accepted["event_id"],
        )
        before = self.application_state()
        unpartitioned = self.asset("completeness", write=request)["data"]
        self.assertEqual(unpartitioned["status"], "INCOMPLETE")
        self.assertEqual(unpartitioned["unpartitioned_binding_count"], 1)
        self.assertEqual(unpartitioned["missing_member_indices"], [0])
        empty_request = dict(request, expected_space_revision_id=empty)
        assessment = self.asset("completeness", write=empty_request)["data"]
        self.assertEqual(assessment["status"], "COMPLETE")
        self.assertEqual(assessment["reason"], "EMPTY_EXPECTED_MEMBERSHIP")
        self.assertEqual(assessment["expected_count"], 0)
        self.assertEqual(assessment["native_checks"], "NOT_RUN")
        unknown = self.asset(
            "completeness",
            write=dict(
                empty_request, acceptance_event_id="acceptance:r128:" + "f" * 32
            ),
            expected=2,
        )
        self.assertEqual(unknown["error"]["code"], "PUBLICATION_ACCEPTANCE_NOT_FOUND")
        self.assertEqual(self.application_state(), before)
        self.observations.append(
            dict(
                case=self.id(),
                scope="EMPTY_EXPECTATION_NOT_EMPTY_DATA_OR_UNPARTITIONED_COVERAGE",
                unpartitioned=unpartitioned,
                empty=assessment,
                unknown=unknown,
            )
        )

    def test_broken_accepted_evidence_is_corruption_not_missing_coverage(self):
        outcomes = []
        for damage in ("acceptance", "map", "materialization", "result"):
            if outcomes:
                self.setUp()
            _, space = self.space(["a"])
            materializations = self.produce(space, ["a"], 44200)
            contract = self.quality()
            policy, _ = self.policy(materializations, contract)
            _, accepted = self.accept(materializations, policy)
            request = dict(
                expected_space_revision_id=space,
                asset_key_id=materializations[0]["payload"]["asset_key_id"],
                scope=self.scope,
                acceptance_event_id=accepted["event_id"],
            )
            self.assertEqual(
                self.asset("completeness", write=request)["data"]["status"], "COMPLETE"
            )
            root = self.native("asset", "published")["data"]["root"]
            subject = {
                "acceptance": accepted["event_id"],
                "map": root["payload"]["node_id"],
                "materialization": materializations[0]["record_id"],
                "result": materializations[0]["payload"]["result_id"],
            }[damage]
            with database(self.workspace / "metadata.sqlite") as connection:
                connection.execute(
                    "UPDATE records SET body_digest=? WHERE record_id=?",
                    ("sha256:" + "0" * 64, subject),
                )
            before = self.application_state()
            corrupt = self.asset("completeness", write=request, expected=10)
            self.assertEqual(corrupt["error"]["code"], "CORRUPT_STORE")
            self.assertEqual(self.application_state(), before)
            outcomes.append(dict(damage=damage, subject=subject, response=corrupt))
        self.observations.append(
            dict(
                case=self.id(),
                scope="ACCEPTED_COVERAGE_CORRUPTION_NOT_ABSENCE",
                outcomes=outcomes,
            )
        )

    def test_partition_publication_two_has_exact_required_contract_boundary(self):
        previous = owned_reader(
            self,
            "qualification/progress/LF-T011/typed-membership-development-v1/receipt.json",
            "publication-one-reader",
        )
        workspace = self.root / "publication-one-workspace"
        import subprocess

        initialized = subprocess.run(
            [
                str(previous),
                "init",
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "e" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        old = json.loads((workspace / "format.json").read_bytes()[5:])
        new = json.loads((self.workspace / "format.json").read_bytes()[5:])
        before = json.loads(json.dumps(old["record_contracts"]))
        after = json.loads(json.dumps(new["record_contracts"]))
        self.assertEqual(before["required_contracts"].pop("publication"), 1)
        self.assertEqual(after["required_contracts"].pop("publication"), 2)
        # This retained publication-one reader also predates mapped invocation.
        # Assert that separate adopted transition, rather than relabeling its
        # historical header or ignoring unrelated required-contract differences.
        self.assertEqual(before["required_contracts"].pop("partition-invocation"), 2)
        self.assertEqual(after["required_contracts"].pop("partition-invocation"), 3)
        self.assertNotIn("partition-window-inputs", before["required_contracts"])
        self.assertEqual(after["required_contracts"].pop("partition-window-inputs"), 1)
        self.assertEqual(before["required_contracts"].pop("partition-time"), 1)
        self.assertEqual(after["required_contracts"].pop("partition-time"), 2)
        self.assertNotIn("partition-predecessors", before["required_contracts"])
        self.assertEqual(after["required_contracts"].pop("partition-predecessors"), 1)
        self.assertNotIn("workflow-members", before["required_contracts"])
        self.assertEqual(after["required_contracts"].pop("workflow-members"), 1)
        # A named additive cancellation capability, not a publication rewrite.
        # Its separate legacy-write refusal and actual reader fence are tested.
        self.assertNotIn("workflow-unstarted-cancel", before["required_contracts"])
        self.assertEqual(after["required_contracts"].pop("workflow-unstarted-cancel"), 1)
        self.assertNotIn("workflow-cancel-outcome", before["required_contracts"])
        self.assertEqual(after["required_contracts"].pop("workflow-cancel-outcome"), 1)
        for name in ("keyed-discovery", "workflow-keyed-expansion-seal"):
            self.assertNotIn(name, before["required_contracts"])
            self.assertEqual(after["required_contracts"].pop(name), 1)
        self.assertEqual(before, after)
        for field in ("schema_version", "schema_digest", "ddl_source_digest"):
            self.assertEqual(old[field], new[field])
        key = self.register(
            self.seal("asset_key", dict(namespace="compat", path=["key"]))
        )
        for executable, target in ((self.flow, workspace), (previous, self.workspace)):
            files = {
                path.name: path.read_bytes()
                for path in target.iterdir()
                if path.is_file()
            }
            refused = subprocess.run(
                [
                    str(executable),
                    "asset",
                    "inspect",
                    key,
                    "--workspace",
                    str(target),
                    "--profile",
                    str(self.profile),
                    "--candidate-profile",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(
                json.loads(refused.stdout)["error"]["code"],
                "UNSUPPORTED_STORE_CONTRACT",
            )
            self.assertEqual(
                {
                    path.name: path.read_bytes()
                    for path in target.iterdir()
                    if path.is_file()
                },
                files,
            )
        self.observations.append(
            dict(
                case=self.id(),
                scope="EXACT_PARTITION_PUBLICATION_TWO_SUCCESSOR",
                old=old,
                new=new,
            )
        )


if __name__ == "__main__":
    unittest.main()
