"""Native exact-binding alias authoring through ordinary registry receipts."""

import json
import os
from pathlib import Path
import subprocess
import unittest

import test_virtual_resolution as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# These cases prove alias receipts, replay, collision and refusal, not elapsed
# time, so each workspace binds the candidate with only its wall-clock
# lifetimes raised (wall_clock_profile.py); the example driver gets the same one.
@wall_clock_incidental
class AliasDeclaration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.VirtualResolution.setUpClass.__func__(cls)
        root = fixture.fixture.fixture.ROOT
        built = subprocess.run(
            [
                "cargo",
                "build",
                "--locked",
                "--offline",
                "-p",
                "flow-store",
                "--example",
                "alias_prefix",
            ],
            cwd=root,
            env=dict(os.environ),
            capture_output=True,
            text=True,
        )
        if built.returncode:
            raise AssertionError(built.stderr)
        cls.prefix_driver = (
            root
            / os.environ.get("CARGO_TARGET_DIR", "target")
            / "debug/examples/alias_prefix"
        )

    setUp = fixture.VirtualResolution.setUp
    argv = fixture.VirtualResolution.argv
    call = fixture.VirtualResolution.call
    capture = fixture.VirtualResolution.capture
    run_asset = fixture.VirtualResolution.run_asset
    resolve = fixture.VirtualResolution.resolve
    register = fixture.VirtualResolution.register
    definition = fixture.VirtualResolution.definition
    asset_record = fixture.VirtualResolution.asset_record
    scope = fixture.VirtualResolution.scope

    def alias(self, key, target, number, error=None):
        return self.alias_request(
            dict(key=key, target_binding_id=target), number, error
        )

    def alias_request(self, payload, number, error=None, *, action="alias"):
        request = self.root / "alias-request.json"
        request.write_text(json.dumps(payload))
        argv = [
            str(self.flow),
            "asset",
            action,
            str(request),
            "--workspace",
            str(self.workspace),
            "--profile",
            str(getattr(self, "profile", fixture.fixture.fixture.PROFILE)),
            "--candidate-profile",
            "--intent",
            "command:r128:" + f"{number:032x}",
            "--json",
        ]
        response = subprocess.run(argv, capture_output=True, text=True)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=response.returncode,
                stdout=response.stdout,
                stderr=response.stderr,
            )
        )
        result = json.loads(response.stdout)
        if error:
            self.assertEqual(
                result["error"]["code"], error, response.stdout + response.stderr
            )
            return result
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        return result["data"]

    def counts(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            return {
                table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in (
                    "records",
                    "intents",
                    "source_commands",
                    "workflows",
                    "task_completions",
                    "accepted_events",
                )
            }

    def test_composed_alias_authoring_replay_collision_correction_and_continued_use(
        self,
    ):
        original = self.run_asset(7, 4500)
        target = original["payload"]["asset_binding_id"]
        key = dict(namespace="demo", path=["friendly"])
        declared = self.alias(key, target, 4510)
        self.assertEqual(
            declared["receipt"]["intent_id"], "command:r128:" + f"{4510:032x}"
        )
        self.assertEqual(declared["materialization"], "NOT_CREATED")
        binding = declared["record"]["record_id"]
        self.assertEqual(
            self.resolve(binding)["terminal"]["asset_binding"]["record_id"], target
        )
        before = self.counts()
        self.assertEqual(self.alias(key, target, 4510), declared)
        self.assertEqual(self.counts(), before)
        updated = self.run_asset(9, 4520)
        self.assertNotEqual(updated["payload"]["asset_binding_id"], target)
        before = self.counts()
        self.alias(
            key, updated["payload"]["asset_binding_id"], 4510, error="INTENT_COLLISION"
        )
        self.assertEqual(self.counts(), before)
        corrected_key = dict(namespace="demo", path=["corrected"])
        self.alias(
            corrected_key,
            "asset_binding:sha256:" + "f" * 64,
            4530,
            error="ASSET_RECORD_NOT_FOUND",
        )
        self.assertEqual(self.counts(), before)
        corrected = self.alias(
            corrected_key, updated["payload"]["asset_binding_id"], 4531
        )
        self.assertEqual(
            self.resolve(corrected["record"]["record_id"])["terminal"]["asset_binding"][
                "record_id"
            ],
            updated["payload"]["asset_binding_id"],
        )
        self.source.unlink()
        self.assertEqual(self.alias(key, target, 4510), declared)
        self.assertEqual(
            self.resolve(binding)["terminal"]["asset_binding"]["record_id"], target
        )
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        following = self.call(intent="command:r128:" + f"{4540:032x}")
        self.assertEqual(following.returncode, 0, following.stdout + following.stderr)
        after = self.counts()
        self.assertEqual(after["task_completions"], 3)
        self.assertEqual(after["accepted_events"], 1)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.observations.append(dict(case=self.id(), native_counts=after))

    def prefix(self, key, target, number, count):
        request = self.root / "prefix-request.json"
        request.write_text(json.dumps(dict(key=key, target_binding_id=target)))
        argv = [
            str(self.prefix_driver),
            str(self.workspace),
            str(getattr(self, "profile", fixture.fixture.fixture.PROFILE)),
            str(request),
            "command:r128:" + f"{number:032x}",
            str(count),
        ]
        result = subprocess.run(argv, capture_output=True, text=True)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_partial_registry_prefixes_resume_and_only_bound_arguments_collide(self):
        original = self.run_asset(7, 4600)["payload"]["asset_binding_id"]
        updated = self.run_asset(9, 4602)["payload"]["asset_binding_id"]
        for count in (1, 2, 3):
            key = dict(namespace="demo", path=[f"prefix{count}"])
            intent = 4610 + count
            self.prefix(key, original, intent, count)
            before = self.counts()
            self.alias(
                dict(namespace="demo", path=["changed-key"]),
                original,
                intent,
                error="INTENT_COLLISION",
            )
            self.assertEqual(self.counts(), before)
            if count == 1:
                # Only the key is durable: a target was not yet recorded, so
                # finishing with another exact target is legitimate.
                result = self.alias(key, updated, intent)
                self.assertEqual(
                    self.resolve(result["record"]["record_id"])["terminal"][
                        "asset_binding"
                    ]["record_id"],
                    updated,
                )
            else:
                before = self.counts()
                self.alias(key, updated, intent, error="INTENT_COLLISION")
                self.assertEqual(self.counts(), before)
                result = self.alias(key, original, intent)
                self.assertEqual(
                    self.resolve(result["record"]["record_id"])["terminal"][
                        "asset_binding"
                    ]["record_id"],
                    original,
                )
            self.assertEqual(
                self.alias(key, result["target_binding_id"], intent), result
            )
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        following = self.call(intent="command:r128:" + f"{4650:032x}")
        self.assertEqual(following.returncode, 0, following.stdout + following.stderr)

    def test_malformed_requests_leave_no_intent_and_allow_same_intent_correction(self):
        target = self.run_asset(7, 4700)["payload"]["asset_binding_id"]
        key = dict(namespace="demo", path=["correctable"])
        good = dict(key=key, target_binding_id=target)
        for payload in (
            None,
            [],
            1,
            {},
            dict(key=None, target_binding_id=target),
            dict(key=key, target_binding_id=None),
            dict(good, unexpected=True),
        ):
            before = self.counts()
            self.alias_request(payload, 4710, error="INVALID_ALIAS_REQUEST")
            self.assertEqual(self.counts(), before)
        declared = self.alias_request(good, 4710)
        self.assertEqual(self.alias_request(good, 4710), declared)
        self.assertEqual(
            self.resolve(declared["record"]["record_id"])["terminal"]["asset_binding"][
                "record_id"
            ],
            target,
        )

    def test_external_and_view_targets_create_only_pinned_metadata(self):
        reference = self.register(
            "external_data_ref",
            dict(
                namespace="sdk",
                account_scope="local",
                resource_scope="local",
                locator="https://example.invalid/data",
                read_binding="LOCATION_ONLY",
                version_id=None,
                native_result_id=None,
                schema_id=None,
                observed_at_ms="100",
                expires_at_ms="200",
                integrity_digest=None,
                observation_ids=[],
                read_contract_id=None,
            ),
            4800,
        )
        coordinate = {"tenant": {"tag": "text", "value": "b"}}
        space = self.register(
            "partition_space", dict(axes=["tenant"], members=[coordinate]), 4799
        )
        key, definition = self.definition(
            "external", "EXTERNAL", 4801, partition_space=space
        )
        partition = dict(space_revision_id=space, values=coordinate)
        external = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=partition,
                target=dict(kind="EXTERNAL", external_data_ref_id=reference),
            ),
            4803,
        )
        declared = self.alias(
            dict(namespace="demo", path=["external-alias"]), external, 4810
        )
        resolved = self.resolve(declared["record"]["record_id"])
        self.assertEqual(declared["record"]["payload"]["partition"], partition)
        self.assertEqual(declared["record"]["payload"]["scope"], self.scope)
        self.assertEqual(
            resolved["terminal"]["reference_strength"], "MUTABLE_LOCATION_ONLY"
        )
        self.assertEqual(resolved["expiry"], "NOT_EVALUATED")
        marker = self.root / "view-executed"
        key, definition = self.definition("view", "VIRTUAL", 4820)
        virtual = self.register(
            "virtual_definition",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                meaning=dict(
                    kind="VIEW",
                    input_binding_ids=[external],
                    expression=f"__import__('pathlib').Path({str(marker)!r}).touch()",
                ),
            ),
            4822,
        )
        view = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=None,
                target=dict(kind="VIRTUAL", virtual_definition_id=virtual),
            ),
            4823,
        )
        declared = self.alias(dict(namespace="demo", path=["view-alias"]), view, 4830)
        self.assertEqual(
            self.resolve(declared["record"]["record_id"])["terminal"]["kind"], "VIEW"
        )
        self.assertFalse(marker.exists())
        counts = self.counts()
        self.assertEqual(counts["task_completions"], 0)
        self.assertEqual(counts["source_commands"], 0)
        self.assertEqual(counts["accepted_events"], 1)

    def test_corrupt_member_birth_and_receipt_refuse_without_additional_writes(self):
        target = self.run_asset(7, 4900)["payload"]["asset_binding_id"]
        key = dict(namespace="demo", path=["integrity"])
        declared = self.alias(key, target, 4910)
        intent = declared["receipt"]["intent_id"]
        sequence = int(declared["receipt"]["committed_sequence"])
        binding = declared["record"]["record_id"]
        # Deliberate corruption is confined to this disposable fixture. Restore
        # exact original columns after each refusal; this is not a repair API.
        for table, field, match, identifier, corrupt in (
            ("intents", "operation", "intent_id", intent, "wrong_operation"),
            ("facts", "kind", "sequence", sequence, "WRONG_FACT"),
            ("facts", "entity_id", "sequence", sequence, target),
            ("facts", "body_digest", "sequence", sequence, "sha256:" + "0" * 64),
            ("records", "body_digest", "record_id", binding, "sha256:" + "0" * 64),
        ):
            with database(self.workspace / "metadata.sqlite") as connection:
                original = connection.execute(
                    f"SELECT {field} FROM {table} WHERE {match}=?", (identifier,)
                ).fetchone()[0]
                connection.execute(
                    f"UPDATE {table} SET {field}=? WHERE {match}=?",
                    (corrupt, identifier),
                )
            before = self.counts()
            self.alias(key, target, 4910, error="CORRUPT_STORE")
            self.assertEqual(self.counts(), before)
            with database(self.workspace / "metadata.sqlite") as connection:
                connection.execute(
                    f"UPDATE {table} SET {field}=? WHERE {match}=?",
                    (original, identifier),
                )
            self.assertEqual(self.alias(key, target, 4910), declared)

    def test_intermediate_birth_is_required_but_alternative_registration_intents_are_valid(
        self,
    ):
        target = self.run_asset(7, 4950)["payload"]["asset_binding_id"]
        key = dict(namespace="demo", path=["birth-proof"])
        declared = self.alias(key, target, 4952)
        definition = declared["record"]["payload"]["asset_definition_id"]
        with database(self.workspace / "metadata.sqlite") as connection:
            birth = connection.execute(
                "SELECT i.* FROM intents i JOIN records r ON r.created_sequence=i.committed_sequence WHERE r.record_id=?",
                (definition,),
            ).fetchone()
            self.assertIsNotNone(birth)
            connection.execute("DELETE FROM intents WHERE intent_id=?", (birth[0],))
        before = self.counts()
        self.alias(key, target, 4952, error="CORRUPT_STORE")
        self.assertEqual(self.counts(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "INSERT INTO intents VALUES (?,?,?,?,?,?,?)", tuple(birth)
            )
        self.assertEqual(self.alias(key, target, 4952), declared)

        other_key = dict(namespace="demo", path=["alternative-birth"])
        self.prefix(other_key, target, 4953, 3)
        # Same immutable members have valid births under the prefix's different
        # parent. The new parent must not redefine their birth-intent invariant.
        alternative = self.alias(other_key, target, 4954)
        self.assertEqual(self.alias(other_key, target, 4954), alternative)

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_ALIAS_DECLARATION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(
                fixture.fixture.fixture.ROOT / "target"
            ):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_EXACT_BINDING_ALIAS_DECLARATION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
