"""Exact virtual alias meaning, without executing views or selecting latest data."""

import copy
import json
import os
from pathlib import Path
import subprocess
import unittest

import test_asset_authoring as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Oracles are binding resolution, refusal and replay, not elapsed time; the
# borrowed AssetAuthoring setUp binds the raised wall-clock lifetimes when the
# class carries its own mark (wall_clock_profile.py).
@wall_clock_incidental
class VirtualResolution(unittest.TestCase):
    setUpClass = classmethod(fixture.AssetAuthoring.setUpClass.__func__)
    setUp = fixture.AssetAuthoring.setUp
    argv = fixture.AssetAuthoring.argv
    call = fixture.AssetAuthoring.call
    capture = fixture.AssetAuthoring.capture
    asset_record = fixture.AssetAuthoring.asset_record
    scope = dict(name=["local"], account_scope="local", resource_scope="local")

    def register(self, kind, payload, number, error=None):
        record = self.asset_record("seal", dict(record_type=kind, payload=payload))[
            "data"
        ]
        response = self.asset_record("register", record, number=number, error=error)
        return response if error else record["record_id"]

    def definition(self, name, kind, number, partition_space=None):
        key = self.register("asset_key", dict(namespace="demo", path=[name]), number)
        definition = self.register(
            "asset_definition",
            dict(
                asset_key_id=key,
                revision="1",
                kind=kind,
                description="",
                owners=[],
                tags={},
                partition_space_id=partition_space,
                inputs=[],
                producer_names=[],
                check_contract_ids=[],
                automation_policy_id=None,
                publication_scope=["local"],
            ),
            number + 1,
        )
        return key, definition

    def alias(self, name, target, number):
        key, definition = self.definition(name, "VIRTUAL", number)
        virtual = self.register(
            "virtual_definition",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                meaning=dict(kind="ALIAS", asset_binding_id=target),
            ),
            number + 2,
        )
        binding = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=None,
                target=dict(kind="VIRTUAL", virtual_definition_id=virtual),
            ),
            number + 3,
        )
        return binding

    def resolve(self, binding, error=None):
        argv = [
            str(self.flow),
            "asset",
            "resolve",
            binding,
            "--workspace",
            str(self.workspace),
            "--profile",
            str(getattr(self, "profile", fixture.fixture.PROFILE)),
            "--candidate-profile",
            "--json",
        ]
        environment = {"PATH": "/nonexistent", "HOME": str(self.root)}
        result = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            env=environment,
        )
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
            )
        )
        if error:
            self.assertEqual(
                json.loads(result.stdout)["error"]["code"],
                error,
                result.stdout + result.stderr,
            )
            return json.loads(result.stdout)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)["data"]

    def run_asset(self, value, number):
        self.source.write_text(
            f"from rflow import asset,AssetKey\n@asset(key=AssetKey('demo',['value']))\ndef value(): return {value}\n"
        )
        intent = "command:r128:" + f"{number:032x}"
        result = self.call(intent=intent)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return self.capture("value", number + 1, source_intent=intent)

    def test_composed_alias_resolution_pins_old_binding_refusal_correction_and_use(
        self,
    ):
        original = self.run_asset(7, 4000)
        original_binding = original["payload"]["asset_binding_id"]
        first = self.alias("first", original_binding, 4010)
        outer = self.alias("outer", first, 4020)
        resolved = self.resolve(outer)
        self.assertEqual(len(resolved["alias_chain"]), 2)
        self.assertEqual(
            resolved["terminal"]["asset_binding"]["record_id"], original_binding
        )
        self.assertEqual(resolved["terminal"]["kind"], "PRODUCED")
        self.assertEqual(resolved["materialization"], "NOT_SELECTED")
        self.assertEqual(resolved["physical_availability"], "NOT_EVALUATED")
        self.assertEqual(self.resolve(outer), resolved)
        updated = self.run_asset(9, 4030)
        self.assertNotEqual(updated["payload"]["asset_binding_id"], original_binding)
        pinned = self.resolve(outer)
        self.assertEqual(pinned["terminal"], resolved["terminal"])
        self.assertEqual(pinned["alias_chain"], resolved["alias_chain"])
        key, definition = self.definition("correctable", "VIRTUAL", 4040)
        value = dict(
            asset_key_id=key,
            asset_definition_id=definition,
            scope=dict(name=["other"], account_scope="local", resource_scope="local"),
            meaning=dict(kind="ALIAS", asset_binding_id=outer),
        )
        self.register(
            "virtual_definition", value, 4042, error="VIRTUAL_ASSET_SCOPE_MISMATCH"
        )
        invalid = copy.deepcopy(value)
        value["scope"] = copy.deepcopy(self.scope)
        virtual = self.register("virtual_definition", value, 4043)
        binding = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=None,
                target=dict(kind="VIRTUAL", virtual_definition_id=virtual),
            ),
            4044,
        )
        self.register(
            "virtual_definition", invalid, 4042, error="VIRTUAL_ASSET_SCOPE_MISMATCH"
        )
        self.assertEqual(self.register("virtual_definition", value, 4043), virtual)
        changed = copy.deepcopy(value)
        changed["meaning"] = dict(
            kind="VIEW", input_binding_ids=[outer], expression="opaque"
        )
        self.register("virtual_definition", changed, 4043, error="INTENT_COLLISION")
        corrected = self.resolve(binding)
        self.assertEqual(
            corrected["terminal"]["asset_binding"]["record_id"], original_binding
        )
        self.assertEqual(self.resolve(binding), corrected)
        self.source.unlink()
        self.assertEqual(self.resolve(outer)["terminal"], resolved["terminal"])
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        following = self.call(intent="command:r128:" + f"{4050:032x}")
        self.assertEqual(following.returncode, 0, following.stdout + following.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            counts = {
                table: connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in (
                    "task_completions",
                    "workflows",
                    "candidates",
                    "accepted_events",
                )
            }
            self.assertEqual(
                counts,
                dict(task_completions=3, workflows=3, candidates=1, accepted_events=1),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.observations.append(
            dict(
                case=self.id(),
                native_counts=counts,
                original_binding=original_binding,
                updated_binding=updated["payload"]["asset_binding_id"],
            )
        )

    def test_alias_to_external_and_view_remains_unexecuted_declaration(self):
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
            4100,
        )
        key, definition = self.definition("external", "EXTERNAL", 4101)
        binding = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=None,
                target=dict(kind="EXTERNAL", external_data_ref_id=reference),
            ),
            4103,
        )
        alias = self.alias("external-alias", binding, 4110)
        result = self.resolve(alias)
        self.assertEqual(
            result["terminal"]["reference_strength"], "MUTABLE_LOCATION_ONLY"
        )
        self.assertEqual(result["expiry"], "NOT_EVALUATED")
        marker = self.root / "view-executed"
        key, definition = self.definition("view", "VIRTUAL", 4120)
        virtual = self.register(
            "virtual_definition",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                meaning=dict(
                    kind="VIEW",
                    input_binding_ids=[binding],
                    expression=f"__import__('pathlib').Path({str(marker)!r}).write_text('executed')",
                ),
            ),
            4122,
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
            4123,
        )
        result = self.resolve(self.alias("view-alias", view, 4130))
        self.assertEqual(result["terminal"]["kind"], "VIEW")
        self.assertEqual(
            result["terminal"]["reference_strength"], "OPAQUE_VIEW_NOT_EVALUATED"
        )
        self.assertFalse(marker.exists())
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('result','materialization')"
                ).fetchone()[0],
                0,
            )

    def test_missing_wrong_kind_and_corrupt_alias_refuse_without_pending_work(self):
        original = self.run_asset(7, 4200)
        root = self.alias("integrity", original["payload"]["asset_binding_id"], 4210)
        self.resolve("asset_binding:sha256:" + "f" * 64, error="ASSET_RECORD_NOT_FOUND")
        self.resolve(
            original["payload"]["asset_key_id"], error="INVALID_ASSET_REFERENCE"
        )
        expected = self.resolve(root)
        for damaged in (root, original["payload"]["asset_binding_id"]):
            with database(self.workspace / "metadata.sqlite") as connection:
                digest = connection.execute(
                    "SELECT body_digest FROM records WHERE record_id=?", (damaged,)
                ).fetchone()[0]
                connection.execute(
                    "UPDATE records SET body_digest=? WHERE record_id=?",
                    ("sha256:" + "0" * 64, damaged),
                )
            self.resolve(root, error="CORRUPT_STORE")
            with database(self.workspace / "metadata.sqlite") as connection:
                connection.execute(
                    "UPDATE records SET body_digest=? WHERE record_id=?",
                    (digest, damaged),
                )
            self.assertEqual(self.resolve(root), expected)
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        following = self.call(intent="command:r128:" + f"{4220:032x}")
        self.assertEqual(following.returncode, 0, following.stdout + following.stderr)

    def test_declared_version_and_native_result_strength_do_not_authorize_live_reads(
        self,
    ):
        original = self.run_asset(7, 4300)
        for index, mode in enumerate(("DECLARED_VERSION", "NATIVE_RESULT")):
            n = 4310 + index * 20
            ref = self.register(
                "external_data_ref",
                dict(
                    namespace="sdk",
                    account_scope="local",
                    resource_scope="local",
                    locator="https://example.invalid/data",
                    read_binding=mode,
                    version_id="revision-7" if mode == "DECLARED_VERSION" else None,
                    native_result_id=original["payload"]["result_id"]
                    if mode == "NATIVE_RESULT"
                    else None,
                    schema_id=None,
                    observed_at_ms="100",
                    expires_at_ms=None,
                    integrity_digest=None,
                    observation_ids=[],
                    read_contract_id="contract:sha256:" + "1" * 64
                    if mode == "DECLARED_VERSION"
                    else None,
                ),
                n,
            )
            key, definition = self.definition(f"external{index}", "EXTERNAL", n + 1)
            binding = self.register(
                "asset_binding",
                dict(
                    asset_key_id=key,
                    asset_definition_id=definition,
                    scope=self.scope,
                    partition=None,
                    target=dict(kind="EXTERNAL", external_data_ref_id=ref),
                ),
                n + 3,
            )
            result = self.resolve(binding)
            self.assertEqual(
                result["terminal"]["reference_strength"],
                "DECLARED_PINNING_UNVERIFIED"
                if mode == "DECLARED_VERSION"
                else "NATIVE_MANAGED_RESULT",
            )
            self.assertEqual(result["physical_availability"], "NOT_EVALUATED")
            self.assertEqual(result["resolution_authority"], "DECLARATION_ONLY")
            self.assertEqual(result["materialization"], "NOT_SELECTED")

    def test_declared_alias_coordinates_are_preserved_without_translation(self):
        coordinates = [
            {"tenant": {"tag": "text", "value": name}} for name in ("a", "b")
        ]
        space = self.register(
            "partition_space", dict(axes=["tenant"], members=coordinates), 4400
        )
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
                expires_at_ms=None,
                integrity_digest=None,
                observation_ids=[],
                read_contract_id=None,
            ),
            4401,
        )
        key, definition = self.definition(
            "partitioned", "EXTERNAL", 4402, partition_space=space
        )
        leaf_coordinate = dict(space_revision_id=space, values=coordinates[1])
        leaf = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=leaf_coordinate,
                target=dict(kind="EXTERNAL", external_data_ref_id=reference),
            ),
            4404,
        )
        key, definition = self.definition(
            "alias-coordinate", "VIRTUAL", 4410, partition_space=space
        )
        virtual = self.register(
            "virtual_definition",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                meaning=dict(kind="ALIAS", asset_binding_id=leaf),
            ),
            4412,
        )
        alias_coordinate = dict(space_revision_id=space, values=coordinates[0])
        alias = self.register(
            "asset_binding",
            dict(
                asset_key_id=key,
                asset_definition_id=definition,
                scope=self.scope,
                partition=alias_coordinate,
                target=dict(kind="VIRTUAL", virtual_definition_id=virtual),
            ),
            4413,
        )
        result = self.resolve(alias)
        self.assertEqual(
            result["alias_chain"][0]["asset_binding"]["payload"]["partition"],
            alias_coordinate,
        )
        self.assertEqual(
            result["terminal"]["asset_binding"]["payload"]["partition"], leaf_coordinate
        )
        self.assertEqual(result["partition_translation"], "NOT_EVALUATED")
        self.assertEqual(result["resolution_authority"], "DECLARATION_ONLY")

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_VIRTUAL_RESOLUTION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.fixture.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="REGISTERED_VIRTUAL_BINDING_RESOLUTION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
