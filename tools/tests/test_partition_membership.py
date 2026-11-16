"""Typed sparse domains, revision-local retirement and actual pinned workflows."""

import json
import os
import subprocess
from pathlib import Path
import unittest

import test_asset_authoring as authoring
import test_time_axes as axes
from store_fixtures import database
from reader_fixtures import owned_reader, use_membership_reader

ROOT = axes.ROOT


def text(value):
    return dict(tag="text", value=value)


class PartitionMembership(unittest.TestCase):
    setUpClass = classmethod(authoring.AssetAuthoring.setUpClass.__func__)
    asset = axes.TimeAxes.asset
    seal = axes.TimeAxes.seal
    register = axes.TimeAxes.register
    application_state = axes.TimeAxes.application_state
    call = authoring.AssetAuthoring.call
    capture = authoring.AssetAuthoring.capture

    def setUp(self):
        if (
            self._testMethodName
            == "test_membership_identity_changes_reuse_even_when_tuple_and_result_match"
        ):
            self.profile = ROOT / "profiles/candidates/prepared-python-linux-dx008.json"
        axes.TimeAxes.setUp(self)
        self.selected = None

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        argv = authoring.AssetAuthoring.argv(
            self, operation, intent, trust, interpreter
        )
        if operation == "run" and self.selected is not None:
            argv += [
                "--partition-space",
                self.selected[0],
                "--partition-index",
                str(self.selected[1]),
            ]
        if operation == "run" and getattr(self, "reuse", False):
            argv.append("--reuse-eligible")
        return argv

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_MEMBERSHIP_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Membership evidence path")
            with path.open("x") as stream:
                json.dump(dict(observations=cls.observations), stream, indent=2)
                stream.write("\n")

    def revision(self, active, retired=(), previous=None):
        return self.seal(
            "partition_membership",
            dict(
                axis="tenant",
                value_type="TEXT",
                previous_revision_id=previous,
                active_values=[text(value) for value in sorted(active)],
                retired_values=[text(value) for value in sorted(retired)],
            ),
        )

    def sparse_space(self, revision, tuples):
        members = [
            dict(day=text(day), region=text(region), tenant=text(tenant))
            for day, tenant, region in tuples
        ]
        members.sort(
            key=lambda value: json.dumps(value, sort_keys=True, separators=(",", ":"))
        )
        return self.seal(
            "partition_space",
            dict(
                axes=["day", "region", "tenant"],
                members=members,
                axis_definitions=dict(
                    region=dict(
                        kind="STATIC",
                        value_type="TEXT",
                        values=[text("north"), text("south")],
                    ),
                    tenant=dict(kind="DYNAMIC", membership_revision_id=revision),
                ),
            ),
        )

    def test_retirement_new_sparse_revision_preserves_old_pinned_execution_and_replay(
        self,
    ):
        first = self.register(self.revision(["a", "b", "unused"]))
        old_record = self.sparse_space(
            first, [("day1", "a", "north"), ("day1", "b", "south")]
        )
        old = self.register(old_record)
        second = self.register(self.revision(["a", "c", "unused"], ["b"], first))
        new_record = self.sparse_space(
            second, [("day1", "a", "north"), ("day1", "c", "south")]
        )
        new = self.register(new_record)
        self.assertNotEqual(old, new)
        invalid = self.sparse_space(second, [("day1", "b", "south")])
        before = self.application_state()
        refused = self.asset("register", write=invalid, expected=2)
        self.assertEqual(refused["error"]["code"], "RETIRED_PARTITION_AXIS_VALUE")
        self.assertEqual(self.application_state(), before)
        self.source.write_text("""from flow_sdk import DAG,task,context_ref
@task
def selected(key):
    return key
with DAG('membership') as workflow:
    selected(context_ref('partition_key'))
""")
        runs = []
        for n, (space, tenant) in enumerate(((old, "b"), (new, "c"))):
            self.selected = (space, 1)
            intent = "command:r128:" + f"{42000 + n:032x}"
            response = self.call(intent=intent)
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            envelope = json.loads(response.stdout)
            result = envelope["data"]["workflow"]["tasks"]["selected"]["outputs"][
                "result"
            ]["result"]["payload"]["value"]
            self.assertEqual(result["entries"]["space_revision_id"], text(space))
            self.assertEqual(
                result["entries"]["values"]["entries"]["tenant"], text(tenant)
            )
            runs.append((intent, self.selected, envelope))
        self.assertEqual(
            len(self.asset("inspect", old)["data"]["record"]["payload"]["members"]), 2
        )
        self.assertEqual(
            len(self.asset("inspect", new)["data"]["record"]["payload"]["members"]), 2
        )
        self.source.unlink()
        for intent, selected, envelope in runs:
            self.selected = selected
            inspected = self.call("inspect", intent=intent, interpreter="/nonexistent")
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], envelope["data"])
            replay = self.call(intent=intent)
            self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout), envelope)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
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
                scope="TYPED_SPARSE_RETIREMENT_ACTUAL_WORKFLOW",
                membership_ids=[first, second],
                space_ids=[old, new],
                refused=refused,
                runs=[item[2] for item in runs],
            )
        )

    def test_membership_continuity_retirement_reactivation_and_empty_domains(self):
        first = self.register(self.revision(["a", "b"], ["known-retired"]))
        second = self.register(self.revision(["a", "c"], ["b", "known-retired"], first))
        reactivated = self.register(
            self.revision(["a", "b", "c"], ["known-retired"], second)
        )
        branch = self.register(self.revision(["a", "b", "d"], ["known-retired"], first))
        self.assertNotEqual(reactivated, branch)
        for missing in (
            self.revision(["a"], ["known-retired"], first),
            self.revision(["a", "b"], [], first),
        ):
            before = self.application_state()
            refused = self.asset("register", write=missing, expected=2)
            self.assertEqual(
                refused["error"]["code"], "PARTITION_MEMBERSHIP_HISTORY_LOST"
            )
            self.assertEqual(self.application_state(), before)
        empty = self.register(self.revision([], []))
        empty_space = self.register(self.sparse_space(empty, []))
        self.assertEqual(
            self.asset("inspect", empty_space)["data"]["record"]["payload"]["members"],
            [],
        )
        invalid = self.sparse_space(empty, [("day1", "not-declared", "north")])
        refused = self.asset("register", write=invalid, expected=2)
        self.assertEqual(refused["error"]["code"], "PARTITION_AXIS_VALUE_NOT_DECLARED")
        self.observations.append(
            dict(
                case=self.id(),
                scope="EXPLICIT_MEMBERSHIP_STATE_CONTINUITY",
                first=first,
                retired=second,
                reactivated=reactivated,
                branch=branch,
                empty_space=empty_space,
            )
        )

    def test_typed_space_closure_is_checked_by_mapping_time_asset_and_invocation(self):
        revision = self.register(self.revision(["a"]))
        typed = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["hour", "tenant"],
                    axis_definitions=dict(
                        hour=dict(
                            kind="STATIC",
                            value_type="INT",
                            values=[
                                dict(tag="int", decimal="400"),
                                dict(tag="int", decimal="4000"),
                            ],
                        ),
                        tenant=dict(kind="DYNAMIC", membership_revision_id=revision),
                    ),
                    members=[
                        dict(hour=dict(tag="int", decimal="400"), tenant=text("a")),
                        dict(hour=dict(tag="int", decimal="4000"), tenant=text("a")),
                    ],
                ),
            )
        )
        target = self.register(
            self.seal(
                "partition_space",
                dict(axes=["region"], members=[dict(region=text("north"))]),
            )
        )
        mapping = self.register(
            self.seal(
                "partition_mapping",
                dict(
                    source_space_revision_id=typed,
                    target_space_revision_id=target,
                    pairs=[[0, 0], [1, 0]],
                ),
            )
        )
        time = self.register(axes.TimeAxes.binding(self, typed))
        map_request = dict(
            mapping_relation_id=mapping, direction="FORWARD", member_indices=[0, 1]
        )
        time_request = dict(axis_binding_id=time, local_seconds="4000")
        self.assertEqual(
            self.asset("map", write=map_request)["data"]["mapped"]["member_indices"],
            [0],
        )
        self.assertEqual(
            self.asset("time-axis", write=time_request)["data"]["resolution"],
            "AMBIGUOUS",
        )
        self.source.write_text(
            "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['typed']))\ndef produce(): return 42\n"
        )
        self.selected = (typed, 0)
        intent = "command:r128:" + f"{42100:032x}"
        response = self.call(intent=intent)
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        materialization = self.capture("typed", 42101, source_intent=intent)
        self.assertEqual(
            materialization["payload"]["partition"]["space_revision_id"], typed
        )
        self.asset("inspect", materialization["record_id"])
        with database(self.workspace / "metadata.sqlite") as connection:
            birth = connection.execute(
                "SELECT created_sequence FROM records WHERE record_id=?", (revision,)
            ).fetchone()[0]
            connection.execute(
                "UPDATE facts SET body_digest=? WHERE sequence=?",
                ("sha256:" + "0" * 64, birth),
            )
        for action, subject, write in (
            ("map", None, map_request),
            ("time-axis", None, time_request),
            ("inspect", materialization["record_id"], None),
        ):
            refused = self.asset(action, subject, write=write, expected=10)
            self.assertEqual(refused["error"]["code"], "CORRUPT_STORE")
        refused = self.call(intent="command:r128:" + f"{42102:032x}")
        self.assertEqual(json.loads(refused.stdout)["error"]["code"], "CORRUPT_STORE")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                1,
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
                scope="TYPED_SPACE_ALL_NATIVE_CONSUMERS",
                typed_space=typed,
                revision=revision,
                mapping=mapping,
                time_axis=time,
                materialization=materialization,
                corruption=json.loads(refused.stdout),
            )
        )

    def test_membership_identity_changes_reuse_even_when_tuple_and_result_match(self):
        first = self.register(self.revision(["a", "b"]))
        second = self.register(self.revision(["a", "b", "new-unused"], previous=first))
        old = self.register(self.sparse_space(first, [("day1", "a", "north")]))
        new = self.register(self.sparse_space(second, [("day1", "a", "north")]))
        self.assertNotEqual(old, new)
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task(reuse=True)\ndef pure(): return 42\nwith DAG('typed-reuse') as workflow: pure()\n"
        )
        self.reuse = True
        results = []
        for index, space in enumerate((old, old, new, new)):
            self.selected = (space, 0)
            response = self.call(intent="command:r128:" + f"{42200 + index:032x}")
            self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
            workflow = json.loads(response.stdout)["data"]["workflow"]
            self.assertEqual(
                workflow["reuse"]["action"], "REUSE" if index % 2 else "EXECUTE"
            )
            results.append(workflow)
        self.assertEqual(
            len(
                {
                    item["tasks"]["pure"]["outputs"]["result"]["result"]["record_id"]
                    for item in results
                }
            ),
            1,
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
        self.observations.append(
            dict(
                case=self.id(),
                scope="EXACT_MEMBERSHIP_REUSE_INVALIDATION",
                spaces=[old, new],
                workflows=results,
            )
        )

    def test_native_domain_type_reference_and_shape_refusals_preserve_workspace_use(
        self,
    ):
        first = self.register(self.revision(["a", "b"]))
        wrong_axis = self.register(
            self.seal(
                "partition_membership",
                dict(
                    axis="region",
                    value_type="TEXT",
                    previous_revision_id=None,
                    active_values=[text("a")],
                    retired_values=[],
                ),
            )
        )
        bad_history = self.revision(
            ["a"], previous="partition_membership:sha256:" + "f" * 64
        )
        type_change = self.seal(
            "partition_membership",
            dict(
                axis="tenant",
                value_type="INT",
                previous_revision_id=first,
                active_values=[dict(tag="int", decimal="1")],
                retired_values=[],
            ),
        )
        for record, code in (
            (bad_history, "ASSET_RECORD_NOT_FOUND"),
            (type_change, "PARTITION_MEMBERSHIP_AXIS_MISMATCH"),
            (
                self.sparse_space(wrong_axis, [("day1", "a", "north")]),
                "PARTITION_MEMBERSHIP_AXIS_MISMATCH",
            ),
            (
                self.sparse_space(first, [("day1", "a", "west")]),
                "PARTITION_AXIS_VALUE_NOT_DECLARED",
            ),
            (
                self.sparse_space(first, [("day1", "not-active", "north")]),
                "PARTITION_AXIS_VALUE_NOT_DECLARED",
            ),
        ):
            before = self.application_state()
            refused = self.asset("register", write=record, expected=2)
            self.assertEqual(refused["error"]["code"], code)
            self.assertEqual(self.application_state(), before)
        payload = self.sparse_space(first, [("day1", "a", "north")])["payload"]
        payload["members"][0]["region"] = dict(tag="bool", value=True)
        wrong_type = self.seal("partition_space", payload)
        refused = self.asset("register", write=wrong_type, expected=2)
        self.assertEqual(refused["error"]["code"], "PARTITION_AXIS_TYPE_MISMATCH")
        for defs in (
            None,
            {},
            dict(unknown=dict(kind="STATIC", value_type="TEXT", values=[])),
        ):
            malformed = dict(payload, axis_definitions=defs)
            self.asset(
                "seal",
                write=dict(record_type="partition_space", payload=malformed),
                expected=2,
            )
        empty = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["region"],
                    members=[],
                    axis_definitions=dict(
                        region=dict(kind="STATIC", value_type="TEXT", values=[])
                    ),
                ),
            )
        )
        self.assertEqual(
            self.asset("inspect", empty)["data"]["record"]["payload"]["members"], []
        )
        good = self.register(self.sparse_space(first, [("day1", "a", "north")]))
        self.selected = (good, 0)
        self.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef normal(): return 7\nwith DAG('normal') as workflow: normal()\n"
        )
        normal = self.call(intent="command:r128:" + f"{42300:032x}")
        self.assertEqual(normal.returncode, 0, normal.stdout + normal.stderr)
        self.observations.append(
            dict(
                case=self.id(),
                scope="TYPED_DOMAIN_REFUSALS_AND_CONTINUED_USE",
                normal=json.loads(normal.stdout),
            )
        )

    def test_membership_successor_preserves_label_identity_and_exact_reader_boundary(
        self,
    ):
        use_membership_reader(self)
        previous = owned_reader(
            self,
            "qualification/progress/LF-T011/time-invocation-development-v1/receipt.json",
            "pre-membership-reader",
        )
        workspace = self.root / "pre-membership-workspace"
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
        expected = json.loads(json.dumps(new["record_contracts"]))
        self.assertEqual(expected["required_contracts"].pop("partition-membership"), 1)
        self.assertEqual(expected, old["record_contracts"])
        for field in ("schema_version", "schema_digest", "ddl_source_digest"):
            self.assertEqual(old[field], new[field])
        payload = dict(axes=["tenant"], members=[dict(tenant=text("a"))])
        source = self.root / "old-label-space.json"
        source.write_text(
            json.dumps(dict(record_type="partition_space", payload=payload))
        )
        sealed = subprocess.run(
            [
                str(previous),
                "asset",
                "seal",
                str(source),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(sealed.returncode, 0, sealed.stdout + sealed.stderr)
        old_record = json.loads(sealed.stdout)["data"]
        self.assertEqual(self.seal("partition_space", payload), old_record)
        space = self.register(old_record)
        for executable, target in ((self.flow, workspace), (previous, self.workspace)):
            before = {
                path.name: path.read_bytes()
                for path in target.iterdir()
                if path.is_file()
            }
            refused = subprocess.run(
                [
                    str(executable),
                    "asset",
                    "inspect",
                    space,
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
                before,
            )
        self.observations.append(
            dict(
                case=self.id(),
                scope="EXACT_TYPED_MEMBERSHIP_SUCCESSOR",
                old=old,
                new=new,
                portable=old_record,
            )
        )


if __name__ == "__main__":
    unittest.main()
