"""Public Python-to-publication journey, with no metadata SQL ID discovery."""

import copy
import hashlib
import json
import os
import shutil
import select
from pathlib import Path
import subprocess
import sys
import time
import unittest

import source_journey as fixture
from test_environment_store import content_id
from current_cli import build_current_example
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental


# Proves publication authority, replay and refusal, not elapsed time, so each workspace binds
# its profile with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class PublicationJourney(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.build_journey_cli(cls)
        cls.api = build_current_example(fixture.ROOT, "flow-store", "publication_api")

    call = fixture.call_source

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_PUBLICATION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.ROOT / "target"):
                raise AssertionError("Publication evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="PUBLIC_NATIVE_PUBLICATION_JOURNEY",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        args = fixture.source_argv(self, operation, intent, trust, interpreter)
        if getattr(self, "prepared", False) and operation != "inspect":
            args.append("--prepared-project")
        return args

    def setUp(self):
        fixture.setup_workspace(self)
        self.profile = getattr(self, "profile", fixture.PROFILE)
        self.counter = 100
        self.scope = dict(
            name=["production"], account_scope="local", resource_scope="demo"
        )

    def native(
        self, family, action, subject=None, *, write=None, intent=None, expected=0, selectors=()
    ):
        if write is not None:
            subject = self.root / f"{family}-{self.counter}.json"
            subject.write_text(json.dumps(write))
        args = [str(self.flow), family, action]
        if subject is not None:
            args.append(str(subject))
        args += ["--profile", str(self.profile), "--candidate-profile", "--json"]
        args += list(selectors)
        if action != "seal":
            args += ["--workspace", str(self.workspace)]
        if action not in ("seal", "inspect", "published"):
            args += ["--intent", intent or "command:r128:" + f"{self.counter:032x}"]
        self.counter += 1
        started = time.perf_counter()
        result = subprocess.run(
            args,
            capture_output=True,
            text=True,
            timeout=20,
            env=dict(os.environ, PATH="/nonexistent"),
        )
        self.observations.append(
            dict(
                case=self.id(),
                argv=args,
                exit_code=result.returncode,
                stdout=result.stdout,
                stderr=result.stderr,
                elapsed_seconds=time.perf_counter() - started,
            )
        )
        if isinstance(expected, tuple):
            self.assertIn(result.returncode, expected, result.stdout + result.stderr)
        else:
            self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def produce(self, body, number):
        self.source.write_text(
            "from flow_sdk import DAG, task\n@task\ndef produce():\n"
            + body
            + '\nwith DAG("ordinary") as workflow:\n    produce()\n'
        )
        intent = "command:r128:" + f"{number:032x}"
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        return self.capture(intent)

    def capture(self, intent):
        return self.native(
            "asset",
            "capture",
            write=dict(
                source_command_id=intent,
                task_path="produce",
                output_name="result",
                key=dict(
                    namespace="demo", path=[getattr(self, "asset_name", "answer")]
                ),
                scope=self.scope,
                producer_name="main",
                metadata={"tag": "map", "entries": {}},
            ),
        )["data"]["record"]

    def prepared_produce(self, helper_body, number):
        project = self.root / "project"
        project.mkdir(exist_ok=True)
        entry = project / "entry.py"
        helper = project / "helper.py"
        entry.write_text(
            'from flow_sdk import DAG, task\nfrom helper import value\n@task\ndef produce():\n    return value()\nwith DAG("ordinary") as workflow:\n    produce()\n'
        )
        helper.write_text(helper_body)
        self.source = self.root / f"prepared-{number}.rfpy"
        args = [
            sys.executable,
            "-I",
            "-B",
            "-S",
            "-c",
            "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('flow_sdk.prepare',run_name='__main__')",
            str(fixture.ROOT / "python"),
            "--entry",
            str(entry),
            "--module",
            "helper",
            str(helper),
            "--out",
            str(self.source),
        ]
        result = subprocess.run(args, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.prepared = True
        intent = "command:r128:" + f"{number:032x}"
        run = self.call(intent=intent)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        return self.capture(intent)

    def bootstrap(self):
        materialized = self.produce("    return 2", 10)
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
                    expected={"tag": "int", "decimal": "2"},
                ),
            ),
        )["data"]
        self.native("check", "register", write=contract)
        coordinate = dict(
            asset_key_id=materialized["payload"]["asset_key_id"],
            scope=self.scope,
            partition=None,
        )
        coordinate_id = content_id("asset_coordinate", coordinate)
        policy = dict(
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
                    contract_id=contract["record_id"],
                    applies_to=[coordinate_id],
                    subjects={"data": coordinate_id},
                )
            ],
            release_groups=[],
        )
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
                materializations=[materialized["record_id"]],
                removals=[],
            ),
        )["data"]
        intent = "command:r128:" + "c" * 32
        accepted = self.native(
            "asset", "accept", prepared["candidate_id"], intent=intent
        )["data"]
        return materialized, policy, prepared, accepted, intent

    def application_state(self, *, full=False):
        with database(self.workspace / "metadata.sqlite") as connection:
            if full:
                names = [
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                ]
                return {
                    name: connection.execute(
                        'SELECT * FROM "' + name.replace('"', '""') + '" ORDER BY 1'
                    ).fetchall()
                    for name in names
                }
            return {
                **{
                    table: connection.execute(
                        "SELECT * FROM " + table + " ORDER BY 1"
                    ).fetchall()
                    for table in ("records", "candidates", "accepted_events")
                },
                "head": connection.execute(
                    "SELECT head_acceptance,record_count,accepted_event_count FROM workspace_header"
                ).fetchall(),
            }

    def paged_publication_fixture(self, value=2):
        # Ordinary source/check/policy/acceptance authority, not forged SQL rows.
        materials = [self.produce(f"    return {value}", 10)]
        for name in ("second", "third"):
            self.asset_name = name
            materials.append(self.capture("command:r128:" + f"{10:032x}"))
        contract = self.native("check", "seal", write=dict(
            kind="NATIVE_CHECK_CONTRACT_V1", revision="1", subjects=["data"],
            predicate=dict(kind="VALUE_EQUALS", subject="data", expected={"tag": "int", "decimal": str(value)}),
        ))["data"]
        self.native("check", "register", write=contract)
        coordinates = [dict(asset_key_id=m["payload"]["asset_key_id"], scope=self.scope, partition=None) for m in materials]
        coordinates.sort(key=lambda c: content_id("asset_coordinate", c))
        policy = dict(
            kind="NATIVE_PUBLICATION_POLICY_V2", revision="1", mode="NATIVE_JSON_RESULTS_V1",
            members=[dict(coordinate=c, producer_rule=dict(mode="AUTHORIZED_NATIVE_SOURCE_RUNS")) for c in coordinates],
            requirements=[dict(name=f"quality{i}", contract_id=contract["record_id"],
                               applies_to=[content_id("asset_coordinate", c)],
                               subjects={"data": content_id("asset_coordinate", c)}) for i, c in enumerate(coordinates)],
            release_groups=[],
        )
        parent = self.native("asset", "published")["data"]["head_acceptance"]
        activation = self.native("asset", "activate-policy", write=dict(expected_parent=parent, policy=policy))["data"]
        prepared = self.native("asset", "prepare-publication", write=dict(
            expected_parent=activation["event_id"], materializations=sorted(m["record_id"] for m in materials), removals=[],
        ))["data"]
        self.native("asset", "accept", prepared["candidate_id"])
        return policy, prepared

    def test_historical_binding_survives_republication_policy_change_and_removal(self):
        genesis = self.native("asset", "published")["data"]
        policy, original = self.paged_publication_fixture(value=1)
        old = self.native("asset", "published")["data"]
        first_old_page = self.native("asset", "published", selectors=[
            "--at", old["head_acceptance"], "--limit", "1",
        ])["data"]
        answer = next(b for b in old["bindings"] if b["coordinate"]["asset_key_id"] ==
                      content_id("asset_key", dict(namespace="demo", path=["answer"])))
        coordinate = content_id("asset_coordinate", answer["coordinate"])
        absent = "asset_coordinate:sha256:" + "f" * 64
        contract = self.native("check", "seal", write=dict(
            kind="NATIVE_CHECK_CONTRACT_V1", revision="2", subjects=["data"],
            predicate=dict(kind="VALUE_TAG", subject="data", tag="int"),
        ))["data"]
        self.native("check", "register", write=contract)
        policy["revision"] = "2"
        for requirement in policy["requirements"]:
            requirement["contract_id"] = contract["record_id"]
        activation = self.native("asset", "activate-policy", write=dict(
            expected_parent=old["head_acceptance"], policy=policy,
        ))["data"]
        policy_only = self.native("asset", "published")["data"]
        stale = self.native("asset", "published", selectors=[
            "--limit", "1", "--after", first_old_page["next_after"],
            "--head", old["head_acceptance"],
        ], expected=7)
        self.assertEqual(stale["error"]["code"], "STALE_CURSOR")
        self.asset_name = "answer"
        replacement = self.produce("    return 2", 11)
        proposal = self.native("asset", "prepare-publication", write=dict(
            expected_parent=activation["event_id"], materializations=[replacement["record_id"]], removals=[],
        ))["data"]
        accepted = self.native("asset", "accept", proposal["candidate_id"])["data"]
        new = self.native("asset", "published")["data"]
        replacement_binding = next(b for b in new["bindings"] if content_id("asset_coordinate", b["coordinate"]) == coordinate)
        self.assertEqual(replacement_binding["materialization_id"], replacement["record_id"])
        self.assertNotEqual(answer["result_id"], replacement_binding["result_id"])
        # Resolve actual immutable native Result payloads, not numeric labels.
        with database(self.workspace / "metadata.sqlite") as connection:
            for binding, number in ((answer, "1"), (replacement_binding, "2")):
                raw = connection.execute("SELECT canonical_body FROM records WHERE record_id=?", (binding["result_id"],)).fetchone()[0]
                self.assertEqual(json.loads(raw)["payload"]["value"], {"tag": "int", "decimal": number})
        self.source.unlink()

        def historical(event, key=coordinate, expected=0):
            return self.native("asset", "published", selectors=["--coordinate", key, "--at", event], expected=expected)

        def page(selected, limit=1, after=None, expected=0):
            selectors = ["--at", selected["head_acceptance"], "--limit", str(limit)]
            if after is not None:
                selectors += ["--after", after]
            return self.native("asset", "published", selectors=selectors, expected=expected)

        def enumerate_map(selected, current_cut):
            # IDs are learned only from the actual public page response. Native
            # export order need not be coordinate-hash lexical order.
            for limit in (1, 2, len(selected["bindings"]) or 1):
                bindings, after = [], None
                while True:
                    data = page(selected, limit, after)["data"]
                    for field in ("head_acceptance", "root", "policy_id"):
                        self.assertEqual(data[field], selected[field])
                    self.assertEqual((data["page_mode"], data["current_health"]), ("HISTORICAL", "NOT_EVALUATED"))
                    self.assertEqual(data["read_cut"], current_cut)
                    with database(self.workspace / "metadata.sqlite") as c:
                        sequence = c.execute("SELECT committed_sequence FROM accepted_events WHERE event_id=?", (selected["head_acceptance"],)).fetchone()[0]
                    self.assertEqual(data["publication_cut"], str(sequence))
                    self.assertLessEqual(len(data["bindings"]), limit)
                    bindings += data["bindings"]
                    if data["complete"]:
                        self.assertIsNone(data["next_after"])
                        break
                    self.assertEqual(len(data["bindings"]), limit)
                    after = content_id("asset_coordinate", data["bindings"][-1]["coordinate"])
                    self.assertEqual(data["next_after"], after)
                self.assertEqual(bindings, selected["bindings"])
            if bindings:
                end = page(selected, after=content_id("asset_coordinate", bindings[-1]["coordinate"]))["data"]
                self.assertEqual((end["bindings"], end["complete"], end["next_after"]), ([], True, None))

        before = self.application_state(full=True)
        raw = (self.workspace / "metadata.sqlite").read_bytes()
        for selected in (genesis, old, policy_only, new):
            enumerate_map(selected, new["read_cut"])
        continued = page(old, 2, first_old_page["next_after"])["data"]
        self.assertEqual(first_old_page["bindings"] + continued["bindings"], old["bindings"])
        # A coordinate present in the current map is not a cursor in genesis.
        self.assertEqual(page(genesis, after=coordinate, expected=2)["error"]["code"], "PUBLICATION_CURSOR_NOT_FOUND")
        self.assertEqual(page(dict(head_acceptance="acceptance:r128:" + "f" * 32), expected=2)["error"]["code"], "PUBLICATION_ACCEPTANCE_NOT_FOUND")
        for selected, binding in ((old, answer), (policy_only, answer), (new, replacement_binding)):
            data = historical(selected["head_acceptance"])["data"]
            for field in ("head_acceptance", "root", "policy_id"):
                self.assertEqual(data[field], selected[field])
            self.assertEqual(data["binding"], binding)
            self.assertEqual((data["lookup_mode"], data["current_health"]), ("HISTORICAL", "NOT_EVALUATED"))
            with database(self.workspace / "metadata.sqlite") as connection:
                sequence = connection.execute("SELECT committed_sequence FROM accepted_events WHERE event_id=?", (selected["head_acceptance"],)).fetchone()[0]
            self.assertEqual(data["publication_cut"], str(sequence))
            self.assertEqual(data["read_cut"], new["read_cut"])
            self.assertFalse(historical(selected["head_acceptance"], absent)["data"]["found"])
        empty = historical(genesis["head_acceptance"])["data"]
        self.assertEqual((empty["found"], empty["binding"], empty["policy_id"], empty["root"]), (False, None, None, genesis["root"]))
        self.assertEqual(historical("acceptance:r128:" + "f" * 32, expected=2)["error"]["code"], "PUBLICATION_ACCEPTANCE_NOT_FOUND")
        self.assertEqual(before, self.application_state(full=True))
        self.assertEqual(raw, (self.workspace / "metadata.sqlite").read_bytes())
        self.assertFalse(self.marker.exists())
        held, ready = self.direct("before-accept", proposal["candidate_id"], "command:r128:" + "e" * 32, paused=True)
        try:
            self.assertEqual(ready["state"], "OWNER_HELD")
            before = self.application_state(full=True)
            raw = (self.workspace / "metadata.sqlite").read_bytes()
            self.assertEqual(historical(old["head_acceptance"])["data"]["binding"], answer)
            self.assertFalse(historical(old["head_acceptance"], absent)["data"]["found"])
            held_cut = self.native("asset", "published")["data"]["read_cut"]
            enumerate_map(old, held_cut)
            self.assertEqual(before, self.application_state(full=True))
            self.assertEqual(raw, (self.workspace / "metadata.sqlite").read_bytes())
        finally:
            output, error = held.communicate(input="release\n", timeout=20)
        self.assertEqual(held.returncode, 7, output + error)
        # Historical receipt replay, like historical inspection, cannot rewind.
        self.assertEqual(self.native("asset", "accept", proposal["candidate_id"], intent=accepted["intent_id"])["data"], accepted)
        policy["revision"] = "3"
        policy["members"] = [m for m in policy["members"] if content_id("asset_coordinate", m["coordinate"]) != coordinate]
        policy["requirements"] = [r for r in policy["requirements"] if coordinate not in r["applies_to"]]
        contraction = self.native("asset", "activate-policy", write=dict(
            expected_parent=new["head_acceptance"], policy=policy,
        ))["data"]
        removal = self.native("asset", "prepare-publication", write=dict(
            expected_parent=contraction["event_id"], materializations=[], removals=[coordinate],
        ))["data"]
        self.native("asset", "accept", removal["candidate_id"])
        removed = self.native("asset", "published")["data"]
        before = self.application_state(full=True)
        raw = (self.workspace / "metadata.sqlite").read_bytes()
        for selected in (old, policy_only, new, removed):
            enumerate_map(selected, removed["read_cut"])
        continued = page(old, 2, first_old_page["next_after"])["data"]
        self.assertEqual(first_old_page["bindings"] + continued["bindings"], old["bindings"])
        self.assertEqual(page(removed, after=coordinate, expected=2)["error"]["code"], "PUBLICATION_CURSOR_NOT_FOUND")
        self.assertEqual(before, self.application_state(full=True))
        self.assertEqual(raw, (self.workspace / "metadata.sqlite").read_bytes())
        self.assertFalse(historical(removed["head_acceptance"])["data"]["found"])
        self.assertEqual(historical(old["head_acceptance"])["data"]["binding"], answer)
        self.assertEqual(historical(new["head_acceptance"])["data"]["binding"], replacement_binding)
        self.assertFalse(self.native("asset", "published", selectors=["--coordinate", coordinate])["data"]["found"])
        self.assertEqual(self.native("asset", "published")["data"], removed)

    def test_exact_lookup_is_source_free_pinned_passive_and_explicitly_absent(self):
        policy, prepared = self.paged_publication_fixture()
        # A genuine declared/captured fourth asset has not been accepted.
        self.asset_name = "not-published"
        absent_material = self.capture("command:r128:" + f"{10:032x}")
        absent = content_id("asset_coordinate", dict(
            asset_key_id=absent_material["payload"]["asset_key_id"],
            scope=self.scope, partition=None,
        ))
        self.source.unlink()
        whole = self.native("asset", "published")["data"]
        before = self.application_state(full=True)
        raw = (self.workspace / "metadata.sqlite").read_bytes()
        ids = [content_id("asset_coordinate", b["coordinate"]) for b in whole["bindings"]]

        def lookup(coordinate, head=None, expected=0):
            selectors = ["--coordinate", coordinate]
            if head is not None:
                selectors += ["--head", head]
            return self.native("asset", "published", selectors=selectors, expected=expected)

        for coordinate, binding in zip(ids, whole["bindings"]):
            result = lookup(coordinate, whole["head_acceptance"])
            data = result["data"]
            self.assertEqual(set(data), {"head_acceptance", "policy_id", "root", "read_cut", "current_health", "coordinate_id", "found", "binding"})
            self.assertEqual((data["coordinate_id"], data["found"], data["binding"]), (coordinate, True, binding))
            for field in ("head_acceptance", "policy_id", "root", "read_cut", "current_health"):
                self.assertEqual(data[field], whole[field])
            self.assertEqual(result["outcomes"]["publication"], "NOT_PUBLISHED")
        # Same logical key is not the same coordinate across scope/partition.
        different_scope = copy.deepcopy(whole["bindings"][0]["coordinate"])
        different_scope["scope"]["name"] = ["staging"]
        different_partition = copy.deepcopy(whole["bindings"][0]["coordinate"])
        different_partition["partition"] = dict(
            space_revision_id="partition_space:sha256:" + "1" * 64,
            values={"day": {"tag": "text", "value": "today"}},
        )
        missing = [absent, content_id("asset_coordinate", different_scope), content_id("asset_coordinate", different_partition)]
        for coordinate in missing:
            data = lookup(coordinate)["data"]
            self.assertEqual((data["coordinate_id"], data["found"], data["binding"]), (coordinate, False, None))
        self.assertEqual(before, self.application_state(full=True))
        self.assertEqual(raw, (self.workspace / "metadata.sqlite").read_bytes())
        self.assertFalse(self.marker.exists())

        held, ready = self.direct("before-accept", prepared["candidate_id"], "command:r128:" + "e" * 32, paused=True)
        try:
            self.assertEqual(ready["state"], "OWNER_HELD")
            held_before = self.application_state(full=True)
            self.assertTrue(lookup(ids[0])["data"]["found"])
            self.assertFalse(lookup(absent)["data"]["found"])
            self.assertEqual(held_before, self.application_state(full=True))
        finally:
            output, error = held.communicate(input="release\n", timeout=20)
        self.assertEqual(held.returncode, 7, output + error)

        policy["revision"] = "2"
        self.native("asset", "activate-policy", write=dict(expected_parent=whole["head_acceptance"], policy=policy))
        current = self.native("asset", "published")["data"]
        self.assertEqual(current["root"], whole["root"])
        before = self.application_state(full=True)
        for coordinate in (ids[0], absent):
            self.assertEqual(lookup(coordinate, whole["head_acceptance"], expected=7)["error"]["code"], "STALE_CURSOR")
            self.assertEqual(lookup(coordinate, current["head_acceptance"])["data"]["head_acceptance"], current["head_acceptance"])
        self.assertEqual(before, self.application_state(full=True))

        # A fresh accepted source version changes the map as well as the event.
        self.asset_name = "answer"
        replacement = self.produce("    return 2", 11)
        proposal = self.native("asset", "prepare-publication", write=dict(
            expected_parent=current["head_acceptance"],
            materializations=[replacement["record_id"]], removals=[],
        ))["data"]
        self.native("asset", "accept", proposal["candidate_id"])
        changed = self.native("asset", "published")["data"]
        self.assertNotEqual(changed["root"], current["root"])
        before = self.application_state(full=True)
        self.assertEqual(lookup(absent, current["head_acceptance"], expected=7)["error"]["code"], "STALE_CURSOR")
        self.assertFalse(lookup(absent, changed["head_acceptance"])["data"]["found"])
        self.assertEqual(before, self.application_state(full=True))

    def test_lookup_genesis_and_invalid_selectors_do_not_mutate(self):
        coordinate = dict(asset_key_id=content_id("asset_key", dict(namespace="demo", path=["unpublished"])), scope=self.scope, partition=None)
        coordinate_id = content_id("asset_coordinate", coordinate)
        before = self.application_state(full=True)
        whole = self.native("asset", "published")["data"]
        data = self.native("asset", "published", selectors=["--coordinate", coordinate_id])["data"]
        self.assertEqual((data["found"], data["binding"], data["root"]), (False, None, whole["root"]))
        invalid = [["--coordinate", value] for value in (
            "", "--json", coordinate["asset_key_id"], "asset_coordinate:sha256:" + "A" * 64,
            "界" * 10_000, '{"nested":' * 100, coordinate_id + "x",
        )] + [
            ["--coordinate"], ["--coordinate", coordinate_id, "--coordinate", coordinate_id],
            ["--coordinate", coordinate_id, "--limit", "1"],
            ["--coordinate", coordinate_id, "--after", coordinate_id],
            ["--coordinate", coordinate_id, "--head", "--json"],
        ]
        for selectors in invalid:
            with self.subTest(selectors=selectors):
                result = self.native("asset", "published", selectors=selectors, expected=2)
                self.assertIn(result["error"]["code"], ("PUBLICATION_SELECTOR", "INVALID_ARGUMENTS"))
        self.native("asset", "capture", "unused", selectors=["--coordinate", coordinate_id], expected=2)
        self.assertEqual(before, self.application_state(full=True))

    def test_historical_selectors_validate_before_profile_or_snapshot_access(self):
        coordinate = "asset_coordinate:sha256:" + "1" * 64
        event = "acceptance:r128:" + "1" * 32
        before = self.application_state(full=True)
        self.profile = self.root / "no-profile"
        invalid = [
            ["--at"], ["--at", event],
            ["--coordinate", coordinate, "--at"],
            ["--coordinate", coordinate, "--at", event, "--at", event],
        ]
        invalid += [["--coordinate", coordinate, "--at", bad] for bad in (
            "", "--json", "command:r128:" + "1" * 32, coordinate,
            "acceptance:r128:" + "A" * 32, "界" * 10_000, event + "x",
        )]
        invalid += [["--coordinate", coordinate, "--at", event, flag, value]
                    for flag, value in (("--head", event), ("--limit", "1"), ("--after", coordinate))]
        invalid += [["--at", bad, "--limit", "1"] for bad in (
            "", "--json", "command:r128:" + "1" * 32, coordinate,
            "acceptance:r128:" + "A" * 32, "界" * 10_000, event + "x",
        )]
        invalid += [
            ["--at", event, "--after", coordinate],
            ["--at", event, "--limit", "0"],
            ["--at", event, "--limit", "1", "--head", event],
            ["--at", event, "--limit", "1", "--at", event],
            ["--at", event, "--limit", "1", "--limit", "1"],
            ["--at", event, "--limit", "1", "--after", coordinate, "--after", coordinate],
            ["--at", event, "--limit", "1", "--after", "bad"],
        ]
        invalid += [["--at", event, "--limit", value] for value in (
            "-1", "01", "+1", "1.0", "x", "184467440737095516160",
        )]
        for selectors in invalid:
            with self.subTest(selectors=selectors):
                result = self.native("asset", "published", selectors=selectors, expected=2)
                self.assertIn(result["error"]["code"], ("PUBLICATION_SELECTOR", "INVALID_ARGUMENTS"))
        for action in ("capture", "activate-policy", "prepare-publication", "accept", "inspect", "list"):
            self.native("asset", action, None if action == "list" else "unused", selectors=["--at", event], expected=2)
        self.assertEqual(before, self.application_state(full=True))

    def test_historical_native_corruption_and_original_birth_cut(self):
        self.paged_publication_fixture()
        old = self.native("asset", "published")["data"]
        self.asset_name = "answer"
        replacement = self.produce("    return 2", 11)
        proposal = self.native("asset", "prepare-publication", write=dict(
            expected_parent=old["head_acceptance"], materializations=[replacement["record_id"]], removals=[],
        ))["data"]
        self.native("asset", "accept", proposal["candidate_id"])
        current = self.native("asset", "published")["data"]
        self.source.unlink()
        original = self.workspace
        event = old["head_acceptance"]
        with database(original / "metadata.sqlite") as c:
            sequence = c.execute("SELECT committed_sequence FROM accepted_events WHERE event_id=?", (event,)).fetchone()[0]
            record = json.loads(c.execute("SELECT canonical_body FROM records WHERE record_id=?", (event,)).fetchone()[0])
            parent = record["parent_event"]
            candidate = record["candidate_id"]
            validation = c.execute("SELECT record_id FROM records WHERE domain='publication_validation' AND created_sequence<=? ORDER BY created_sequence DESC LIMIT 1", (sequence,)).fetchone()[0]
            leaves = [(rid, json.loads(body)) for rid, body in c.execute("SELECT record_id,canonical_body FROM records WHERE domain='publication_node'") if json.loads(body).get("binding") in old["bindings"]]
            # Old answer leaf is unique to the historical map; a different leaf
            # tests full-map verification outside the requested coordinate.
            old_unique = next(rid for rid, body in leaves if body["binding"] not in current["bindings"])
            other_leaf = next(rid for rid, body in leaves if rid != old_unique)
        coordinate = content_id("asset_coordinate", next(b["coordinate"] for b in old["bindings"] if b not in current["bindings"]))
        cases = ("index", "record", "fact", "parent", "self-parent", "candidate", "validation", "root", "outside-leaf", "old-leaf-birth", "validation-birth", "future-index", "alias-index")
        for mode in cases:
            with self.subTest(mode=mode):
                self.workspace = self.root / ("history-corrupt-" + mode)
                shutil.copytree(original, self.workspace)
                with database(self.workspace / "metadata.sqlite") as c:
                    if mode == "index":
                        c.execute("DELETE FROM accepted_events WHERE event_id=?", (event,))
                    elif mode in ("record", "parent", "candidate", "validation", "root", "outside-leaf"):
                        target = {"record": event, "parent": parent, "candidate": candidate,
                                  "validation": validation, "root": old["root"]["record_id"], "outside-leaf": other_leaf}[mode]
                        c.execute("DELETE FROM records WHERE record_id=?", (target,))
                    elif mode == "fact":
                        c.execute("UPDATE facts SET body_digest=? WHERE sequence=?", ("sha256:" + "f" * 64, sequence))
                    elif mode == "self-parent":
                        record["parent_event"] = event
                        raw, digest = self.encoded(record)
                        c.execute("UPDATE records SET canonical_body=?,body_digest=? WHERE record_id=?", (raw, digest, event))
                        c.execute("UPDATE accepted_events SET parent_event=? WHERE event_id=?", (event, event))
                    elif mode == "old-leaf-birth":
                        c.execute("UPDATE records SET created_sequence=? WHERE record_id=?", (sequence + 1, old_unique))
                    elif mode == "validation-birth":
                        c.execute("UPDATE records SET created_sequence=? WHERE record_id=?", (sequence + 1, validation))
                    elif mode == "future-index":
                        c.execute("UPDATE accepted_events SET committed_sequence=? WHERE event_id=?", (int(current["read_cut"]) + 1, event))
                    else:
                        c.execute("UPDATE accepted_events SET event_id=? WHERE event_id=?", ("acceptance:r128:" + "f" * 32, event))
                before = self.application_state(full=True)
                raw = (self.workspace / "metadata.sqlite").read_bytes()
                selected = "acceptance:r128:" + "f" * 32 if mode == "alias-index" else event
                for key in (coordinate, "asset_coordinate:sha256:" + "f" * 64):
                    result = self.native("asset", "published", selectors=["--coordinate", key, "--at", selected], expected=(2, 10))
                    self.assertEqual(result["error"]["code"], "CONTEXT_NOT_AT_CUT" if mode == "future-index" else "CORRUPT_STORE")
                for after in (None, content_id("asset_coordinate", old["bindings"][-1]["coordinate"]), "asset_coordinate:sha256:" + "f" * 64):
                    selectors = ["--at", selected, "--limit", "1"]
                    if after is not None:
                        selectors += ["--after", after]
                    result = self.native("asset", "published", selectors=selectors, expected=(2, 10))
                    self.assertEqual(result["error"]["code"], "CONTEXT_NOT_AT_CUT" if mode == "future-index" else "CORRUPT_STORE")
                self.assertEqual(before, self.application_state(full=True))
                self.assertEqual(raw, (self.workspace / "metadata.sqlite").read_bytes())
        # A later-only damaged leaf is not evidence against the old accepted map.
        # Conversely, this historical success makes no current-head health claim.
        self.workspace = self.root / "history-current-only-corrupt"
        shutil.copytree(original, self.workspace)
        with database(self.workspace / "metadata.sqlite") as c:
            newer = next(b for b in current["bindings"] if b not in old["bindings"])
            leaf = next(rid for rid, body in c.execute("SELECT record_id,canonical_body FROM records WHERE domain='publication_node'") if json.loads(body).get("binding") == newer)
            c.execute("DELETE FROM records WHERE record_id=?", (leaf,))
        before = self.application_state(full=True)
        data = self.native("asset", "published", selectors=["--coordinate", coordinate, "--at", event])["data"]
        self.assertEqual(data["root"], old["root"])
        self.assertEqual(data["current_health"], "NOT_EVALUATED")
        data = self.native("asset", "published", selectors=["--at", event, "--limit", "3"])["data"]
        self.assertEqual(data["bindings"], old["bindings"])
        self.assertEqual(data["current_health"], "NOT_EVALUATED")
        self.assertEqual(self.native("asset", "published", expected=10)["error"]["code"], "CORRUPT_STORE")
        self.assertEqual(before, self.application_state(full=True))
        self.workspace = original

    def test_bounded_pages_are_source_free_head_pinned_and_passive(self):
        policy, prepared = self.paged_publication_fixture()
        self.source.unlink()
        whole = self.native("asset", "published")["data"]
        self.assertNotIn("complete", whole)  # unpaged wire shape is unchanged
        before = self.application_state(full=True)
        raw = (self.workspace / "metadata.sqlite").read_bytes()
        bindings = []
        selector = ["--limit", "1"]
        for index in range(3):
            page = self.native("asset", "published", selectors=selector)["data"]
            self.assertNotIn("page_mode", page)
            self.assertNotIn("publication_cut", page)
            for name in ("head_acceptance", "policy_id", "root", "read_cut", "current_health"):
                self.assertEqual(page[name], whole[name])
            self.assertEqual(len(page["bindings"]), 1)
            self.assertEqual(page["complete"], index == 2)
            bindings += page["bindings"]
            if index < 2:
                self.assertEqual(page["next_after"], content_id("asset_coordinate", bindings[-1]["coordinate"]))
                selector = ["--limit", "1", "--after", page["next_after"], "--head", page["head_acceptance"]]
            else:
                self.assertIsNone(page["next_after"])
        self.assertEqual(bindings, whole["bindings"])
        last = content_id("asset_coordinate", bindings[-1]["coordinate"])
        end = self.native("asset", "published", selectors=["--limit", "1", "--after", last, "--head", whole["head_acceptance"]])["data"]
        self.assertEqual((end["bindings"], end["complete"], end["next_after"]), ([], True, None))
        all_page = self.native("asset", "published", selectors=["--limit", "3", "--head", whole["head_acceptance"]])["data"]
        self.assertEqual(all_page["bindings"], whole["bindings"])
        self.assertTrue(all_page["complete"])
        self.assertIsNone(all_page["next_after"])
        self.assertEqual(before, self.application_state(full=True))
        self.assertEqual(raw, (self.workspace / "metadata.sqlite").read_bytes())
        self.assertFalse(self.marker.exists())
        unknown = self.native("asset", "published", selectors=["--limit", "1", "--after", "asset_coordinate:sha256:" + "f" * 64, "--head", whole["head_acceptance"]], expected=2)
        self.assertEqual(unknown["error"]["code"], "PUBLICATION_CURSOR_NOT_FOUND")
        self.assertEqual(before, self.application_state(full=True))

        # Snapshot must work with a genuinely held writer, without acquiring it.
        held, ready = self.direct("before-accept", prepared["candidate_id"], "command:r128:" + "e" * 32, paused=True)
        self.assertEqual(ready["state"], "OWNER_HELD")
        held_before = self.application_state(full=True)
        self.native("asset", "published", selectors=["--limit", "1"])
        self.assertEqual(held_before, self.application_state(full=True))
        output, error = held.communicate(input="release\n", timeout=20)
        self.assertEqual(held.returncode, 7, output + error)
        self.assertEqual(json.loads(output)["error"]["code"], "STALE_PARENT_ACCEPTANCE")

        # A legitimate policy successor retains the root, but invalidates pins.
        policy["revision"] = "2"
        self.native("asset", "activate-policy", write=dict(expected_parent=whole["head_acceptance"], policy=policy))
        current = self.native("asset", "published")["data"]
        self.assertEqual(current["root"], whole["root"])
        self.assertNotEqual(current["head_acceptance"], whole["head_acceptance"])
        stale_before = self.application_state(full=True)
        stale = self.native("asset", "published", selectors=selector, expected=7)
        self.assertEqual(stale["error"]["code"], "STALE_CURSOR")
        self.assertEqual(stale_before, self.application_state(full=True))
        self.native("asset", "published", selectors=["--limit", "1", "--head", current["head_acceptance"]])

    def test_page_selectors_genesis_unknown_cursor_and_no_mutation(self):
        whole = self.native("asset", "published")["data"]
        before = self.application_state(full=True)
        page = self.native("asset", "published", selectors=["--limit", "1"])["data"]
        self.assertEqual(page["root"], whole["root"])
        self.assertEqual((page["bindings"], page["complete"], page["next_after"]), ([], True, None))
        cursor = "asset_coordinate:sha256:" + "f" * 64
        invalid = [
            ["--limit", n] for n in ("0", "-1", "01", "+1", "1.0", "x", "184467440737095516160", "129", "1025")
        ] + [
            ["--limit", "1", "--limit", "1"], ["--limit"],
            ["--after", cursor], ["--head", whole["head_acceptance"]],
            ["--limit", "1", "--after", cursor],
            ["--limit", "1", "--head", "--json"],
            ["--limit", "1", "--after", "bogus", "--head", whole["head_acceptance"]],
            ["--limit", "1", "--after", cursor, "--after", cursor, "--head", whole["head_acceptance"]],
            ["--limit", "1", "--head", whole["head_acceptance"], "--head", whole["head_acceptance"]],
            ["--limit", "1", "--intent", "command:r128:" + "f" * 32], ["unexpected", "--limit", "1"],
        ]
        for selectors in invalid:
            with self.subTest(selectors=selectors):
                result = self.native("asset", "published", selectors=selectors, expected=2)
                self.assertIn(result["error"]["code"], ("INVALID_ARGUMENTS", "PUBLICATION_SELECTOR"))
        unknown = self.native("asset", "published", selectors=["--limit", "1", "--after", cursor, "--head", whole["head_acceptance"]], expected=2)
        self.assertEqual(unknown["error"]["code"], "PUBLICATION_CURSOR_NOT_FOUND")
        self.native("asset", "capture", "unused", selectors=["--limit", "1"], expected=2)
        self.assertEqual(before, self.application_state(full=True))

    def test_page_refuses_corruption_outside_selected_prefix(self):
        self.paged_publication_fixture()
        whole = self.native("asset", "published")["data"]
        self.native("asset", "published", selectors=["--limit", "1"])
        original = self.workspace
        last = whole["bindings"][-1]
        for mode in ("missing", "altered", "future"):
            with self.subTest(mode=mode):
                self.workspace = self.root / ("page-corrupt-" + mode)
                shutil.copytree(original, self.workspace)
                with database(self.workspace / "metadata.sqlite") as c:
                    rows = c.execute("SELECT record_id,canonical_body FROM records WHERE domain='publication_node'").fetchall()
                    leaf = next((rid, body) for rid, body in rows if json.loads(body).get("binding") == last)
                    if mode == "missing":
                        c.execute("DELETE FROM records WHERE record_id=?", (leaf[0],))
                    elif mode == "altered":
                        body = json.loads(leaf[1])
                        body["binding"]["result_id"] = "result:sha256:" + "f" * 64
                        c.execute("UPDATE records SET canonical_body=? WHERE record_id=?", (json.dumps(body, separators=(",", ":"), sort_keys=True).encode(), leaf[0]))
                    else:
                        c.execute("UPDATE records SET created_sequence=999999 WHERE record_id=?", (leaf[0],))
                before = self.application_state(full=True)
                refused = self.native("asset", "published", selectors=["--limit", "1"], expected=10)
                self.assertEqual(refused["error"]["code"], "CORRUPT_STORE")
                # Both a hit outside the damaged last leaf and a miss must
                # revalidate the entire native map, not just a selected path.
                for coordinate in (whole["bindings"][0]["coordinate"], dict(whole["bindings"][0]["coordinate"], scope=dict(self.scope, name=["absent"]))):
                    refused = self.native("asset", "published", selectors=["--coordinate", content_id("asset_coordinate", coordinate)], expected=10)
                    self.assertEqual(refused["error"]["code"], "CORRUPT_STORE")
                self.assertEqual(before, self.application_state(full=True))
        self.workspace = original

    def direct(self, mode, candidate, intent, *, paused=False):
        args = [
            str(self.api),
            mode,
            str(self.profile),
            str(self.workspace),
            intent,
            candidate,
        ]
        if not paused:
            result = subprocess.run(args, capture_output=True, text=True, timeout=20)
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=args,
                    exit_code=result.returncode,
                    stdout=result.stdout,
                    stderr=result.stderr,
                )
            )
            return result
        process = subprocess.Popen(
            args,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def cleanup():
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)

        self.addCleanup(cleanup)
        self.assertTrue(
            select.select([process.stdout], [], [], 20)[0],
            "direct Rust readiness timeout",
        )
        ready = process.stdout.readline()
        self.assertTrue(
            ready,
            process.stderr.read()
            if process.poll() is not None
            else "missing readiness",
        )
        self.observations.append(
            dict(case=self.id(), argv=args, ready=json.loads(ready), pid=process.pid)
        )
        return process, json.loads(ready)

    def test_direct_rust_stale_owner_collision_and_commit_ack_recovery(self):
        materialized, _, _, accepted, _ = self.bootstrap()
        request = dict(
            expected_parent=accepted["event_id"],
            materializations=[materialized["record_id"]],
            removals=[],
        )
        candidate = self.native("asset", "prepare-publication", write=request)["data"][
            "candidate_id"
        ]
        intent = "command:r128:" + "9" * 32
        before = self.application_state()
        stale = self.direct("stale-stamp", candidate, intent)
        self.assertNotEqual(stale.returncode, 0)
        self.assertEqual(json.loads(stale.stdout)["error"]["code"], "STALE_OWNER")
        self.assertEqual(before, self.application_state())
        # Actual durable owner generation changes after the public Rust handle opened.
        held, _ = self.direct("before-accept", candidate, intent, paused=True)
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute("UPDATE workspace_header SET generation=generation+1")
        output, error = held.communicate(input="release\n", timeout=20)
        self.assertNotEqual(held.returncode, 0, output + error)
        self.assertEqual(json.loads(output)["error"]["code"], "STALE_OWNER")
        self.assertEqual(before, self.application_state())
        committed, ready = self.direct("after-commit", candidate, intent, paused=True)
        self.assertEqual(ready["state"], "COMMITTED_WITHOUT_ACK")
        with database(self.workspace / "metadata.sqlite") as connection:
            original = json.loads(
                connection.execute(
                    "SELECT receipt_body FROM intents WHERE intent_id=?", (intent,)
                ).fetchone()[0]
            )
        committed.kill()
        committed.wait(timeout=5)
        durable = self.application_state()
        replay = self.direct("accept", candidate, intent)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], original)
        self.assertEqual(durable, self.application_state())
        request["expected_parent"] = original["event_id"]
        successor = self.native("asset", "prepare-publication", write=request)["data"][
            "candidate_id"
        ]
        collided = self.direct("accept", successor, intent)
        self.assertEqual(
            json.loads(collided.stdout)["error"]["code"], "INTENT_COLLISION"
        )
        later = self.native("asset", "accept", successor)["data"]
        replay = self.direct("accept", candidate, intent)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], original)
        self.assertEqual(
            self.native("asset", "published")["data"]["head_acceptance"],
            later["event_id"],
        )

    def test_publication_transaction_fault_rolls_back_records_head_and_receipt(self):
        materialized, _, _, accepted, _ = self.bootstrap()
        prepared = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=accepted["event_id"],
                materializations=[materialized["record_id"]],
                removals=[],
            ),
        )["data"]
        intent = "command:r128:" + "9" * 32
        for event, install, remove in (
            (
                "ACCEPTED_EVENT_UNIQUE_CONSTRAINT_ROLLBACK",
                "CREATE UNIQUE INDEX publication_abort ON accepted_events(reason) WHERE reason='PUBLISH'",
                "DROP INDEX publication_abort",
            ),
            (
                "FINAL_WORKSPACE_PROJECTION_ROLLBACK",
                # Store disables triggers. Make the already-persisted row and
                # the attempted projection share one unique key. Closing the
                # old row's interval cannot trip this index; insertion can.
                "CREATE UNIQUE INDEX publication_abort ON read_projection_versions(entity_key) "
                "WHERE projection_name='metadata' AND projection_version='1' "
                "AND entity_key='workspace' AND valid_from IN ({anchor}, {next_cut})",
                "DROP INDEX publication_abort",
            ),
        ):
            with self.subTest(event=event):
                held, _ = self.direct(
                    "before-accept", prepared["candidate_id"], intent, paused=True
                )
                before = self.application_state(full=True)
                # Inject after catalogue admission, not on initial store open.
                with database(self.workspace / "metadata.sqlite") as connection:
                    cut = connection.execute(
                        "SELECT last_sequence FROM workspace_header WHERE singleton=1"
                    ).fetchone()[0]
                    anchor = connection.execute(
                        "SELECT valid_from FROM read_projection_versions "
                        "WHERE projection_name='metadata' AND projection_version='1' "
                        "AND entity_key='workspace' AND valid_to IS NULL"
                    ).fetchone()[0]
                    self.assertLessEqual(anchor, cut)
                    connection.execute(install.format(anchor=anchor, next_cut=cut + 1))
                try:
                    output, error = held.communicate(input="release\n", timeout=20)
                    self.assertNotEqual(held.returncode, 0, output + error)
                    self.assertEqual(json.loads(output)["error"]["code"], "STORAGE_IO")
                    self.observations.append(
                        dict(
                            case=self.id(),
                            event=event,
                            exit_code=held.returncode,
                            stdout=output,
                            stderr=error,
                        )
                    )
                    self.assertEqual(before, self.application_state(full=True))
                    with database(self.workspace / "metadata.sqlite") as connection:
                        self.assertEqual(
                            connection.execute(
                                "SELECT count(*) FROM intents WHERE intent_id=?", (intent,)
                            ).fetchone()[0],
                            0,
                        )
                finally:
                    with database(self.workspace / "metadata.sqlite") as connection:
                        connection.execute(remove)
        recovered = self.direct("accept", prepared["candidate_id"], intent)
        self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
        self.assertEqual(
            self.native("asset", "published")["data"]["head_acceptance"],
            json.loads(recovered.stdout)["data"]["event_id"],
        )

    def test_public_decimal_counter_transition_deduplication_and_replay(self):
        materialized, _, _, accepted, _ = self.bootstrap()
        # Reach the real accepted-event 9->10 transition through native commits,
        # without substituting or resealing counter state.
        while True:
            with database(self.workspace / "metadata.sqlite") as connection:
                count = connection.execute(
                    "SELECT accepted_event_count FROM workspace_header"
                ).fetchone()[0]
            if count == 9:
                break
            self.assertLess(count, 9)
            prepared = self.native(
                "asset",
                "prepare-publication",
                write=dict(
                    expected_parent=accepted["event_id"],
                    materializations=[materialized["record_id"]],
                    removals=[],
                ),
            )["data"]
            accepted = self.native("asset", "accept", prepared["candidate_id"])["data"]
        prepared = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=accepted["event_id"],
                materializations=[materialized["record_id"]],
                removals=[],
            ),
        )["data"]
        original_workspace = self.workspace
        self.workspace = self.root / "boundary-oracle"
        shutil.copytree(original_workspace, self.workspace)
        intent = "command:r128:" + "9" * 32
        successful = self.direct("accept", prepared["candidate_id"], intent)
        self.assertEqual(
            successful.returncode, 0, successful.stdout + successful.stderr
        )
        receipt = json.loads(successful.stdout)["data"]
        with database(self.workspace / "metadata.sqlite") as connection:
            sequence = int(receipt["committed_sequence"])
            fact_raw = connection.execute(
                "SELECT canonical_body FROM facts WHERE sequence=?", (sequence,)
            ).fetchone()[0]
            fact = json.loads(fact_raw)
            reply_raw = connection.execute(
                "SELECT receipt_body FROM intents WHERE intent_id=?", (intent,)
            ).fetchone()[0]
            projection = connection.execute(
                "SELECT body FROM read_projection_versions WHERE entity_key='workspace' AND valid_from=?",
                (sequence,),
            ).fetchone()[0]
            sizes = len(fact_raw) + len(reply_raw) + 2 * len(projection)
            for record_id in fact["records"]:
                domain, payload = connection.execute(
                    "SELECT domain,canonical_body FROM records WHERE record_id=?",
                    (record_id,),
                ).fetchone()
                envelope = dict(
                    schema_version=1,
                    record_type=domain,
                    record_id=record_id,
                    payload=json.loads(payload),
                )
                sizes += len(self.encoded(envelope)[0]) + len(payload)
            self.assertEqual(
                connection.execute(
                    "SELECT accepted_event_count FROM workspace_header"
                ).fetchone()[0],
                10,
            )
            # No-change acceptance deduplicates the complete prepared map and
            # validation; only its new acceptance record is installed.
            self.assertEqual(len(fact["records"]), 1)
        replay = self.direct("accept", prepared["candidate_id"], intent)
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], receipt)
        self.observations.append(
            dict(
                case=self.id(),
                transaction_bytes=sizes,
                reply_bytes=len(reply_raw),
                accepted_counter_transition=[9, 10],
            )
        )
        self.workspace = original_workspace

    def test_long_history_public_path_costs_and_current_limit_refusal(self):
        first, _, original_prepared, accepted, original_intent = self.bootstrap()
        original_receipt = copy.deepcopy(accepted)
        second = self.produce('    return int("2")', 11)
        completed = 1
        limit_hit = None
        samples = []
        for index in range(1, 70):
            materialized = first if index % 2 else second
            before = self.application_state()
            start = time.perf_counter()
            prepared = self.native(
                "asset",
                "prepare-publication",
                write=dict(
                    expected_parent=accepted["event_id"],
                    materializations=[materialized["record_id"]],
                    removals=[],
                ),
                expected=(0, 8),
            )
            prepare_seconds = time.perf_counter() - start
            if prepared["error"] is not None:
                self.assertEqual(prepared["error"]["code"], "RESOURCE_LIMIT")
                self.assertEqual(before, self.application_state())
                limit_hit = dict(stage="prepare", completed=completed)
                break
            prior = self.application_state()
            accept_started = time.perf_counter()
            outcome = self.native(
                "asset", "accept", prepared["data"]["candidate_id"], expected=(0, 8)
            )
            accept_seconds = time.perf_counter() - accept_started
            if outcome["error"] is not None:
                self.assertEqual(outcome["error"]["code"], "RESOURCE_LIMIT")
                self.assertEqual(prior, self.application_state())
                limit_hit = dict(stage="accept", completed=completed)
                break
            accepted = outcome["data"]
            completed += 1
            if completed in (2, 8, 16, 32, 64, 70):
                inspection_started = time.perf_counter()
                published = self.native("asset", "published")["data"]
                inspect_seconds = time.perf_counter() - inspection_started
                self.assertEqual(
                    [item["materialization_id"] for item in published["bindings"]],
                    [materialized["record_id"]],
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    counts = {
                        table: connection.execute(
                            "SELECT count(*) FROM " + table
                        ).fetchone()[0]
                        for table in ("records", "facts", "accepted_events")
                    }
                samples.append(
                    dict(
                        completed=completed,
                        prepare_seconds=prepare_seconds,
                        accept_seconds=accept_seconds,
                        inspect_seconds=inspect_seconds,
                        counts=counts,
                        map_entries=1,
                        update="no-change" if index == 1 else "one-member",
                    )
                )
        self.assertGreaterEqual(completed, 16)
        before = self.application_state()
        inspected = self.native("asset", "published", expected=(0, 8))
        if inspected["error"] is not None:
            self.assertEqual(inspected["error"]["code"], "RESOURCE_LIMIT")
        else:
            self.assertEqual(inspected["data"]["head_acceptance"], accepted["event_id"])
        replay = self.native(
            "asset", "accept", original_prepared["candidate_id"], intent=original_intent
        )["data"]
        self.assertEqual(replay, original_receipt)
        self.assertEqual(before, self.application_state())
        # The current finite budget is part of the observed supported envelope;
        # exhausting it must preserve publication state, never auto-raise limits.
        self.observations.append(
            dict(
                case=self.id(),
                public_path_samples=samples,
                completed_publications=completed,
                current_limit_refusal=limit_hit,
                limits=json.loads(self.profile.read_bytes())["limits"],
            )
        )

    def test_multisubject_write_skew_membership_removal_and_release_groups(self):
        values = {}
        for number, (name, value) in enumerate(
            (("a", 0), ("b", 0), ("a", 1), ("b", 1)), 10
        ):
            self.asset_name = name
            values[name, value] = self.produce(f"    return {value}", number)
        coordinates = {
            name: dict(
                asset_key_id=values[name, 0]["payload"]["asset_key_id"],
                scope=self.scope,
                partition=None,
            )
            for name in ("a", "b")
        }
        ids = {
            name: content_id("asset_coordinate", coordinate)
            for name, coordinate in coordinates.items()
        }
        contract = self.native(
            "check",
            "seal",
            write=dict(
                kind="NATIVE_CHECK_CONTRACT_V2",
                revision="1",
                subjects=["left", "right"],
                predicate=dict(
                    kind="INTEGER_SUM_AT_MOST", left="left", right="right", maximum="1"
                ),
            ),
        )["data"]
        self.native("check", "register", write=contract)
        members = sorted(
            [
                dict(
                    coordinate=coordinate,
                    producer_rule=dict(mode="AUTHORIZED_NATIVE_SOURCE_RUNS"),
                )
                for coordinate in coordinates.values()
            ],
            key=lambda item: content_id("asset_coordinate", item["coordinate"]),
        )
        policy = dict(
            kind="NATIVE_PUBLICATION_POLICY_V2",
            revision="1",
            mode="NATIVE_JSON_RESULTS_V1",
            members=members,
            requirements=[
                dict(
                    name="sum",
                    contract_id=contract["record_id"],
                    applies_to=sorted(ids.values()),
                    subjects=dict(left=ids["a"], right=ids["b"]),
                )
            ],
            release_groups=[],
        )
        parent = self.native("asset", "published")["data"]["head_acceptance"]
        activation = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=parent, policy=policy),
        )["data"]
        parent = activation["event_id"]

        def prepare(parent, materials, removals=None, expected=0):
            return self.native(
                "asset",
                "prepare-publication",
                write=dict(
                    expected_parent=parent,
                    materializations=sorted(item["record_id"] for item in materials),
                    removals=removals or [],
                ),
                expected=expected,
            )

        before = self.application_state()
        self.assertEqual(
            prepare(parent, [values["a", 0]], expected=2)["error"]["code"],
            "MISSING_PUBLICATION_MEMBER",
        )
        self.assertEqual(before, self.application_state())
        initial = prepare(parent, [values["a", 0], values["b", 0]])["data"]
        accepted = self.native("asset", "accept", initial["candidate_id"])["data"]
        parent = accepted["event_id"]
        left = prepare(parent, [values["a", 1]])["data"]
        right = prepare(parent, [values["b", 1]])["data"]
        self.assertEqual((left["checks"], right["checks"]), ("PASS", "PASS"))

        def evidence_for(preparation):
            with database(self.workspace / "metadata.sqlite") as connection:
                return [
                    json.loads(
                        connection.execute(
                            "SELECT canonical_body FROM records WHERE record_id=?",
                            (check_id,),
                        ).fetchone()[0]
                    )
                    for check_id in preparation["check_ids"]
                ]

        left_evidence = evidence_for(left)[0]
        right_evidence = evidence_for(right)[0]
        for evidence, a, b in (
            (left_evidence, values["a", 1], values["b", 0]),
            (right_evidence, values["a", 0], values["b", 1]),
        ):
            self.assertEqual(
                evidence["subjects"],
                {
                    role: dict(
                        materialization_id=materialized["record_id"],
                        result_id=materialized["payload"]["result_id"],
                    )
                    for role, materialized in (("left", a), ("right", b))
                },
            )
            self.assertEqual(evidence["contract_id"], contract["record_id"])
            self.assertEqual(
                evidence["context"]["profile_id"],
                json.loads(self.profile.read_bytes())["profile_id"],
            )
        # The two independent candidates both pass against (0,0), but their
        # disjoint writes cannot be merged to the invalid (1,1) vector.
        winner = self.native("asset", "accept", left["candidate_id"])["data"]
        before = self.application_state()
        self.assertEqual(
            self.native("asset", "accept", right["candidate_id"], expected=7)["error"][
                "code"
            ],
            "STALE_PARENT_ACCEPTANCE",
        )
        self.assertEqual(before, self.application_state())
        revalidated = prepare(winner["event_id"], [values["b", 1]])["data"]
        self.assertEqual(revalidated["checks"], "FAIL")
        self.assertNotEqual(right["validation_id"], revalidated["validation_id"])
        self.assertNotEqual(right["check_ids"], revalidated["check_ids"])
        fresh_evidence = evidence_for(revalidated)[0]
        self.assertEqual(
            fresh_evidence["subjects"]["left"], left_evidence["subjects"]["left"]
        )
        self.assertEqual(
            fresh_evidence["subjects"]["right"], right_evidence["subjects"]["right"]
        )
        self.assertGreater(
            int(fresh_evidence["context"]["read_cut"]),
            int(right_evidence["context"]["read_cut"]),
        )
        self.assertEqual(
            self.native("asset", "accept", revalidated["candidate_id"], expected=5)[
                "error"
            ]["code"],
            "REQUIRED_CHECK_NOT_PASS",
        )
        # Required membership cannot disappear by removing a leaf alone.
        self.assertEqual(
            prepare(winner["event_id"], [], [ids["b"]], expected=2)["error"]["code"],
            "MISSING_PUBLICATION_MEMBER",
        )
        grouped = copy.deepcopy(policy)
        grouped["release_groups"] = [
            dict(name="together", members=sorted(ids.values()))
        ]
        group_head = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=winner["event_id"], policy=grouped),
        )["data"]["event_id"]
        before = self.application_state()
        self.assertEqual(
            prepare(group_head, [values["a", 0]], expected=2)["error"]["code"],
            "MISSING_RELEASE_GROUP_MEMBER",
        )
        self.assertEqual(before, self.application_state())
        complete = prepare(group_head, [values["a", 0], values["b", 0]])["data"]
        accepted = self.native("asset", "accept", complete["candidate_id"])["data"]
        # A newly activated required member is a membership phantom to a candidate
        # made under the previous authority, even if its own writes are disjoint.
        pending = prepare(accepted["event_id"], [values["a", 0], values["b", 0]])[
            "data"
        ]
        self.asset_name = "c"
        third = self.produce("    return 0", 14)
        new_coordinate = dict(
            asset_key_id=third["payload"]["asset_key_id"],
            scope=self.scope,
            partition=None,
        )
        enlarged = copy.deepcopy(grouped)
        enlarged["members"].append(
            dict(
                coordinate=new_coordinate,
                producer_rule=dict(mode="AUTHORIZED_NATIVE_SOURCE_RUNS"),
            )
        )
        enlarged["members"].sort(
            key=lambda item: content_id("asset_coordinate", item["coordinate"])
        )
        next_head = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=accepted["event_id"], policy=enlarged),
        )["data"]["event_id"]
        self.assertEqual(
            self.native("asset", "accept", pending["candidate_id"], expected=7)[
                "error"
            ]["code"],
            "STALE_PARENT_ACCEPTANCE",
        )
        self.assertEqual(
            prepare(next_head, [values["a", 0], values["b", 0]], expected=2)["error"][
                "code"
            ],
            "MISSING_PUBLICATION_MEMBER",
        )
        complete = prepare(next_head, [values["a", 0], values["b", 0], third])["data"]
        final = self.native("asset", "accept", complete["candidate_id"])["data"]
        self.assertEqual(len(self.native("asset", "published")["data"]["bindings"]), 3)
        self.assertEqual(
            self.native("asset", "published")["data"]["head_acceptance"],
            final["event_id"],
        )
        contraction = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=final["event_id"], policy=grouped),
        )["data"]
        removed = prepare(
            contraction["event_id"],
            [values["a", 0], values["b", 0]],
            [content_id("asset_coordinate", new_coordinate)],
        )["data"]
        removed_head = self.native("asset", "accept", removed["candidate_id"])["data"]
        bindings = self.native("asset", "published")["data"]["bindings"]
        self.assertEqual(
            sorted(item["materialization_id"] for item in bindings),
            sorted([values["a", 0]["record_id"], values["b", 0]["record_id"]]),
        )
        before = self.application_state()
        self.assertEqual(
            prepare(removed_head["event_id"], [third], expected=2)["error"]["code"],
            "UNDECLARED_PUBLICATION_MEMBER",
        )
        self.assertEqual(before, self.application_state())

    @staticmethod
    def encoded(value):
        raw = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
        return raw, "sha256:" + hashlib.sha256(raw).hexdigest()

    def test_acceptance_body_cannot_select_another_candidate_while_journal_is_unchanged(
        self,
    ):
        _, _, _, accepted, _ = self.bootstrap()
        wrong = self.produce("    return 1", 11)
        rejected = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=accepted["event_id"],
                materializations=[wrong["record_id"]],
                removals=[],
            ),
        )["data"]
        self.assertEqual(rejected["checks"], "FAIL")
        with database(self.workspace / "metadata.sqlite") as connection:
            body = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (accepted["event_id"],),
                ).fetchone()[0]
            )
            body["candidate_id"] = rejected["candidate_id"]
            raw, digest = self.encoded(body)
            connection.execute(
                "UPDATE records SET canonical_body=?,body_digest=? WHERE record_id=?",
                (raw, digest, accepted["event_id"]),
            )
            connection.execute(
                "UPDATE accepted_events SET candidate_id=? WHERE event_id=?",
                (rejected["candidate_id"], accepted["event_id"]),
            )
        self.assertEqual(
            self.native("asset", "published", expected=10)["error"]["code"],
            "CORRUPT_STORE",
        )

    def test_rehashed_acceptance_receipt_substitution_cannot_be_replayed(self):
        _, _, prepared, _, intent = self.bootstrap()
        with database(self.workspace / "metadata.sqlite") as connection:
            receipt = json.loads(
                connection.execute(
                    "SELECT receipt_body FROM intents WHERE intent_id=?", (intent,)
                ).fetchone()[0]
            )
            receipt["event_id"] = "acceptance:r128:" + "f" * 32
            raw, digest = self.encoded(receipt)
            connection.execute(
                "UPDATE intents SET receipt_body=?,receipt_digest=? WHERE intent_id=?",
                (raw, digest, intent),
            )
        self.assertEqual(
            self.native(
                "asset", "accept", prepared["candidate_id"], intent=intent, expected=10
            )["error"]["code"],
            "CORRUPT_STORE",
        )

    def test_missing_historical_acceptance_or_validation_refuses_passive_read_without_mutation(
        self,
    ):
        _, _, prepared, accepted, intent = self.bootstrap()
        original = self.workspace
        with database(original / "metadata.sqlite") as connection:
            validation = connection.execute(
                "SELECT record_id FROM records WHERE domain='publication_validation' LIMIT 1"
            ).fetchone()[0]
            genesis, genesis_candidate = connection.execute(
                "SELECT event_id,candidate_id FROM accepted_events WHERE reason='GENESIS'"
            ).fetchone()
            root = connection.execute(
                "SELECT record_id FROM records WHERE domain='publication_root' ORDER BY created_sequence DESC LIMIT 1"
            ).fetchone()[0]
            node = connection.execute(
                "SELECT record_id FROM records WHERE domain='publication_node' LIMIT 1"
            ).fetchone()[0]
        for label, record_id in (
            ("parent", prepared["parent_event"]),
            ("validation", validation),
            ("genesis", genesis),
            ("genesis-candidate", genesis_candidate),
            ("root", root),
            ("node", node),
            ("future-parent", prepared["parent_event"]),
            ("self-parent", accepted["event_id"]),
        ):
            with self.subTest(missing=label):
                self.workspace = self.root / ("missing-" + label)
                shutil.copytree(original, self.workspace)
                with database(self.workspace / "metadata.sqlite") as connection:
                    if label == "future-parent":
                        # Reach the strict older-cut gate: all parent bytes and
                        # journal references stay intact, but its claimed birth
                        # is now at the child's sequence rather than before it.
                        connection.execute(
                            "UPDATE records SET created_sequence=? WHERE record_id=?",
                            (int(accepted["committed_sequence"]), record_id),
                        )
                    elif label == "self-parent":
                        body = json.loads(
                            connection.execute(
                                "SELECT canonical_body FROM records WHERE record_id=?",
                                (record_id,),
                            ).fetchone()[0]
                        )
                        body["parent_event"] = record_id
                        raw, digest = self.encoded(body)
                        connection.execute(
                            "UPDATE records SET canonical_body=?,body_digest=? WHERE record_id=?",
                            (raw, digest, record_id),
                        )
                        connection.execute(
                            "UPDATE accepted_events SET parent_event=? WHERE event_id=?",
                            (record_id, record_id),
                        )
                    else:
                        connection.execute(
                            "DELETE FROM records WHERE record_id=?", (record_id,)
                        )
                before = {
                    path.name: path.read_bytes()
                    for path in self.workspace.iterdir()
                    if path.is_file()
                }
                self.assertEqual(
                    self.native("asset", "published", expected=10)["error"]["code"],
                    "CORRUPT_STORE",
                )
                self.assertEqual(
                    self.native("asset", "published", selectors=["--limit", "1"], expected=10)["error"]["code"],
                    "CORRUPT_STORE",
                )
                self.assertEqual(
                    self.native("asset", "published", selectors=["--coordinate", content_id("asset_coordinate", dict(
                        asset_key_id=content_id("asset_key", dict(namespace="demo", path=["absent"])),
                        scope=self.scope, partition=None,
                    ))], expected=10)["error"]["code"],
                    "CORRUPT_STORE",
                )
                after = {
                    path.name: path.read_bytes()
                    for path in self.workspace.iterdir()
                    if path.is_file()
                }
                self.assertEqual(before, {name: after[name] for name in before})
                self.assertLessEqual(
                    set(after) - set(before),
                    {"metadata.sqlite-wal", "metadata.sqlite-shm"},
                )
                self.assertEqual(after.get("metadata.sqlite-wal", b""), b"")

                def application_state():
                    with database(self.workspace / "metadata.sqlite") as connection:
                        return {
                            **{
                                table: connection.execute(
                                    "SELECT * FROM " + table + " ORDER BY 1"
                                ).fetchall()
                                for table in (
                                    "records",
                                    "candidates",
                                    "accepted_events",
                                )
                            },
                            "head": connection.execute(
                                "SELECT head_acceptance,record_count,accepted_event_count FROM workspace_header"
                            ).fetchall(),
                        }

                application = application_state()
                self.assertEqual(
                    self.native(
                        "asset",
                        "accept",
                        prepared["candidate_id"],
                        intent=intent,
                        expected=10,
                    )["error"]["code"],
                    "CORRUPT_STORE",
                )
                # Owner acquisition bookkeeping is allowed; publication state is not.
                self.assertEqual(application, application_state())
        self.workspace = original
        self.assertEqual(
            self.native("asset", "published")["data"]["head_acceptance"],
            accepted["event_id"],
        )

    def test_populated_prepublication_store_refuses_current_reader_and_writer_unchanged(
        self,
    ):
        receipt = json.loads(
            (
                fixture.ROOT
                / "qualification/progress/LF-T011/g2-asset-checks-clean-v2/receipt.json"
            ).read_bytes()
        )
        self.assertTrue(receipt["checks_passed"])
        artifact = next(item for item in receipt["binaries"] if item["name"] == "flow")
        archived = fixture.ROOT / artifact["path"]
        self.assertEqual(archived.stat().st_size, artifact["size_bytes"])
        self.assertEqual(
            hashlib.sha256(archived.read_bytes()).hexdigest(), artifact["sha256"]
        )
        reader = self.root / "prepublication-flow"
        shutil.copyfile(archived, reader)
        reader.chmod(0o700)
        current = self.flow
        self.flow = reader
        self.workspace = self.root / "prepublication-workspace"
        args = [
            str(reader),
            "init",
            "--workspace",
            str(self.workspace),
            "--profile",
            str(self.profile),
            "--candidate-profile",
            "--intent",
            "command:r128:" + "a" * 32,
            "--json",
        ]
        initialized = subprocess.run(args, capture_output=True, text=True, timeout=20)
        self.observations.append(
            dict(
                case=self.id(),
                argv=list(args),
                exit_code=initialized.returncode,
                stdout=initialized.stdout,
                stderr=initialized.stderr,
            )
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertGreater(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                0,
            )
            self.assertGreater(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='result'"
                ).fetchone()[0],
                0,
            )
        descriptor = json.loads((self.workspace / "format.json").read_bytes()[5:])
        self.assertEqual(
            descriptor["ddl_source_digest"],
            "sha256:"
            + hashlib.sha256(
                (
                    fixture.ROOT / "tests/fixtures/store/pre-publication-schema.sql"
                ).read_bytes()
            ).hexdigest(),
        )
        self.source.unlink()
        old = self.call("inspect")
        self.assertEqual(old.returncode, 0, old.stdout + old.stderr)
        before = {
            path.relative_to(self.workspace).as_posix(): path.read_bytes()
            for path in self.workspace.rglob("*")
            if path.is_file()
        }
        self.flow = current
        for operation in ("inspect", "init"):
            args[0], args[1] = str(current), operation
            refused = subprocess.run(args, capture_output=True, text=True, timeout=20)
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=list(args),
                    exit_code=refused.returncode,
                    stdout=refused.stdout,
                    stderr=refused.stderr,
                )
            )
            self.assertNotEqual(refused.returncode, 0, refused.stdout + refused.stderr)
            self.assertEqual(
                json.loads(refused.stdout)["error"]["code"], "UNSUPPORTED_STORE_SCHEMA"
            )
            self.assertEqual(
                before,
                {
                    path.relative_to(self.workspace).as_posix(): path.read_bytes()
                    for path in self.workspace.rglob("*")
                    if path.is_file()
                },
            )
        self.flow = reader
        reopened = self.call("inspect")
        self.assertEqual(reopened.returncode, 0, reopened.stdout + reopened.stderr)
        self.assertEqual(
            json.loads(old.stdout)["data"], json.loads(reopened.stdout)["data"]
        )
        self.flow = current

    def test_consistently_rewritten_acceptance_request_digest_is_not_operation_authority(
        self,
    ):
        _, _, _, accepted, intent = self.bootstrap()
        forged = "sha256:" + "f" * 64
        with database(self.workspace / "metadata.sqlite") as connection:
            body = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (accepted["event_id"],),
                ).fetchone()[0]
            )
            body["intent_payload_digest"] = forged
            raw, digest = self.encoded(body)
            connection.execute(
                "UPDATE records SET canonical_body=?,body_digest=? WHERE record_id=?",
                (raw, digest, accepted["event_id"]),
            )
            connection.execute(
                "UPDATE accepted_events SET request_digest=? WHERE event_id=?",
                (forged, accepted["event_id"]),
            )
            connection.execute(
                "UPDATE intents SET request_digest=? WHERE intent_id=?",
                (forged, intent),
            )
        self.assertEqual(
            self.native("asset", "published", expected=10)["error"]["code"],
            "CORRUPT_STORE",
        )

    def test_preparation_request_is_reconstructed_from_immutable_candidate_inputs(self):
        _, _, prepared, _, _ = self.bootstrap()
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE intents SET request_digest=? WHERE intent_id=?",
                ("sha256:" + "f" * 64, prepared["intent_id"]),
            )
        self.assertEqual(
            self.native("asset", "published", expected=10)["error"]["code"],
            "CORRUPT_STORE",
        )

    def test_candidate_projection_and_borrowed_journal_receipt_are_not_authority(self):
        _, _, prepared, accepted, _ = self.bootstrap()
        with database(self.workspace / "metadata.sqlite") as connection:
            empty = content_id(
                "publication_root",
                dict(format="ASSET_RADIX_V1", node_id=None, entry_count="0"),
            )
            connection.execute(
                "UPDATE candidates SET publication_root_id=? WHERE candidate_id=?",
                (empty, prepared["candidate_id"]),
            )
        self.assertEqual(
            self.native("asset", "published", expected=10)["error"]["code"],
            "CORRUPT_STORE",
        )
        # Restore only this intentionally corrupted projection, then exercise the
        # distinct fact/operation/sequence join with an otherwise valid receipt.
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE candidates SET publication_root_id=? WHERE candidate_id=?",
                (accepted["root_id"], prepared["candidate_id"]),
            )
            raw = connection.execute(
                "SELECT canonical_body FROM facts WHERE sequence=?",
                (int(accepted["committed_sequence"]),),
            ).fetchone()[0]
            fact = json.loads(raw)
            fact["receipt"] = copy.deepcopy(prepared)
            raw, digest = self.encoded(fact)
            connection.execute(
                "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                (raw, digest, int(accepted["committed_sequence"])),
            )
        self.assertEqual(
            self.native("asset", "published", expected=10)["error"]["code"],
            "CORRUPT_STORE",
        )

    def test_stale_parent_weaker_candidate_policy_and_missing_native_source_proof_refuse(
        self,
    ):
        materialized, _, _, accepted, _ = self.bootstrap()
        request = dict(
            expected_parent=accepted["event_id"],
            materializations=[materialized["record_id"]],
            removals=[],
        )
        first = self.native("asset", "prepare-publication", write=request)["data"]
        second = self.native("asset", "prepare-publication", write=request)["data"]
        winner = self.native("asset", "accept", first["candidate_id"])["data"]
        self.assertEqual(
            self.native("asset", "accept", second["candidate_id"], expected=7)["error"][
                "code"
            ],
            "STALE_PARENT_ACCEPTANCE",
        )
        request["expected_parent"] = winner["event_id"]
        request["policy_id"] = "policy:sha256:" + "f" * 64
        self.assertEqual(
            self.native("asset", "prepare-publication", write=request, expected=2)[
                "error"
            ]["code"],
            "INVALID_FIELDS",
        )
        del request["policy_id"]
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "DELETE FROM source_construction_links WHERE source_command_id=?",
                ("command:r128:" + f"{10:032x}",),
            )
        before = self.application_state(full=True)
        self.assertEqual(
            self.native("asset", "prepare-publication", write=request, expected=10)[
                "error"
            ]["code"],
            "CORRUPT_STORE",
        )
        self.assertEqual(self.application_state(full=True), before)
        # A retained SOURCE reservation without its construction link is broken
        # native provenance, not an otherwise valid unauthorized producer.
        # Published reports accepted history/map, with current health unevaluated.
        published = self.native("asset", "published")["data"]
        self.assertEqual(
            published["head_acceptance"],
            winner["event_id"],
        )
        self.assertEqual(published["current_health"], "NOT_EVALUATED")

    def test_routine_code_update_checks_rejection_acceptance_and_source_free_replay(
        self,
    ):
        first = self.produce("    return 1", 10)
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
                    expected={"tag": "int", "decimal": "2"},
                ),
            ),
        )["data"]
        self.native("check", "register", write=contract)
        coordinate = dict(
            asset_key_id=first["payload"]["asset_key_id"],
            scope=self.scope,
            partition=None,
        )
        coordinate_id = content_id("asset_coordinate", coordinate)
        policy = dict(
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
                    contract_id=contract["record_id"],
                    applies_to=[coordinate_id],
                    subjects={"data": coordinate_id},
                )
            ],
            release_groups=[],
        )
        initial = self.native("asset", "published")["data"]
        activated = self.native(
            "asset",
            "activate-policy",
            write=dict(
                expected_parent=initial["head_acceptance"],
                materialization=first["record_id"],
                check_contract=contract["record_id"],
            ),
        )["data"]
        parent = activated["event_id"]
        failed = self.native(
            "check",
            "run",
            write=dict(
                contract_id=contract["record_id"], subjects={"data": first["record_id"]}
            ),
        )["data"]["record"]
        self.assertEqual(failed["payload"]["verdict"], "FAIL")
        rejected = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=parent,
                materializations=[first["record_id"]],
                removals=[],
            ),
        )["data"]
        self.assertEqual(rejected["checks"], "FAIL")
        refused = self.native("asset", "accept", rejected["candidate_id"], expected=5)
        self.assertEqual(refused["error"]["code"], "REQUIRED_CHECK_NOT_PASS")
        self.assertEqual(
            self.native("asset", "published")["data"]["head_acceptance"], parent
        )
        # Ordinary implementation updates get fresh exact native provenance and
        # checks. They do not require another operator policy activation.
        second = self.produce("    value = 2\n    return value", 11)
        self.assertNotEqual(
            first["payload"]["definition_id"], second["payload"]["definition_id"]
        )
        self.assertNotEqual(
            first["payload"]["producer_binding_id"],
            second["payload"]["producer_binding_id"],
        )
        passed = self.native(
            "check",
            "run",
            write=dict(
                contract_id=contract["record_id"],
                subjects={"data": second["record_id"]},
            ),
        )["data"]["record"]
        self.assertEqual(passed["payload"]["verdict"], "PASS")
        prepared = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=parent,
                materializations=[second["record_id"]],
                removals=[],
            ),
        )["data"]
        self.assertEqual(prepared["policy_id"], activated["policy_id"])
        accepted_intent = "command:r128:" + "e" * 32
        accepted = self.native(
            "asset", "accept", prepared["candidate_id"], intent=accepted_intent
        )["data"]
        # A changed retained dependency closure also receives a new environment
        # identity without changing independently activated publication policy.
        environment_one = self.prepared_produce("def value():\n    return 2\n", 12)
        environment_two = self.prepared_produce(
            "def value():\n    return int('2')\n", 13
        )
        self.assertNotEqual(
            environment_one["payload"]["environment_id"],
            environment_two["payload"]["environment_id"],
        )
        passed = self.native(
            "check",
            "run",
            write=dict(
                contract_id=contract["record_id"],
                subjects={"data": environment_two["record_id"]},
            ),
        )["data"]["record"]
        self.assertEqual(passed["payload"]["verdict"], "PASS")
        prepared = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=accepted["event_id"],
                materializations=[environment_two["record_id"]],
                removals=[],
            ),
        )["data"]
        self.assertEqual(prepared["policy_id"], activated["policy_id"])
        accepted_intent = "command:r128:" + "d" * 32
        accepted = self.native(
            "asset", "accept", prepared["candidate_id"], intent=accepted_intent
        )["data"]
        self.source.unlink()
        inspected = self.native("asset", "published")["data"]
        self.assertEqual(inspected["head_acceptance"], accepted["event_id"])
        self.assertEqual(
            inspected["bindings"][0]["materialization_id"], environment_two["record_id"]
        )
        self.assertEqual(inspected["current_health"], "NOT_EVALUATED")
        self.assertEqual(
            self.native(
                "asset", "accept", prepared["candidate_id"], intent=accepted_intent
            )["data"],
            accepted,
        )
        # Exact restrictions remain a deliberate operator choice. With the same
        # result and passing quality predicate, an unpinned environment is denied.
        policy["members"][0]["producer_rule"] = dict(
            mode="EXACT_PRODUCER_BINDINGS",
            allowed_producers=[
                dict(
                    asset_definition_id=environment_two["payload"][
                        "asset_definition_id"
                    ],
                    producer_binding_id=environment_two["payload"][
                        "producer_binding_id"
                    ],
                )
            ],
        )
        restrictive = self.native(
            "asset",
            "activate-policy",
            write=dict(expected_parent=accepted["event_id"], policy=policy),
        )["data"]
        newer = self.prepared_produce("VALUE = 2\ndef value():\n    return VALUE\n", 14)
        denied = self.native(
            "asset",
            "prepare-publication",
            write=dict(
                expected_parent=restrictive["event_id"],
                materializations=[newer["record_id"]],
                removals=[],
            ),
            expected=2,
        )
        self.assertEqual(denied["error"]["code"], "PUBLICATION_PRODUCER_NOT_AUTHORIZED")
        self.assertEqual(
            self.native(
                "asset", "accept", prepared["candidate_id"], intent=accepted_intent
            )["data"],
            accepted,
        )
        self.assertEqual(
            self.native("asset", "published")["data"]["head_acceptance"],
            restrictive["event_id"],
        )
