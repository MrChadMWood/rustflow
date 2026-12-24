"""Native-selected construction budgets retain finite, transactional admission."""

import ast
import copy
import json
import os
from pathlib import Path
import sys
import subprocess
import types
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))
# Exercise the workspace SDK without requiring an ambient installation.
from flow_sdk import DAG, task  # noqa: E402
from flow_sdk import authoring as sdk  # noqa: E402
from flow_sdk._locations import CallLocations  # noqa: E402
from test_environment_store import content_id  # noqa: E402
from source_journey import PROFILE, build_journey_cli, call_source, setup_workspace, source_argv  # noqa: E402
from store_fixtures import database  # noqa: E402
from wall_clock_profile import is_wall_clock_incidental, raise_wall_clock_limits, wall_clock_incidental  # noqa: E402


@task
def unit(previous=None):
    raise AssertionError("Construction must not execute a task body")


@task
def combine(first, second):
    raise AssertionError("Construction must not execute a task body")


@sdk.asset(key=sdk.AssetKey("budget", ["upstream"]))
def upstream():
    raise AssertionError("body")


@sdk.asset(key=sdk.AssetKey("budget", ["downstream"]), inputs={"value": upstream})
def downstream(value):
    raise AssertionError("body")


@sdk.graph_asset(key=sdk.AssetKey("budget", ["composed"]), graph_id="composed")
def composed(fail):
    result = unit()
    if fail:
        raise ValueError("expected factory refusal")
    return result


def context():
    return dict(
        module_name=__name__,
        prepared_modules=[__name__],
        environment_id="environment",
        implementation_identity="implementation",
        policy_id="policy",
        resources=dict(
            workers="1",
            cpu_units="1",
            memory_bytes="67108864",
            staging_bytes="0",
            log_bytes="65536",
            external={},
        ),
    )


def budget(nodes, edges):
    return dict(schema_version=1, graph_nodes=str(nodes), graph_edges=str(edges))


class AuthoringBudget(unittest.TestCase):
    def test_strict_budget_decode_and_nested_scope_restore_default(self):
        default = DAG("default")
        original = budget(2, 0)
        with sdk._construction_budget(original):
            original["graph_nodes"] = "999"
            graph = DAG("selected")
            with sdk._construction_budget(budget(0, 0)):
                with DAG("none"):
                    with self.assertRaises(sdk.AuthoringError):
                        unit()
            self.assertEqual(DAG("restored")._budget.nodes, 2)
        self.assertEqual(graph._budget, (2, 0))
        self.assertEqual(default._budget, (1024, 1024))
        self.assertEqual(DAG("next")._budget, default._budget)
        invalid = [
            None,
            [],
            {},
            dict(budget(1, 1), extra=0),
            dict(budget(1, 1), schema_version=True),
        ]
        for value in (True, 1, None, "-1", "01", "", "١", str(2**64)):
            invalid.append(dict(budget(1, 1), graph_nodes=value))
        for value in invalid:
            with self.subTest(value=value), self.assertRaises(sdk.AuthoringError):
                with sdk._construction_budget(value):
                    self.fail("Malformed budget installed")
            self.assertEqual(DAG("unchanged")._budget, default._budget)

    def test_selected_above_default_is_construction_only_and_overflow_is_atomic(self):
        with sdk._construction_budget(budget(1025, 0)):
            with DAG("selected") as graph:
                for _ in range(1025):
                    unit()
                before = (
                    list(graph._calls),
                    dict(graph._occurrences),
                    set(graph._paths),
                )
                with self.assertRaises(sdk.AuthoringError):
                    unit()
                self.assertEqual(
                    (graph._calls, graph._occurrences, graph._paths), before
                )
        with DAG("standalone") as graph:
            for _ in range(1024):
                unit()
            with self.assertRaises(sdk.AuthoringError):
                unit()

    def test_late_data_edge_batch_refusal_preserves_naming_then_exact_fit(self):
        with sdk._construction_budget(budget(3, 1)):
            with DAG("edges") as graph:
                first = unit()
                before = (
                    list(graph._calls),
                    list(graph._edges),
                    dict(graph._occurrences),
                )
                with self.assertRaises(sdk.AuthoringError):
                    combine(first, first)
                self.assertEqual(
                    (graph._calls, graph._edges, graph._occurrences), before
                )
                second = unit(first)
                self.assertEqual(second.task_path, "unit_2")
                before = copy.deepcopy(graph._edges)
                with self.assertRaises(sdk.AuthoringError):
                    first >> second
                self.assertEqual(graph._edges, before)

    def test_location_observer_keeps_one_successful_call_budget_across_drafts(self):
        original_call, original_definition = sdk.Task.__call__, sdk.DAG.definition
        self.addCleanup(setattr, sdk.Task, "__call__", original_call)
        self.addCleanup(setattr, sdk.DAG, "definition", original_definition)
        # CallLocations also wraps Registry.instantiate and sets the blueprint
        # observer for the rest of the process; undo both for later modules.
        from flow_sdk import blueprint
        self.addCleanup(setattr, blueprint.Registry, "instantiate", blueprint.Registry.instantiate)
        self.addCleanup(blueprint._locations.reset, blueprint._locations.set(blueprint._locations.get()))
        with sdk._construction_budget(budget(2, 0)):
            locations = CallLocations(
                sdk, {"source_id": "captured", "source_work": "2", "source_bytes": "1"}, ast.parse(""), b""
            )
            with DAG("first"):
                unit()
            with DAG("second") as graph:
                unit()
                with self.assertRaises(sdk.AuthoringError):
                    unit()
                self.assertEqual(len(graph._calls), 1)
            self.assertEqual(locations.count, 2)

    def test_selected_group_cap_and_composition_rollback_keep_consumed_work(self):
        with sdk._construction_budget(budget(1, 0)):
            with DAG("groups") as graph:
                with sdk.TaskGroup("first"):
                    pass
                with self.assertRaises(sdk.AuthoringError):
                    with sdk.TaskGroup("second"):
                        self.fail("Group beyond budget entered")
                self.assertEqual(graph._groups, {"first"})
                with self.assertRaises(sdk.AuthoringError):
                    composed(False)
                self.assertEqual(graph._groups, {"first"})
                self.assertEqual(graph._calls, [])
            with DAG("full") as graph:
                unit()
                before = list(graph._calls)
                with self.assertRaises(sdk.AuthoringError):
                    composed(False)
                self.assertEqual(graph._calls, before)
                self.assertEqual(graph._groups, set())
        original_call, original_definition = sdk.Task.__call__, sdk.DAG.definition
        self.addCleanup(setattr, sdk.Task, "__call__", original_call)
        self.addCleanup(setattr, sdk.DAG, "definition", original_definition)
        # CallLocations also wraps Registry.instantiate and sets the blueprint
        # observer for the rest of the process; undo both for later modules.
        from flow_sdk import blueprint
        self.addCleanup(setattr, blueprint.Registry, "instantiate", blueprint.Registry.instantiate)
        self.addCleanup(blueprint._locations.reset, blueprint._locations.set(blueprint._locations.get()))
        with sdk._construction_budget(budget(2, 0)):
            locations = CallLocations(
                sdk, {"source_id": "captured", "source_work": "2", "source_bytes": "1"}, ast.parse(""), b""
            )
            with DAG("composition") as graph:
                with self.assertRaises(ValueError):
                    composed(True)
                self.assertEqual(graph._calls, [])
                self.assertEqual(graph._groups, set())
                self.assertEqual(graph._occurrences, {})
                self.assertEqual(composed(False).task_path, "composed/unit")
                self.assertEqual(locations.count, 2)
                before = (list(graph._calls), dict(graph._occurrences))
                with self.assertRaises(sdk.AuthoringError):
                    unit()
                self.assertEqual((graph._calls, graph._occurrences), before)

    def test_module_discovery_and_manifest_use_selected_producer_and_edge_limits(self):
        module = types.ModuleType("selected")
        module.downstream = downstream
        manifest = dict(
            dag_id="manifest",
            producers=[
                dict(
                    path=path,
                    module=__name__,
                    callable="unit",
                    bindings={},
                    assets={},
                    scope=dict(
                        name=["local"], account_scope="local", resource_scope="local"
                    ),
                    after=[] if path == "first" else ["first"],
                )
                for path in ("first", "second")
            ],
        )
        before = copy.deepcopy(manifest)
        with sdk._construction_budget(budget(1, 1)):
            with self.assertRaises(sdk.AuthoringError) as failure:
                sdk.definition_from_module(module, context())
            self.assertEqual(failure.exception.code, sdk._LIMIT)
            module.upstream = upstream
            with self.assertRaises(sdk.AuthoringError) as failure:
                sdk.definition_from_module(module, context())
            self.assertEqual(failure.exception.code, sdk._LIMIT)
            with self.assertRaises(sdk.AuthoringError) as failure:
                sdk.definition_from_manifest(manifest, context())
            self.assertEqual(failure.exception.code, sdk._LIMIT)
        with sdk._construction_budget(budget(2, 0)):
            with self.assertRaises(sdk.AuthoringError) as failure:
                sdk.definition_from_manifest(manifest, context())
            self.assertEqual(failure.exception.code, sdk._LIMIT)
        with sdk._construction_budget(budget(2, 1)):
            self.assertEqual(
                len(sdk.definition_from_module(module, context())["tasks"]), 2
            )
            result = sdk.definition_from_manifest(manifest, context())
            self.assertEqual(len(result["tasks"]), 2)
            self.assertEqual(len(result["edges"]), 1)
        self.assertEqual(manifest, before)


# Graph-budget oracles; none is elapsed time. The selected profile is derived
# here, so the raise applies to it as well (compile spends the builder deadline).
@wall_clock_incidental
class NativeAuthoringBudget(unittest.TestCase):
    argv = source_argv
    call = call_source

    @classmethod
    def setUpClass(cls):
        build_journey_cli(cls)

    def setUp(self):
        setup_workspace(self)
        selected = json.loads(PROFILE.read_text())
        selected.pop("profile_id")
        selected["limits"].update(graph_nodes="2", graph_edges="0")
        selected["profile_id"] = content_id("profile", selected)
        if is_wall_clock_incidental(self):
            selected = raise_wall_clock_limits(selected)
        self.profile = self.root / "selected.json"
        self.profile.write_text(json.dumps(selected))
        self.workspace = self.root / "selected-workspace"
        argv = [
            str(self.flow),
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
        initialized = subprocess.run(argv, capture_output=True, text=True, timeout=15)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                exit_code=initialized.returncode,
                stdout=initialized.stdout,
                stderr=initialized.stderr,
            )
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_AUTHORING_BUDGET_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="PROFILE_BOUND_AUTHORING_BUDGET",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    def test_native_selected_budget_precedes_mutation_then_source_free_replay(self):
        admission = self.root / "admission.txt"
        self.source.write_text(
            "from pathlib import Path\nfrom flow_sdk import DAG,task\nfrom flow_sdk.authoring import AuthoringError\n@task\ndef unit(previous=None): raise RuntimeError('body')\nwith DAG('selected') as workflow:\n    first=unit()\n    try: unit(first)\n    except AuthoringError as error: Path("
            + repr(str(admission))
            + ").write_text(error.code)\n    second=unit()\n"
        )
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        self.assertEqual(admission.read_text(), "AUTHORING_RESOURCE_LIMIT")
        data = json.loads(compiled.stdout)["data"]
        self.assertEqual(set(data["task_contracts"]), {"unit", "unit_2"})
        self.assertIsNone(data["workflow"])
        self.source.unlink()
        replay = self.call("compile")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], data)
        self.assertFalse(self.marker.exists())

    def test_native_successful_calls_across_discarded_drafts_share_budget(self):
        admission = self.root / "aggregate.txt"
        self.source.write_text(
            "from pathlib import Path\nfrom flow_sdk import DAG,task\nfrom flow_sdk.authoring import AuthoringError\n@task\ndef unit(): raise RuntimeError('body')\ndef draft():\n    with DAG('discarded'): unit()\ndraft()\nwith DAG('selected') as workflow:\n    unit()\n    try: unit()\n    except AuthoringError as error: Path("
            + repr(str(admission))
            + ").write_text(error.code)\n"
        )
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        self.assertEqual(admission.read_text(), "AUTHORING_RESOURCE_LIMIT")
        self.assertEqual(
            set(json.loads(compiled.stdout)["data"]["task_contracts"]), {"unit"}
        )

    def test_native_graph_admission_refuses_trusted_bypass_of_sdk_budget(self):
        proposed = self.root / "proposed.txt"
        self.source.write_text(
            "from pathlib import Path\nfrom flow_sdk import DAG,task\nfrom flow_sdk.authoring import _construction_budget\n@task\ndef unit(): raise RuntimeError('body')\nwith _construction_budget({'schema_version':1,'graph_nodes':'3','graph_edges':'0'}):\n    with DAG('forged') as workflow:\n        for _ in range(3): workflow._call(unit,{})\nPath("
            + repr(str(proposed))
            + ").write_text('candidate constructed')\n"
        )
        rejected = self.call("compile")
        self.assertEqual(
            json.loads(rejected.stdout)["error"]["code"],
            "RESOURCE_LIMIT",
            rejected.stdout + rejected.stderr,
        )
        self.assertEqual(proposed.read_text(), "candidate constructed")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='definition'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            terminal = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                ).fetchone()[0]
            )
            launches = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM launches")
            ]
        self.assertEqual(terminal["rejection_origin"], "NATIVE_DEFINITION")
        self.assertEqual(terminal["construction_disposition"], "REJECTED_NO_DEFINITION")
        self.assertEqual(len(launches), 1)
        self.assertEqual(launches[0]["state"], "QUIESCENT")
        self.assertEqual(launches[0]["observed_exit"]["exit_code"], 0)
        self.observations.append(
            dict(case=self.id(), rejection=terminal, observed_launch=launches[0])
        )
        self.assertFalse(self.marker.exists())


if __name__ == "__main__":
    unittest.main()
