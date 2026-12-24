"""Actual public workflows across independently rebuilt implementation changes."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest

from test_input_scopes import capture
from store_fixtures import database
from test_environment_store import content_id
from source_journey import build_journey_cli, call_source, setup_workspace, source_argv
from wall_clock_profile import write_wall_clock_profile

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"
ORDINARY = """from flow_sdk import DAG, task
@task
def ordinary():
    return 7
with DAG('isolation') as workflow:
    ordinary()
"""
MIXED = """from flow_sdk import DAG, task, provider_operation
@task
def ordinary():
    return 7
with DAG('isolation') as workflow:
    ordinary()
    provider_operation('rustflow.local-text.v1', 'summarize', resource='sample', outputs=('metrics',))
"""


class SelectedProviderDependencies(unittest.TestCase):
    def test_actual_unused_selected_and_executor_changes_preserve_exact_dependency_boundaries(
        self,
    ):
        temporary = tempfile.TemporaryDirectory(
            prefix="selected-provider-", dir=ROOT / "target"
        )
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        # Dependency boundaries, not elapsed time: every rebuilt reader binds the
        # candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
        profile = write_wall_clock_profile(PROFILE, root / "wall-clock-profile.json")
        source = root / "source"
        source.mkdir()
        # Use the existing conservative native build closure, not a hand-selected
        # imitation of provider identity logic. These are disposable source copies.
        source_scopes = capture(ROOT)
        for relative in source_scopes["product"]["files"]:
            destination = source / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / relative, destination)
        # Cargo resolves all workspace manifests even when building only flow;
        # xtask is a verification tool, outside the product executable closure.
        workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
        for member in workspace["members"]:
            for path in ("Cargo.toml", "src/lib.rs", "src/main.rs"):
                original = ROOT / member / path
                destination = source / member / path
                if original.is_file() and not destination.exists():
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(original, destination)
            # Cargo also requires every explicitly declared target's file.
            manifest = tomllib.loads((ROOT / member / "Cargo.toml").read_text())
            for kind, folder in (("test", "tests"), ("bench", "benches"), ("example", "examples"), ("bin", "src/bin")):
                for target in manifest.get(kind, []):
                    relative = target.get("path") or f"{folder}/{target['name']}.rs"
                    original = ROOT / member / relative
                    destination = source / member / relative
                    if original.is_file() and not destination.exists():
                        destination.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(original, destination)
        build = root / "build"
        # A private build directory too: an inherited shared Cargo build
        # directory let a variant reuse the previous variant's embedded
        # provider source (a stale binary) on a loaded host.
        environment = dict(
            os.environ,
            CARGO_TARGET_DIR=str(build),
            CARGO_BUILD_BUILD_DIR=str(build),
            CARGO_INCREMENTAL="1",
        )
        files = {
            name: source / f"python/rustflow_worker/{name}.py"
            for name in ("http_version", "text_summary", "provider_task")
        }
        originals = {name: path.read_bytes() for name, path in files.items()}
        observations = []
        builds = []
        outcomes = {}

        def invoke(argv):
            result = subprocess.run(argv, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            observations.append(
                dict(
                    case=self.id(),
                    argv=list(map(str, argv)),
                    stdout=result.stdout,
                    stderr=result.stderr,
                )
            )
            return json.loads(result.stdout)

        for variant, selected in (
            ("base", None),
            ("unused-http", "http_version"),
            ("selected-text", "text_summary"),
            ("selected-executor", "provider_task"),
        ):
            for name, path in files.items():
                path.write_bytes(
                    originals[name]
                    + (
                        b"\n# independent build variation\n"
                        if name == selected
                        else b""
                    )
                )
            result = subprocess.run(
                [
                    "cargo",
                    "build",
                    "--locked",
                    "--offline",
                    "-p",
                    "flow-cli",
                    "--bin",
                    "flow",
                ],
                cwd=source,
                env=environment,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            binary = build / "debug/flow"
            binary_digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            builds.append(
                dict(
                    variant=variant,
                    exit_code=result.returncode,
                    stdout=result.stdout,
                    stderr=result.stderr,
                    binary_sha256=binary_digest,
                    changed_source={
                        str(path.relative_to(source)): hashlib.sha256(
                            path.read_bytes()
                        ).hexdigest()
                        for path in files.values()
                    },
                )
            )
            outcomes[variant] = {}
            for style, program in (("ordinary", ORDINARY), ("mixed", MIXED)):
                case = root / f"{variant}-{style}"
                case.mkdir()
                workspace = case / "workspace"
                entry = case / "entry.py"
                entry.write_text(program)
                common = [
                    "--workspace",
                    str(workspace),
                    "--profile",
                    str(profile),
                    "--candidate-profile",
                    "--json",
                ]
                invoke(
                    [
                        str(binary),
                        "init",
                        *common,
                        "--intent",
                        "command:r128:" + "a" * 32,
                    ]
                )
                args = [
                    str(binary),
                    "run",
                    str(entry),
                    "--interpreter",
                    sys.executable,
                    "--trust-project",
                    *common,
                    "--intent",
                    "command:r128:" + "b" * 32,
                ]
                if style == "mixed":
                    resources = case / "resources.json"
                    resources.write_text(
                        json.dumps(
                            dict(
                                schema_version=1,
                                resources=[
                                    dict(
                                        resource_ref="sample",
                                        provider_id="rustflow.local-text.v1",
                                        operation="summarize",
                                        account_scope="local",
                                        resource_scope="sample",
                                        subject_id="sample",
                                        configuration=dict(text="first\nsecond"),
                                        credential_bindings={},
                                    )
                                ],
                            )
                        )
                    )
                    args += [
                        "--resources",
                        str(resources),
                        "--allow-resource",
                        "sample",
                    ]
                response = invoke(args)
                self.assertEqual(
                    response["data"]["task_contracts"]["ordinary"]["reuse_eligibility"],
                    "NONCACHEABLE",
                )
                self.assertEqual(
                    response["data"]["workflow"]["tasks"]["ordinary"]["outputs"][
                        "result"
                    ]["result"]["payload"]["value"],
                    dict(tag="int", decimal="7"),
                )
                with database(workspace / "metadata.sqlite") as connection:
                    construction = json.loads(
                        connection.execute("SELECT body FROM constructions").fetchone()[
                            0
                        ]
                    )
                    env_id, env_bytes = connection.execute(
                        "SELECT record_id,canonical_body FROM records WHERE domain='environment'"
                    ).fetchone()
                    env = json.loads(env_bytes)
                definition = construction["definition"]
                tasks = {task["path"]: task for task in definition["payload"]["tasks"]}
                self.assertEqual(env["closure_status"], "OPAQUE_NONCACHEABLE")
                self.assertFalse(
                    any(
                        item["path"].endswith(
                            ("http_version.py", "text_summary.py", "provider_task.py")
                        )
                        for item in env["dependency_files"]
                    )
                )
                self.assertEqual(env_id, content_id("environment", env))
                outcome = dict(
                    environment_id=env_id,
                    definition_id=definition["record_id"],
                    ordinary=tasks["ordinary"]["dependency_contract"],
                    binary_digest=binary_digest,
                )
                if style == "mixed":
                    authorization = construction["command"]["arguments"][
                        "driver_resources"
                    ][0]
                    descriptor = authorization["descriptor"]
                    implementation = descriptor["implementation"]
                    executor = (
                        (source / "python/rustflow_worker/values.py").read_bytes()
                        + b"\n"
                        + files["provider_task"].read_bytes()
                    )
                    self.assertEqual(implementation["schema_version"], 2)
                    self.assertEqual(
                        implementation["executor_digest"],
                        "sha256:" + hashlib.sha256(executor).hexdigest(),
                    )
                    self.assertEqual(
                        implementation["artifact_digest"],
                        "sha256:"
                        + hashlib.sha256(
                            files["text_summary"].read_bytes()
                        ).hexdigest(),
                    )
                    body = {
                        key: implementation[key]
                        for key in (
                            "schema_version",
                            "contract_id",
                            "artifact_digest",
                            "entrypoint",
                            "executor_abi",
                            "executor_digest",
                        )
                    }
                    self.assertEqual(
                        implementation["implementation_id"],
                        content_id("fingerprint", body),
                    )
                    self.assertEqual(
                        tasks["summarize"]["dependency_contract"]["code_ids"],
                        [implementation["implementation_id"]],
                    )
                    self.assertEqual(
                        response["data"]["workflow"]["tasks"]["summarize"]["execution"],
                        "SUCCEEDED",
                    )
                    self.assertEqual(
                        response["data"]["task_contracts"]["summarize"][
                            "reuse_eligibility"
                        ],
                        "NONCACHEABLE",
                    )
                    self.assertEqual(
                        response["data"]["workflow"]["tasks"]["summarize"]["outputs"][
                            "metrics"
                        ]["result"]["payload"]["value"]["entries"]["values"]["entries"][
                            "rows"
                        ],
                        dict(tag="text", value="2"),
                    )
                    outcome["provider"] = tasks["summarize"]["dependency_contract"]
                    outcome["descriptor"] = descriptor
                outcomes[variant][style] = outcome

        baseline = outcomes["base"]
        for variant in ("unused-http", "selected-text", "selected-executor"):
            self.assertNotEqual(
                outcomes[variant]["ordinary"]["binary_digest"],
                baseline["ordinary"]["binary_digest"],
            )
            for style in ("ordinary", "mixed"):
                self.assertEqual(
                    outcomes[variant][style]["environment_id"],
                    baseline[style]["environment_id"],
                )
                self.assertEqual(
                    outcomes[variant][style]["ordinary"], baseline[style]["ordinary"]
                )
            self.assertEqual(
                outcomes[variant]["ordinary"]["definition_id"],
                baseline["ordinary"]["definition_id"],
            )
        self.assertEqual(
            outcomes["unused-http"]["mixed"]["definition_id"],
            baseline["mixed"]["definition_id"],
        )
        self.assertEqual(
            outcomes["unused-http"]["mixed"]["provider"], baseline["mixed"]["provider"]
        )
        for variant in ("selected-text", "selected-executor"):
            self.assertNotEqual(
                outcomes[variant]["mixed"]["definition_id"],
                baseline["mixed"]["definition_id"],
            )
            self.assertNotEqual(
                outcomes[variant]["mixed"]["provider"], baseline["mixed"]["provider"]
            )
            self.assertEqual(
                outcomes[variant]["mixed"]["descriptor"]["contract"],
                baseline["mixed"]["descriptor"]["contract"],
            )
        # Stable ordinary identity is not permission to invent a cache hit. Run
        # the original workspace under the changed-executor binary with a fresh
        # intent: opaque work must receive another actual native completion.
        case = root / "base-ordinary"
        workspace = case / "workspace"
        repeated = invoke(
            [
                str(binary),
                "run",
                str(case / "entry.py"),
                "--interpreter",
                sys.executable,
                "--trust-project",
                "--workspace",
                str(workspace),
                "--profile",
                str(profile),
                "--candidate-profile",
                "--json",
                "--intent",
                "command:r128:" + "c" * 32,
            ]
        )
        self.assertEqual(
            repeated["data"]["task_contracts"]["ordinary"]["reuse_eligibility"],
            "NONCACHEABLE",
        )
        with database(workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM task_completions").fetchone()[
                    0
                ],
                2,
            )
        output = os.environ.get("RUSTFLOW_SELECTED_DEPENDENCY_EVIDENCE")
        if output:
            destination = Path(output)
            self.assertTrue(destination.resolve().is_relative_to(ROOT / "target"))
            with destination.open("x") as stream:
                json.dump(
                    dict(
                        scope="PUBLIC_SELECTED_DEPENDENCY_BUILD_VARIATIONS",
                        outcomes=outcomes,
                        observations=observations
                        + getattr(ProviderWorkspaceRevision, "observations", []),
                        opaque_noncacheable=True,
                        source_input_scopes=source_scopes,
                        builds=builds,
                        variation_suffix="\n# independent build variation\n",
                        qualification=False,
                    ),
                    stream,
                    indent=2,
                )


class ProviderWorkspaceRevision(unittest.TestCase):
    setUpClass = classmethod(build_journey_cli)
    setUp = setup_workspace
    argv = source_argv
    call = call_source

    def test_revision_two_and_populated_revision_one_require_their_matched_readers(
        self,
    ):
        self.matched_readers('publication-clean-qualification-v1')

    def test_parallel_and_populated_pre_parallel_stores_require_matched_readers(self):
        self.matched_readers('g2-dependency-frontier-progress-v2')

    def test_asset_authoring_and_populated_pre_authoring_stores_require_matched_readers(self):
        self.matched_readers('parallel-execution-development-v3', 'UNSUPPORTED_STORE_CONTRACT',
                             "from flow_sdk import asset,AssetKey\n@asset(key=AssetKey('demo',['value']))\ndef value(): return 7\n")

    def test_partition_and_populated_pre_partition_stores_require_matched_readers(self):
        self.matched_readers('asset-authoring-development-v2','UNSUPPORTED_STORE_CONTRACT')

    def test_partition_relations_and_populated_pre_relation_stores_require_matched_readers(self):
        self.matched_readers('partition-mapping-development-v1','UNSUPPORTED_STORE_CONTRACT')

    def test_workflow_selection_and_populated_pre_selection_stores_require_matched_readers(self):
        self.matched_readers('observed-impact-development-v2', 'UNSUPPORTED_STORE_CONTRACT', current_flags=('--select-task', 'ordinary'))

    def test_source_rejection_and_populated_pre_rejection_stores_require_matched_readers(self):
        self.matched_readers('workflow-selection-development-v3','UNSUPPORTED_STORE_CONTRACT',current_flags=('--select-task','ordinary'))

    def test_eligible_reuse_and_populated_pre_reuse_stores_require_matched_readers(self):
        self.matched_readers('selection-correction-development-v1', 'UNSUPPORTED_STORE_CONTRACT', current_source=ORDINARY.replace('@task\n','@task(reuse=True)\n'), current_flags=('--reuse-eligible',), current_reuse=True)

    def test_builder_rejection_and_populated_pre_rejection_stores_require_matched_readers(self):
        source="from flow_sdk import DAG,task\n@task(task_id='same')\ndef node(): return 7\nwith DAG('invalid') as workflow:\n    node()\n    node()\n"
        self.matched_readers('graph-assets-development-v1','UNSUPPORTED_STORE_CONTRACT',current_source=source,current_rejection='INVALID_AUTHORING_DEFINITION')

    def matched_readers(self, packet, refusal='UNSUPPORTED_STORE_SCHEMA', current_source=ORDINARY, current_flags=(), current_reuse=False, current_rejection=None):
        receipt = json.loads(
            (
                ROOT
                / f"qualification/progress/LF-T011/{packet}/receipt.json"
            ).read_bytes()
        )
        artifact = next(item for item in receipt["binaries"] if item["name"] == "flow")
        archived = ROOT / artifact["path"]
        self.assertEqual(archived.stat().st_size, artifact["size_bytes"])
        self.assertEqual(
            hashlib.sha256(archived.read_bytes()).hexdigest(), artifact["sha256"]
        )
        old = self.root / "revision-one-flow"
        shutil.copyfile(archived, old)
        old.chmod(0o700)
        current = self.flow
        fresh = self.workspace
        self.source.write_text(current_source)
        if current_flags:
            argv = self.argv() + list(current_flags)
            new_run = subprocess.run(argv, capture_output=True, text=True)
            self.observations.append(dict(case=self.id(),argv=argv,exit_code=new_run.returncode,stdout=new_run.stdout,stderr=new_run.stderr))
        else:
            new_run = self.call()
        if current_rejection:
            self.assertEqual(json.loads(new_run.stdout)['error']['code'],current_rejection,new_run.stdout+new_run.stderr)
        else:
            self.assertEqual(new_run.returncode, 0, new_run.stdout + new_run.stderr)
        current_intent = 'command:r128:'+'b'*32
        if current_reuse:
            current_intent = 'command:r128:'+'c'*32
            argv=self.argv(intent=current_intent)+list(current_flags)
            new_run=subprocess.run(argv,capture_output=True,text=True)
            self.observations.append(dict(case=self.id(),argv=argv,exit_code=new_run.returncode,stdout=new_run.stdout,stderr=new_run.stderr))
            self.assertEqual(new_run.returncode,0,new_run.stdout+new_run.stderr)
            self.assertEqual(json.loads(new_run.stdout)['data']['workflow']['reuse']['action'],'REUSE')
        self.workspace = self.root / "revision-one-workspace"
        common = [
            "--workspace",
            str(self.workspace),
            "--profile",
            str(PROFILE),
            "--candidate-profile",
            "--json",
        ]
        initialized = subprocess.run(
            [str(old), "init", *common, "--intent", "command:r128:" + "a" * 32],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        self.flow = old
        self.source.write_text(ORDINARY)
        old_run = self.call()
        self.assertEqual(old_run.returncode, 0, old_run.stdout + old_run.stderr)
        self.source.unlink()
        for workspace, reader, wrong, expected in (
            (self.workspace, old, current, json.loads(old_run.stdout)["data"]),
            (fresh, current, old, json.loads(new_run.stdout)["data"]),
        ):
            self.workspace = workspace
            self.flow = reader
            intent = current_intent if workspace == fresh else 'command:r128:'+'b'*32
            matched = self.call("inspect", intent=intent)
            if current_rejection and workspace==fresh:
                self.assertEqual(json.loads(matched.stdout)['error'],json.loads(new_run.stdout)['error'])
            else:
                self.assertEqual(matched.returncode, 0, matched.stdout + matched.stderr)
                self.assertEqual(json.loads(matched.stdout)["data"], expected)
            before = {
                str(path.relative_to(workspace)): path.read_bytes()
                for path in workspace.rglob("*")
                if path.is_file()
            }
            for operation in ("inspect", "init"):
                args = [
                    str(wrong),
                    operation,
                    "--workspace",
                    str(workspace),
                    "--profile",
                    str(PROFILE),
                    "--candidate-profile",
                    "--json",
                    "--intent",
                    "command:r128:" + "f" * 32,
                ]
                refused = subprocess.run(
                    args, capture_output=True, text=True
                )
                self.assertNotEqual(
                    refused.returncode, 0, refused.stdout + refused.stderr
                )
                self.observations.append(
                    dict(
                        case=self.id(),
                        argv=args,
                        exit_code=refused.returncode,
                        stdout=refused.stdout,
                        stderr=refused.stderr,
                    )
                )
                self.assertEqual(
                    json.loads(refused.stdout)["error"]["code"],
                    refusal,
                )
                self.assertEqual(
                    before,
                    {
                        str(path.relative_to(workspace)): path.read_bytes()
                        for path in workspace.rglob("*")
                        if path.is_file()
                    },
                )
            self.flow = reader
            reopened = self.call("inspect", intent=intent)
            if current_rejection and workspace==fresh:
                self.assertEqual(json.loads(reopened.stdout)['error'],json.loads(new_run.stdout)['error'])
            else:
                self.assertEqual(reopened.returncode, 0, reopened.stdout + reopened.stderr)
                self.assertEqual(json.loads(reopened.stdout)["data"], expected)
