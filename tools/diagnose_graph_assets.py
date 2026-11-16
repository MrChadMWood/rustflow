#!/usr/bin/env python3
"""Retain the composed graph-asset public journey and durable state on failure."""

import argparse
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "tests"))
from test_graph_assets import GraphAssets
from test_builder_rejection_recovery import BuilderRejectionRecovery
from test_graph_multi_assets import GraphMultiAssets
from test_virtual_resolution import VirtualResolution
from test_alias_declaration import AliasDeclaration
from test_sdk_asset_client import SdkAssetClient
from test_command_result_contract import CommandResultContract
from test_external_declaration import ExternalDeclaration
from test_sdk_external_client import SdkExternalClient
from test_task_failure_diagnostics import TaskFailureDiagnostics
from test_frontend_plan_parity import FrontendPlanParity
from test_ordinary_external_operations import OrdinaryExternalOperations
from test_provider_frontend_mechanism import ProviderFrontendMechanism
from test_source_cli import PROFILE
from diagnose_workflow_reuse import durable, dump


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--after-failure-ordinary", action="store_true")
    parser.add_argument(
        "--suite",
        choices=(
            "graph-assets",
            "builder-rejection",
            "graph-multi-assets",
            "virtual-resolution",
            "alias-declaration",
            "sdk-asset-client",
            "command-result-contract",
            "external-declaration",
            "sdk-external-client",
            "task-failure-diagnostics",
            "frontend-plan-parity",
            "ordinary-external-operations",
            "provider-frontend-mechanism",
        ),
        default="graph-assets",
    )
    parser.add_argument(
        "--case",
        default="test_composed_graph_asset_selection_capture_refusal_and_next_ordinary_use",
    )
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    suite = {
        "graph-assets": GraphAssets,
        "builder-rejection": BuilderRejectionRecovery,
        "graph-multi-assets": GraphMultiAssets,
        "virtual-resolution": VirtualResolution,
        "alias-declaration": AliasDeclaration,
        "sdk-asset-client": SdkAssetClient,
        "command-result-contract": CommandResultContract,
        "external-declaration": ExternalDeclaration,
        "sdk-external-client": SdkExternalClient,
        "task-failure-diagnostics": TaskFailureDiagnostics,
        "frontend-plan-parity": FrontendPlanParity,
        "ordinary-external-operations": OrdinaryExternalOperations,
        "provider-frontend-mechanism": ProviderFrontendMechanism,
    }[args.suite]
    suite.setUpClass()
    case = suite(args.case)
    case.root = args.out.resolve() / "run"
    case.root.mkdir()
    case.workspace = case.root / "workspace"
    case.source = case.root / "source.py"
    case.marker = case.root / "body"
    initialized = subprocess.run(
        [
            str(case.flow),
            "init",
            "--workspace",
            str(case.workspace),
            "--profile",
            str(PROFILE),
            "--candidate-profile",
            "--intent",
            "command:r128:" + "a" * 32,
            "--json",
        ],
        capture_output=True,
        text=True,
        timeout=20,
    )
    case.assertEqual(initialized.returncode, 0, initialized.stdout + initialized.stderr)
    try:
        getattr(case, args.case)()
        outcome = "PASSED"
    except Exception as error:
        # Preserve controller/setup failures as failures too; they are not native
        # refusals or passing product observations. Interrupts still propagate.
        outcome = f"{type(error).__name__}: {error}"
    dump(
        args.out / "observations.json",
        dict(outcome=outcome, observations=case.observations),
    )
    dump(args.out / "state.json", durable(case.workspace))
    if args.after_failure_ordinary and outcome != "PASSED":
        case.source = case.root / "ordinary-following.py"
        case.source.write_text(
            "from flow_sdk import DAG,task\n@task\ndef ordinary(): return 9\nwith DAG('following') as workflow: ordinary()\n"
        )
        case.prepared = False
        case.targets = []
        case.reuse_enabled = False
        following = case.call(intent="command:r128:" + f"{3999:032x}")
        dump(
            args.out / "following.json",
            dict(
                exit_code=following.returncode,
                stdout=following.stdout,
                stderr=following.stderr,
            ),
        )
        dump(args.out / "after-following-state.json", durable(case.workspace))
    case.doCleanups()
    print(outcome)


if __name__ == "__main__":
    main()
