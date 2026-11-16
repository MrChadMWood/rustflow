#!/usr/bin/env python3
"""Read-only observations of a trusted RustFlow SDK; these are not native tests.

This script imports project Python source. Do not run it against untrusted code.
It uses private SDK entry points deliberately to isolate the reviewed behavior.
A changed private API is an inconclusive probe, not automatic evidence of a fix.
"""
from __future__ import annotations

import argparse
import copy
import importlib.util
import inspect
import json
import sys
import types
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True


def error_code(error: Exception) -> str:
    return str(getattr(error, "code", type(error).__name__))


def load_sdk(root: Path) -> types.ModuleType:
    source = root / "python/flow_sdk/authoring.py"
    if not source.is_file():
        raise FileNotFoundError(f"No authoring SDK at {source}")
    spec = importlib.util.spec_from_file_location("audit_sdk", source)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot create an import loader for {source}")
    sdk = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sdk)
    return sdk


def observe(root: Path) -> dict[str, Any]:
    sdk = load_sdk(root)
    module = types.ModuleType("audit_tasks")
    exec("def produce(): return 1\ndef consume(a, b): return a\n", module.__dict__)
    produce = sdk.task(module.produce)
    consume = sdk.task(module.consume)
    probes: list[dict[str, Any]] = []

    graph = sdk.DAG("atomic")
    failure = None
    with graph:
        source = produce()
        try:
            consume(source, object())
        except Exception as error:
            failure = error_code(error)
        paths = {entry[0] for entry in graph._calls}
        edges = copy.deepcopy(graph._edges)
        occurrences = {str(key): value for key, value in graph._occurrences.items()}
        orphans = [edge for edge in edges if edge["to_task"] not in paths]
        next_reference = consume(source, 2)
        next_path = next_reference.task_path
    probes.append({
        "name": "failed_call_atomicity",
        "error": failure,
        "recorded_tasks_after_failure": sorted(paths),
        "edges_after_failure": edges,
        "orphan_edges": orphans,
        "occurrences_after_failure": occurrences,
        "subsequent_valid_call_path": next_path,
        "finding_reproduced": bool(orphans),
    })

    graph = sdk.DAG("capacity")
    completed = 0
    failure = None
    with graph:
        try:
            for _ in range(1025):
                produce()
                completed += 1
        except Exception as error:
            failure = error_code(error)
    probes.append({
        "name": "authoring_capacity",
        "completed_calls": completed,
        "attempted_calls": 1025,
        "error": failure,
        "finding_reproduced": completed == 1024 and failure == "AUTHORING_RESOURCE_LIMIT",
    })

    graph = sdk.DAG("imported")
    with graph:
        produce()
    # These are synthetic labels for SDK-only construction, not native-valid IDs.
    context = {
        "module_name": "different_entry_module",
        "implementation_identity": "audit-synthetic-source",
        "environment_id": "audit-synthetic-environment",
        "policy_id": "audit-synthetic-policy",
        "resources": {"cpu_slots": "1", "memory_bytes": "1024", "staging_bytes": "0", "external": {}},
    }
    try:
        graph.definition(context)
        result = "accepted"
    except Exception as error:
        result = error_code(error)
    probes.append({
        "name": "imported_task_declaration",
        "task_module": module.__name__,
        "entry_module": context["module_name"],
        "result": result,
        "finding_reproduced": result == "UNSUPPORTED_PYTHON_CALLABLE",
    })
    probes.append({"name": "public_decorator_signature", "signature": str(inspect.signature(sdk.task))})

    binding = {"run_id": "r", "attempt_id": "a", "segment_id": "s", "task_path": "p", "incarnation": "i"}
    scalar_module = types.ModuleType("scalar_task")
    exec("def scalar(credential): return 42\n", scalar_module.__dict__)
    scalar_module.scalar = sdk.task(scalar_module.scalar)
    try:
        sdk._invoke(
            scalar_module,
            "scalar",
            {"credential": object()},
            binding,
            {},
            secret_inputs={"credential": object()},
        )
        result = "accepted"
    except Exception as error:
        result = error_code(error)
    probes.append({
        "name": "ordinary_credential_task_useful_result",
        "result": result,
        "finding_reproduced": result == "UNSUPPORTED_AUTHORING_CODEC",
    })
    return {"root": str(root), "python": sys.version.split()[0], "scope": "SDK only; no native admission or publication", "probes": probes}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("roots", nargs="+", type=Path, help="Trusted extracted project roots containing python/flow_sdk")
    args = parser.parse_args()
    results = []
    failed = False
    for supplied in args.roots:
        root = supplied.resolve()
        try:
            results.append(observe(root))
        except Exception as error:
            failed = True
            results.append({"root": str(root), "probe_status": "INCONCLUSIVE", "error": str(error)})
    print(json.dumps(results, indent=2))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
