"""The Python SDK does not decide backend, storage or route admission.

Plan admission is one native table (`flow-local plan check --json`, ledger
`docs/reference/refusals.tsv`). This structural test parses (never imports)
every module of `python/flow_sdk` and lists each `raise` whose message names a
backend, a storage kind or a route. The execution request builders must have
none. Every other site is a ratchet entry with the migration stage
(evidence/development/r32-execution-design/PLAN.md) that removes it: a new
site, or a count above its entry, fails; a count below its entry fails too, so
the allowance falls with the code.

Message resolution follows `count_sdk_rules.py` from the execution design:
literals, f-string literal parts, concatenation, `%`/`.format` left operands,
both arms of a conditional and module-level string constants.
"""

import ast
from collections import Counter
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "python/flow_sdk"

ROUTE = re.compile(
    r"PostgreSQL|SQLite|--postgres|artifact.root|object.store|byte artifacts|"
    r"\bplacement|\bplaced\b|materializ|\blinked\b|\broute|unconfigured|dedicated-socket|\bS3\b",
    re.IGNORECASE,
)
MESSAGE_SECOND_ARG = {"_declaration_error"}

# The execution request builders: their rule bodies moved to the native table.
REQUEST_BUILDERS = {
    ("local.py", "_execution_request"),
    ("local.py", "_run_request"),
    ("local.py", "_resume_linked_request"),
}

# (module, enclosing function) -> (route-naming raises, removing stage).
ALLOWED = {
    ("_local_cli.py", "_configured_execution"): (1, "stage 3: typed configuration on every route"),
    ("_local_cli.py", "main"): (6, "stage 7: landing and civil publication options"),
    ("_local_worker.py", "_request_message"): (4, "stage 6: worker materialization protocol"),
    ("local.py", "_task_options"): (1, "stage 5: once scopes"),
    ("local.py", "_plan"): (1, "stage 5: loss_policy authoring"),
    ("local.py", "_plan.declare"): (1, "stage 5: placement explain assets"),
    ("local.py", "_read_placement"): (3, "stage 4: placement file"),
    ("local.py", "_check_placement"): (17, "stage 4: placement document shape"),
    ("local.py", "_reject_objects"): (1, "stage 3: object routes"),
    ("local.py", "_reject_subsettable"): (1, "stage 6: selected materialization"),
    ("local.py", "_reject_all_done"): (1, "stage 2: trigger rules"),
    ("local.py", "_reject_extended_retry"): (1, "stage 2: retry policy"),
    ("local.py", "_check_once_plan"): (1, "stage 5: once scopes"),
    ("local.py", "_reject_once"): (1, "stage 5: once scopes"),
    ("local.py", "_reject_loss_policy"): (1, "stage 5: loss policy"),
    ("local.py", "_reject_deadlines"): (1, "stage 2: deadlines"),
    ("local.py", "_check_restricted_execution_tasks"): (1, "stage 2: deadlines with retry"),
    ("local.py", "_check_linked_object_tasks"): (1, "stage 5: linked object reruns"),
    ("local.py", "_rerun_request"): (2, "stage 5: linked reruns"),
    ("local.py", "_placement_domain_request"): (3, "stage 4: placement domains"),
    ("local.py", "explain"): (2, "stage 4: placement explain"),
    ("local.py", "_placement_read"): (2, "stage 4: placement reports"),
    ("local.py", "discover_worker_placement"): (2, "stage 4: placement reports"),
    ("local.py", "_placement_domain"): (2, "stage 4: placement domains"),
    ("local.py", "_materialization_report"): (2, "stage 6: materialization reports"),
    ("local.py", "_mixed_producer"): (1, "stage 6: materialization"),
    ("local.py", "_materialization_graph"): (11, "stage 6: materialization graph shapes"),
    ("local.py", "materialize"): (6, "stage 6: materialization"),
    ("local.py", "restore_materialization_artifact"): (2, "stage 6: materialization restore"),
    ("local.py", "_recovery"): (2, "stage 5: restore and recovery"),
    ("local.py", "provision_postgres"): (1, "stage 4: shared deployments"),
    ("local.py", "_approved_plan"): (1, "stage 7: approved runs"),
}


def _constants(tree):
    constants = {}
    for node in tree.body:
        if (isinstance(node, ast.Assign) and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)):
            text = _resolve(node.value, constants)
            if text is not None:
                constants[node.targets[0].id] = text
    return constants


def _resolve(node, constants):
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else None
    if isinstance(node, ast.Name):
        return constants.get(node.id)
    if isinstance(node, ast.JoinedStr):
        parts = []
        for value in node.values:
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                parts.append(value.value)
            else:
                inner = (_resolve(value.value, constants)
                         if isinstance(value, ast.FormattedValue) else None)
                parts.append(inner if inner is not None else "{}")
        return "".join(parts)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _resolve(node.left, constants), _resolve(node.right, constants)
        if left is None and right is None:
            return None
        return (left if left is not None else "{}") + (right if right is not None else "{}")
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mod):
        return _resolve(node.left, constants)
    if isinstance(node, ast.IfExp):
        arms = [_resolve(node.body, constants), _resolve(node.orelse, constants)]
        arms = [arm for arm in arms if arm is not None]
        return " | ".join(arms) if arms else None
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr == "format"):
        return _resolve(node.func.value, constants)
    return None


def route_raises():
    """(module, function) -> list of route-naming raise messages."""
    found = {}
    for path in sorted(PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        constants = _constants(tree)

        def visit(node, scope):
            for child in ast.iter_child_nodes(node):
                inner = scope
                if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    inner = child.name if scope == "<module>" else f"{scope}.{child.name}"
                elif isinstance(child, ast.Raise) and isinstance(child.exc, ast.Call):
                    call = child.exc
                    name = (call.func.id if isinstance(call.func, ast.Name)
                            else getattr(call.func, "attr", None))
                    index = 1 if name in MESSAGE_SECOND_ARG else 0
                    if len(call.args) > index:
                        message = _resolve(call.args[index], constants)
                        if message is not None and ROUTE.search(message):
                            found.setdefault((path.name, scope), []).append(
                                f"line {child.lineno}: {' '.join(message.split())}"
                            )
                visit(child, inner)

        visit(tree, "<module>")
    return found


class SdkRouteRules(unittest.TestCase):
    def test_request_builders_hold_no_route_rules(self):
        found = route_raises()
        for site in sorted(REQUEST_BUILDERS):
            with self.subTest(site=site):
                self.assertNotIn(site, found, found.get(site))
                self.assertNotIn(site, ALLOWED)

    def test_route_naming_raises_only_ratchet_down(self):
        found = route_raises()
        counts = Counter({site: len(messages) for site, messages in found.items()})
        for site in sorted(set(counts) | set(ALLOWED)):
            allowed = ALLOWED.get(site, (0, "new"))[0]
            with self.subTest(site=site):
                self.assertEqual(
                    counts[site], allowed,
                    f"{site} raises route-naming messages {found.get(site, [])}; a new rule "
                    "belongs in the native admission table (flow-local plan check), and a "
                    "removed one lowers its ALLOWED entry",
                )

    def test_scanner_sees_the_retired_rule_texts(self):
        # The scanner recognises the kind of message the request builders used to raise.
        for message in (
            "once requires an unconfigured scalar SQLite or PostgreSQL run",
            "output_codec requires a supported object run/resume with --artifact-root",
            "object_store requires PostgreSQL run or resume",
            "placement domains require dedicated PostgreSQL",
            "linked output_codec requires built-in JSON",
        ):
            self.assertRegex(message, ROUTE)
        for message in ("PREPARED_NATIVE_REPLACEMENT_REFUSED", "workers must be 1 or 2"):
            self.assertNotRegex(message, ROUTE)


if __name__ == "__main__":
    unittest.main()
