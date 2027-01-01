"""Build and check the explicitly maintained public docs."""

import argparse
import ast
import inspect
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import textwrap
import tomllib
from html.parser import HTMLParser
from tempfile import mkdtemp
from urllib.parse import unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent))
try:
    import feature_status
finally:
    sys.path.pop(0)

ROOT = Path(__file__).resolve().parents[1]
OUTPUT_ROOT = (
    Path(os.environ["RUSTFLOW_DOCS_OUTPUT_ROOT"]).expanduser().resolve()
    if "RUSTFLOW_DOCS_OUTPUT_ROOT" in os.environ
    else (Path.home() / ".cache/rustflow-docs").resolve()
)
PUBLIC_PAGES = {
    "Home": "index.md",
    "Why RustFlow": "learn/why.md",
    "Install": "learn/install.md",
    "Choose what to install": "learn/choose-what-to-install.md",
    "Concepts": "concepts/index.md",
    "How a run executes": "concepts/execution.md",
    "Tasks, assets and partitions": "concepts/tasks-and-assets.md",
    "Plans, revisions and runs": "concepts/plans-and-runs.md",
    "The deployment model": "concepts/deployment-model.md",
    "Security and trust boundaries": "concepts/security.md",
    "SQLite and PostgreSQL": "concepts/stores.md",
    "Loss, holds and recovery": "concepts/recovery.md",
    "Exit statuses": "reference/exit-status.md",
    "What RustFlow guarantees": "concepts/guarantees.md",
    "Trade-offs and when not to use RustFlow": "concepts/trade-offs.md",
    "Performance": "concepts/performance.md",
    "Tutorial": "learn/tutorial/index.md",
    "1. Your first flow": "learn/tutorial/first-flow.md",
    "2. Stop and continue": "learn/tutorial/stop-and-continue.md",
    "3. Pass values between tasks": "learn/tutorial/values.md",
    "4. When a task fails": "learn/tutorial/failure.md",
    "5. When a runner disappears": "learn/tutorial/held.md",
    "6. Describe your data": "learn/tutorial/assets.md",
    "7. Make it a project": "learn/tutorial/project.md",
    "8. Run it on a schedule": "learn/tutorial/schedule.md",
    "9. Backfill past dates": "learn/tutorial/backfill.md",
    "10. Share the work": "learn/tutorial/shared.md",
    "11. See what happened": "learn/tutorial/observe.md",
    "Download World Bank data and write a CSV": "learn/examples/world-bank-etl.md",
    "Build an asset pipeline in YAML": "learn/examples/yaml-assets.md",
    "Write Python tasks": "guides/author/tasks.md",
    "Pass values and choose a codec": "guides/author/values.md",
    "Author a DAG in YAML": "guides/author/yaml.md",
    "Open a resource around a task": "guides/author/resources.md",
    "Run something after success or failure": "guides/author/hooks.md",
    "Fan out over keys": "guides/author/fan-out.md",
    "Read run parameters": "guides/author/run-context.md",
    "Store large values on disk or in S3": "guides/deploy/storage.md",
    "Declare asset roles": "guides/data/asset-roles.md",
    "Control task order": "guides/author/order.md",
    "Resume a run": "guides/run/resume.md",
    "Retry failed tasks": "guides/run/retry.md",
    "Resolve a held task": "guides/run/held-task.md",
    "Protect an effect that must happen once": "guides/run/once-only.md",
    "Set deadlines and budgets": "guides/run/deadlines.md",
    "Start an external job and wait for it": "guides/run/external-jobs.md",
    "Rerun selected tasks": "guides/run/rerun.md",
    "Cancel work": "guides/run/cancel.md",
    "Lay out a project": "guides/automate/projects.md",
    "Plan and apply": "guides/automate/plan-apply.md",
    "Run flows on a schedule": "guides/automate/schedules.md",
    "Start a flow when something happens": "guides/automate/triggers.md",
    "Backfill": "guides/automate/backfills.md",
    "Start runs from a sensor": "guides/automate/sensors.md",
    "Limit how many tasks run at once": "guides/automate/limits.md",
    "Pace calls to a rate-limited service": "guides/automate/pacing.md",
    "Declare assets and materialize them": "guides/data/assets.md",
    "Check an asset": "guides/data/checks.md",
    "Decide recovery automatically": "guides/automate/recovery-evaluators.md",
    "The one scheduled command": "guides/deploy/scheduled-command.md",
    "Create a shared deployment": "guides/deploy/shared-deployment.md",
    "Run workers": "guides/deploy/workers.md",
    "Choose which worker runs a task": "guides/deploy/placement.md",
    "Limit concurrent runs of a flow": "guides/deploy/run-concurrency.md",
    "Set up database roles": "guides/deploy/database-roles.md",
    "Keep and remove old runs and values": "guides/deploy/retention.md",
    "Run maintenance": "guides/deploy/maintenance.md",
    "Restore a deployment": "guides/deploy/restore.md",
    "Inspect runs and tasks": "guides/observe/inspect.md",
    "Export the catalog and open the UI": "guides/observe/catalog.md",
    "Emit OpenLineage events": "guides/observe/openlineage.md",
    "Import OpenLineage events": "guides/observe/openlineage-import.md",
    "Export run history": "guides/observe/history.md",
    "Partition assets": "guides/data/partitions.md",
    "Read partitioned inputs": "guides/data/partition-inputs.md",
    "Find and refresh stale partitions": "guides/data/partition-status.md",
    "Capture new data from a source": "guides/data/sources.md",
    "Load each new version once": "guides/data/consumers.md",
    "Process days in order": "guides/data/streams.md",
    "Project file": "reference/project-file.md",
    "Project plan file": "reference/project-plan.md",
    "YAML DAG": "reference/yaml-dag.md",
    "Supported platforms": "reference/platforms.md",
    "Glossary": "reference/glossary.md",
    "Compare with other tools": "about/compare.md",
    "Release notes": "about/release-notes.md",
    "Licence and notices": "about/licence.md",
    "Build and test from source": "development/build-and-test.md",
    "Native engine boundaries": "architecture/engine.md",
    "SDK and integrations": "adr/sdk-first.md",
    "Native acceptance and task success": "adr/native-acceptance.md",
    "Local and shared deployment profiles": "adr/operational-profiles.md",
    "Lifecycle and authority": "adr/lifecycle-authority.md",
    "Identity and initial-release format policy": "adr/identity-and-compatibility.md",
}
PUBLIC_ASSETS = (
    "screenshots/catalog-run-discovery.png",
    "screenshots/catalog-run-detail.png",
    "screenshots/catalog-scheduled-empty.png",
    "screenshots/catalog-ordered-backlog.png",
    "screenshots/catalog-native-confirmation.png",
    "screenshots/catalog-asset-roles.png",
    "stylesheets/extra.css",
)
# Top-level navigation tabs and the public pages under each, in order. A
# (group, pages) entry is a titled sidebar group. Every public page and every
# entry of GENERATED_PAGES (by its page, or its directory for a set of pages)
# appears exactly once.
NAV_SECTIONS = {
    "Home": ["index.md"],
    "Learn": [
        ("Start", [
            "learn/why.md",
            "learn/install.md",
            "learn/choose-what-to-install.md",
        ]),
        ("Tutorial", [
            "learn/tutorial/index.md",
            "learn/tutorial/first-flow.md",
            "learn/tutorial/stop-and-continue.md",
            "learn/tutorial/values.md",
            "learn/tutorial/failure.md",
            "learn/tutorial/held.md",
            "learn/tutorial/assets.md",
            "learn/tutorial/project.md",
            "learn/tutorial/schedule.md",
            "learn/tutorial/backfill.md",
            "learn/tutorial/shared.md",
            "learn/tutorial/observe.md",
        ]),
        ("Worked examples", [
            "learn/examples/world-bank-etl.md",
            "learn/examples/yaml-assets.md",
        ]),
    ],
    "Guides": [
        ("Author", [
            "guides/author/tasks.md",
            "guides/author/values.md",
            "guides/author/yaml.md",
            "guides/author/order.md",
            "guides/author/resources.md",
            "guides/author/hooks.md",
            "guides/author/fan-out.md",
            "guides/author/run-context.md",
        ]),
        ("Data", [
            "guides/data/assets.md",
            "guides/data/checks.md",
            "guides/data/asset-roles.md",
            "guides/data/partitions.md",
            "guides/data/partition-inputs.md",
            "guides/data/partition-status.md",
            "guides/data/sources.md",
            "guides/data/consumers.md",
            "guides/data/streams.md",
        ]),
        ("Run and recover", [
            "guides/run/resume.md",
            "guides/run/retry.md",
            "guides/run/rerun.md",
            "guides/run/cancel.md",
            "guides/run/held-task.md",
            "guides/run/once-only.md",
            "guides/run/external-jobs.md",
            "guides/run/deadlines.md",
        ]),
        ("Automate", [
            "guides/automate/projects.md",
            "guides/automate/plan-apply.md",
            "guides/automate/schedules.md",
            "guides/automate/triggers.md",
            "guides/automate/sensors.md",
            "guides/automate/backfills.md",
            "guides/automate/limits.md",
            "guides/automate/pacing.md",
            "guides/automate/recovery-evaluators.md",
        ]),
        ("Deploy and operate", [
            "guides/deploy/scheduled-command.md",
            "guides/deploy/shared-deployment.md",
            "guides/deploy/workers.md",
            "guides/deploy/placement.md",
            "guides/deploy/run-concurrency.md",
            "guides/deploy/database-roles.md",
            "guides/deploy/retention.md",
            "guides/deploy/storage.md",
            "guides/deploy/maintenance.md",
            "guides/deploy/restore.md",
        ]),
        ("Observe", [
            "guides/observe/inspect.md",
            "guides/observe/catalog.md",
            "guides/observe/openlineage.md",
            "guides/observe/openlineage-import.md",
            "guides/observe/history.md",
        ]),
    ],
    "Concepts": [
        ("How it works", [
            "concepts/index.md",
            "concepts/execution.md",
            "concepts/tasks-and-assets.md",
            "concepts/plans-and-runs.md",
            "concepts/deployment-model.md",
            "concepts/stores.md",
        ]),
        ("Guarantees", [
            "concepts/guarantees.md",
            "concepts/recovery.md",
            "concepts/security.md",
        ]),
        ("Choosing RustFlow", [
            "concepts/trade-offs.md",
            "concepts/performance.md",
        ]),
    ],
    "Reference": [
        "reference/cli",
        "reference/sdk",
        ("Files", [
            "reference/project-file.md",
            "reference/project-plan.md",
            "reference/yaml-dag.md",
        ]),
        ("Limits and errors", [
            "reference/limits.md",
            "reference/diagnostics.md",
            "reference/runtime-errors.md",
            "reference/states.md",
            "reference/exit-status.md",
            "reference/environment.md",
        ]),
        "reference/feature-status.md",
        "reference/platforms.md",
        "reference/glossary.md",
    ],
    "About": [
        "about/compare.md",
        "about/release-notes.md",
        ("Contributing", [
            "development/build-and-test.md",
            "architecture/engine.md",
            "adr/sdk-first.md",
            "adr/native-acceptance.md",
            "adr/operational-profiles.md",
            "adr/lifecycle-authority.md",
            "adr/identity-and-compatibility.md",
        ]),
        "about/licence.md",
    ],
}


def section_pages(section):
    """The public pages of one navigation tab, groups flattened, in order."""
    public = set(PUBLIC_PAGES.values())
    return [page for entry in NAV_SECTIONS[section]
            for page in (entry[1] if isinstance(entry, tuple) else [entry])
            if page in public]


SNIPPET = re.compile(r'^[ \t]*-+8<-+[ \t]+"([^"\n]+)"[ \t]*$', re.MULTILINE)


def read_source(root, relative):
    path = root / relative
    if path.resolve() != path or not path.is_file():
        raise ValueError(f"expected regular canonical source: {relative}")
    return path.read_bytes()


def public_sources(root):
    return {page: read_source(root, f"docs/{page}") for page in PUBLIC_PAGES.values()}


def fenced(text, language=""):
    fence = "`" * max(3, 1 + max(map(len, re.findall(r"`+", text)), default=0))
    return f"{fence}{language}\n{text}\n{fence}\n"


# Generated reference pages. Each is committed under docs/ and rebuilt by
# `public_docs.py generate`; the site build refuses a committed page that
# differs from its regenerated text, so a reviewer sees reference changes in
# the diff that causes them.
GENERATED_NOTICE = (
    "<!-- Generated by `python3 tools/public_docs.py generate` from {source}. "
    "Do not edit by hand. -->\n"
)
SDK_MODULE = "python/rflow/local.py"
REFUSALS = "docs/reference/refusals.tsv"
# The CLI page is argparse output, whose usage layout changed between Python
# minor versions. One pinned interpreter keeps the committed text stable.
CLI_PYTHON = "python3.14"
LIMIT_MEANINGS = {
    "artifact_bytes": "Largest byte artifact of the earlier implementation "
    "(mapped windows and `--artifact-root` byte results), in bytes.",
    "asset_checks": "Declared asset checks of one task.",
    "assets_per_task": "Declared assets of one `rflow run` or `rflow materialize` task.",
    "codec_source_files": "Source files hashed for one pinned "
    "custom-codec package.",
    "keyed_child_bytes": "Largest keyed-children result of one task, in bytes.",
    "keyed_children": "Children one keyed-children result may name (its rows).",
    "materialization_assets": "Declared assets of one task materialized on "
    "the earlier implementation (mapped windows).",
    "once_scopes": "Once-only write scopes (`once=`) of one task.",
    "plan_assets": "Declared assets of one plan.",
    "plan_source_bytes": "Bytes of one plan's source file. Every attempt "
    "imports the plan's module and runs its top level.",
    "plan_tasks_ceiling": "Highest task limit a deployment may configure for one plan.",
    "plan_tasks_default": "Task limit of one plan when the deployment does "
    "not configure one.",
    "project_yaml_bytes": "Bytes of one project YAML file: `rflow_project.yml`, "
    "a `config-paths` fragment or the `targets-file`. A larger file is refused "
    "with `PROJECT_YAML_TOO_LARGE`.",
    "recorded_assets": "Assets one task records (its declared assets).",
    "request_bytes": "Bytes of one complete plan request: the source plus "
    "every task declaration.",
    "route_task_inputs": "Data inputs, and distinct predecessor tasks, of one task "
    "on the earlier implementation: approved PostgreSQL runs and capture links.",
    "route_tasks": "Tasks of one plan of the earlier implementation's forms "
    "that read their whole graph per attempt: named returns, "
    "once-only scopes, mapped windows and linked "
    "rerun selections.",
    "source_bytes": "Source bytes of the single-source routes: typed "
    "configuration, capture workspaces and YAML materialization.",
    "task_inputs": "Data inputs (parameters bound to another task's output) of one "
    "task on the execution engine; each is also one of its `task_predecessors`.",
    "task_predecessors": "Predecessors of one task on the execution engine: one per "
    "data input and one per `after` entry that no input names. More, or more data "
    "inputs, is refused with `TASK_PREDECESSORS_LIMIT` by `rflow plan` and by apply "
    "and run alike.",
    "task_resources": "Resource bindings of one task.",
    "wire_bytes": "Bytes of one message other than a whole plan: repair "
    "proposals and worker replies.",
}
# The step that consults each phase of the table, as a section title.
REFUSAL_PHASES = {
    "wire": "Reading the plan",
    "request": "Checking the command's options",
    "admission": "Admitting the plan",
    "window": "Selecting a window",
    "mapping": "Expanding a mapped task",
}


def signature(node):
    if isinstance(node, ast.ClassDef):
        bases = [*node.bases, *node.keywords]
        suffix = f"({', '.join(map(ast.unparse, bases))})" if bases else ""
        return f"class {node.name}{suffix}"
    prefix = "async " if isinstance(node, ast.AsyncFunctionDef) else ""
    result = f" -> {ast.unparse(node.returns)}" if node.returns else ""
    items = parameters(node.args)
    line = f"{prefix}def {node.name}({', '.join(items)}){result}"
    if len(line) <= 88:
        return line
    return (
        f"{prefix}def {node.name}(\n"
        + "".join(f"    {item},\n" for item in items)
        + f"){result}"
    )


def parameters(args, *, skip_self=False):
    """One source string per parameter, with the `/` and `*` markers."""

    def one(arg, default=None):
        text = arg.arg + (f": {ast.unparse(arg.annotation)}" if arg.annotation else "")
        if default is not None:
            value = ast.unparse(default)
            # A private sentinel means "not passed"; its name is not API.
            value = "..." if value.startswith("_") else value
            text += (" = " if arg.annotation else "=") + value
        return text

    positional = [*args.posonlyargs, *args.args]
    defaults = [None] * (len(positional) - len(args.defaults)) + args.defaults
    items = [one(arg, default) for arg, default in zip(positional, defaults)]
    if args.posonlyargs:
        items.insert(len(args.posonlyargs), "/")
    if skip_self and positional and positional[0].arg in {"self", "cls"}:
        items.pop(0)
    if args.vararg:
        items.append("*" + one(args.vararg))
    elif args.kwonlyargs:
        items.append("*")
    items += [
        one(arg, default) for arg, default in zip(args.kwonlyargs, args.kw_defaults)
    ]
    if args.kwarg:
        items.append("**" + one(args.kwarg))
    return items


def code(text):
    fence = "`" * (1 + max(map(len, re.findall(r"`+", text)), default=0))
    pad = " " if text.startswith("`") or text.endswith("`") else ""
    return f"{fence}{pad}{text}{pad}{fence}"


def inline_markdown(text):
    """Prose as Markdown: code spans stay, other markup is literal."""
    out = []
    # A ``literal`` may wrap across a docstring line; it renders on one line.
    for piece in re.split(r"(``.+?``|`[^`\n]+`)", text, flags=re.DOTALL):
        if piece.startswith("`") and piece.endswith("`") and len(piece) > 1:
            out.append(code(re.sub(r"\s*\n\s*", " ", piece.strip("`"))))
        elif "`" in piece:
            raise ValueError(
                f"unbalanced backtick in docstring text: {piece.strip()!r}"
            )
        else:
            out.append(re.sub(r"([\\\[\]<>*|#])", r"\\\1", piece))
    return "".join(out)


def docstring_markdown(text):
    """Docstring prose as Markdown.

    Paragraphs are prose. A paragraph of ``>>>`` examples and a paragraph
    indented under its predecessor are code blocks, copied verbatim.
    """
    blocks = []
    for paragraph in re.split(r"\n[ \t]*\n", text.strip("\n")):
        lines = paragraph.splitlines()
        if lines[0].lstrip().startswith(">>>"):
            blocks.append(fenced(inspect.cleandoc(paragraph), "pycon").rstrip("\n"))
        elif blocks and all(line.startswith("    ") for line in lines):
            blocks.append(fenced(textwrap.dedent(paragraph), "text").rstrip("\n"))
        else:
            blocks.append(inline_markdown(paragraph).strip())
    return "\n\n".join(blocks) + "\n"


def attribute_docstrings(module):
    """Docstrings written as a string literal after a module-level assignment."""
    found = {}
    for node, following in zip(module.body, module.body[1:]):
        if (
            isinstance(node, ast.Assign)
            and isinstance(following, ast.Expr)
            and isinstance(following.value, ast.Constant)
            and isinstance(following.value.value, str)
        ):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    found[target.id] = inspect.cleandoc(following.value.value)
    return found


def summary_line(text):
    first = (text or "").strip().split("\n\n")[0].replace("\n", " ")
    return inline_markdown(first).strip() if first else ""


# Guides an entry of the SDK reference links to after its docstring
# (docstrings render as literal prose, so a link lives here). Targets are
# docs-relative pages.
SDK_GUIDES = {
    "defer": (("Start an external job and wait for it", "guides/run/external-jobs.md"),),
    "run_context": (("Start an external job and wait for it", "guides/run/external-jobs.md"),),
    "recovery": (("Start an external job and wait for it", "guides/run/external-jobs.md"),),
}


SDK_DIR = "reference/sdk"
# `rflow.local` by purpose, in the order a workflow uses it: (title, page,
# names). Each group is one page under SDK_DIR. Every name in `__all__`, and
# every other public class or function the module defines, belongs to one
# group; `check-generated` refuses a name that none lists.
SDK_GROUPS = (
    (
        "Author tasks",
        "tasks",
        (
            "task",
            "resource",
            "defer",
            "run_context",
            "RunContext",
            "RetryTask",
            "Throttled",
            "limit",
        ),
    ),
    (
        "Declare assets and roles",
        "assets",
        (
            "asset",
            "AssetResult",
            "COMPLETED_EMPTY",
            "AssetView",
            "Uses",
            "UndeclaredRole",
            "AssetData",
        ),
    ),
    (
        "Partition assets",
        "partitions",
        (
            "daily",
            "hourly",
            "weekly",
            "monthly",
            "static",
            "dynamic",
            "multi",
            "dimensions",
            "partition_keys",
            "partition_window",
            "window",
            "EMPTY",
            "Partitions",
            "Slices",
        ),
    ),
    (
        "Capture sources and load each version once",
        "sources",
        (
            "source",
            "Source",
            "Batch",
            "Batches",
            "latest",
            "UNCHANGED",
            "PortMapping",
        ),
    ),
    (
        "Process units in order",
        "streams",
        ("stream", "streams", "pass_unit", "set_stream_start"),
    ),
    ("Start runs from a sensor", "sensors", ("sensor", "RunRequest", "Evaluation")),
    (
        "Decide recovery automatically",
        "recovery-rules",
        ("recovery", "Recovery", "decisions", "Hold", "REPEAT_RISK"),
    ),
    ("Check a plan", "plan", ("plan", "list_tasks", "limits", "environment")),
    (
        "Run and inspect",
        "run",
        (
            "run",
            "inspect",
            "resume",
            "submit",
            "runs",
            "inspect_run",
            "explain_run",
            "rerun",
            "resume_linked",
            "cancel",
            "cancel_run",
        ),
    ),
    (
        "Materialize assets",
        "materialize",
        (
            "materialize",
            "inspect_materialization",
            "restore_artifact",
            "restore_materialization_artifact",
        ),
    ),
    (
        "Restore a deployment",
        "restore",
        ("recovery_status", "recovery_copy", "recovery_validate", "recovery_activate",
         "recovery_deactivate"),
    ),
    (
        "Errors",
        "errors",
        ("PlanRefused", "LocalCommandError", "LocalRunIncomplete", "AssetYamlError"),
    ),
    (
        "Earlier implementation: approved runs",
        "approved-runs",
        (
            "provision_postgres",
            "submit_run",
            "approve_run",
            "revoke_run",
            "approved_runs",
            "work_approved_runs",
        ),
    ),
)


def heading_anchor(title):
    """The default Markdown `toc` slug of a section heading."""
    return re.sub(r"[-\s]+", "-", re.sub(r"[^\w\s-]", "", title.lower())).strip("-")


def sdk_reference(root):
    """Render `rflow.local` from its source, without importing or executing it.

    One page per SDK_GROUPS group, and an index page of the groups.
    """
    module = ast.parse(read_source(root, SDK_MODULE))
    (exports,) = [
        ast.literal_eval(node.value)
        for node in module.body
        if isinstance(node, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets)
    ]
    attributes = attribute_docstrings(module)
    definitions = {}
    for node in module.body:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            # A later definition replaces @overload stubs of the same name.
            definitions[node.name] = node
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    definitions.setdefault(target.id, node)
    # An exported class or function defined in a sibling SDK module and
    # imported by name (`from ._structure import asset`) is read from there.
    for node in module.body:
        if isinstance(node, ast.ImportFrom) and node.level == 1 and node.module:
            wanted = {
                alias.name for alias in node.names
                if alias.asname is None and alias.name in exports
                and alias.name not in definitions
            }
            if not wanted:
                continue
            sibling = ast.parse(read_source(
                root, str(Path(SDK_MODULE).with_name(f"{node.module}.py")),
            ))
            for member in sibling.body:
                if isinstance(member, (ast.ClassDef, ast.FunctionDef)) and member.name in wanted:
                    definitions[member.name] = member
    others = sorted(
        name
        for name, node in definitions.items()
        if not name.startswith("_")
        and name not in exports
        and isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
    )

    def is_exception(node):
        for base in node.bases:
            name = ast.unparse(base)
            if name in {"Exception", "RuntimeError", "ValueError"} or (
                isinstance(definitions.get(name), ast.ClassDef)
                and is_exception(definitions[name])
            ):
                return True
        return False

    def entry(name):
        if name not in definitions:
            raise ValueError(
                f"cannot document rflow.local.{name}: no source declaration"
            )
        node = definitions[name]
        parts = [f"## {name}" + (f" {{ #{anchor(name)} }}" if anchor(name) != name.lower()
                                 else "") + "\n"]
        if isinstance(node, ast.Assign):
            if name not in attributes:
                raise ValueError(f"rflow.local.{name} has no docstring")
            parts.append(fenced(f"{name} = {ast.unparse(node.value)}", "python"))
            parts.append(docstring_markdown(attributes[name]))
            return "\n".join(parts)
        doc = ast.get_docstring(node)
        if not doc:
            raise ValueError(f"rflow.local.{name} has no docstring")
        if isinstance(node, ast.ClassDef):
            init = next(
                (
                    member
                    for member in node.body
                    if isinstance(member, ast.FunctionDef) and member.name == "__init__"
                ),
                None,
            )
            declaration = signature(node)
            if init is not None and not is_exception(node):
                # Exceptions are raised by the SDK, not constructed by callers.
                declaration += (
                    f"\n{name}({', '.join(parameters(init.args, skip_self=True))})"
                )
            parts.append(fenced(declaration, "python"))
            parts.append(docstring_markdown(doc))
            for member in node.body:
                if isinstance(
                    member, (ast.FunctionDef, ast.AsyncFunctionDef)
                ) and not member.name.startswith("_"):
                    parts.append(f"### {name}.{member.name}\n")
                    parts.append(fenced(signature(member), "python"))
                    if member_doc := ast.get_docstring(member):
                        parts.append(docstring_markdown(member_doc))
            return "\n".join(parts)
        parts.append(fenced(signature(node), "python"))
        parts.append(docstring_markdown(doc))
        if name in SDK_GUIDES:
            up = "../" * SDK_DIR.count("/") + "../"
            links = ", ".join(f"[{title}]({up}{target})" for title, target in SDK_GUIDES[name])
            parts.append(f"Guide: {links}.\n")
        return "\n".join(parts)

    def doc_of(name):
        node = definitions.get(name)
        if isinstance(node, ast.Assign):
            return attributes.get(name)
        return ast.get_docstring(node) if node is not None else None

    lowered = [name.lower() for _, _, names in SDK_GROUPS for name in names]

    def anchor(name):
        """The heading id of an entry: its lower-case name, and for a class
        whose name differs from a function's only in case, with `-class`."""
        clash = lowered.count(name.lower()) > 1 and name[:1].isupper()
        return name.lower() + ("-class" if clash else "")

    grouped = [name for _, _, names in SDK_GROUPS for name in names]
    if twice := sorted({name for name in grouped if grouped.count(name) > 1}):
        raise ValueError(f"SDK_GROUPS lists names in more than one group: {twice}")
    if unknown := sorted(set(grouped) - set(exports) - set(others)):
        raise ValueError(
            f"SDK_GROUPS names what rflow.local does not define publicly: {unknown}"
        )
    if rest := [name for name in [*exports, *others] if name not in grouped]:
        raise ValueError(f"name the SDK_GROUPS group of each public rflow.local name: {rest}")
    pages = {}
    for title, slug, names in SDK_GROUPS:
        table = "| Name | Summary |\n| --- | --- |\n" + "".join(
            f"| [{code(name)}](#{anchor(name)}) | {summary_line(doc_of(name))} |\n"
            for name in names
        )
        parts = [
            f"# {title}\n",
            GENERATED_NOTICE.format(source=f"`{SDK_MODULE}`"),
            f"Import these names from `rflow.local`, for example "
            f"`from rflow.local import {names[0]}`.",
        ]
        if hidden := [name for name in names if name not in exports]:
            parts[-1] += (
                " " + ", ".join(map(code, hidden))
                + (" is" if len(hidden) == 1 else " are")
                + " importable but not in `__all__`, so `from rflow.local import *` "
                "leaves it out."
            )
        parts[-1] += "\n"
        parts.append(table)
        parts.extend(entry(name) for name in names)
        pages[f"{SDK_DIR}/{slug}.md"] = "\n".join(parts)
    index = [
        "# Python SDK reference\n",
        GENERATED_NOTICE.format(source=f"`{SDK_MODULE}`"),
        "Workflows import from `rflow.local`, for example "
        "`from rflow.local import task`. Each page below lists the names for one "
        "purpose, with their signatures and docstrings. The pages are generated "
        "from the module source; Python keeps each docstring, so "
        "`help(rflow.local.task)` shows the same text. A workflow file may also "
        "import `run`, `resume` or any other name and call it under "
        "`if __name__ == \"__main__\":`, so that `python orders.py` runs it; see "
        "[`run`](run.md#run).\n",
        "| Page | Names |\n| --- | --- |\n" + "".join(
            f"| [{title}]({slug}.md) | "
            + ", ".join(f"[{code(name)}]({slug}.md#{anchor(name)})" for name in names)
            + " |\n"
            for title, slug, names in SDK_GROUPS
        ),
    ]
    pages[f"{SDK_DIR}/index.md"] = "\n".join(index)
    nav = [("Overview", f"{SDK_DIR}/index.md")] + [
        (title, f"{SDK_DIR}/{slug}.md") for title, slug, _ in SDK_GROUPS
    ]
    return pages, nav


CLI_CAPTURE = r"""
import argparse, contextlib, importlib, io, json, sys
sys.path.insert(0, sys.argv[1])
from rflow import _local_cli

pages = []

def walk(parser, path, summary):
    pages.append({"path": path, "summary": summary, "help": parser.format_help()})
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            summaries = {item.dest: item.help for item in action._choices_actions}
            for name, child in action.choices.items():
                # Hidden old command forms run but are not documented.
                if not path and name in _local_cli.HIDDEN:
                    continue
                walk(child, path + [name], summaries.get(name))

def printed(main, argv):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        try:
            main(argv)
        except SystemExit:
            pass
    return out.getvalue()

walk(_local_cli.build_parser(), [], None)
for words, owner, summary in _local_cli.DELEGATED:
    page = {"path": list(words), "summary": summary, "delegated": True, "help": None}
    if owner != "native":
        main = importlib.import_module("rflow." + owner).main
        # A second word is an option, such as `rerun SOURCE --parent RUN`.
        argv = [*words, "--help"] if len(words) == 1 else [
            words[0], "SOURCE", words[1], "VALUE", "--help"
        ]
        page["help"] = printed(main, argv)
    pages.append(page)
json.dump(pages, sys.stdout)
"""
# The help text of the commands the bundled native engine answers, kept
# current by a flow-cli test.
NATIVE_HELP = {"recovery": "docs/reference/recovery-help.txt"}
CLI_DIR = "reference/cli"
# Top-level commands by purpose, in the order a workflow uses them. A command
# not listed here appears under "Other commands".
CLI_GROUPS = (
    (
        "Run a workflow",
        (
            "plan",
            "list",
            "run",
            "inspect",
            "resume",
            "rerun",
            "rerun --parent",
            "cancel",
            "resume-linked",
            "runs",
        ),
    ),
    ("Check and explain", ("validate-asset-yaml", "environment", "explain")),
    ("Projects", ("project", "limits")),
    (
        "Automate a project",
        (
            "schedules", "triggers", "sensors", "backfills", "partitions", "streams", "sources",
            "consumers",
        ),
    ),
    (
        "Materialize assets",
        (
            "materialize",
            "inspect-materialization",
            "artifact-restore",
            "artifact-restore-materialization",
        ),
    ),
    (
        "Shared deployments and workers",
        (
            "deploy",
            "worker",
            "workers",
            "tasks",
            "policy",
            "domains",
            "maintenance",
            "retention",
        ),
    ),
    ("Recover", ("recovery", "restore")),
    ("History, lineage and catalog", ("history", "lineage", "catalog")),
    (
        "Earlier implementation",
        ("capture", "observation", "mapped", "check"),
    ),
)
# A sentence under a group's heading in the index.
CLI_GROUP_NOTES = {
    "Automate a project": (
        "Workers on a project target evaluate what these commands list: the "
        "`schedules:` and `triggers:` of `rflow_project.yml`, the `@sensor` "
        "functions of its flows, backfill campaigns and partition domains."
    ),
    "Earlier implementation": (
        "These commands belong to an earlier implementation that is being "
        "moved to the execution engine. Each works on a profile, workspace or "
        "registry of its own, outside a project, and does not combine with "
        "project targets. [Feature status](../feature-status.md) names what "
        "to use instead. `rflow check` is not a project's asset check: use a "
        "task's `checks=` for those."
    ),
}


def cli_python():
    if sys.version_info[:2] == (3, 14):
        return sys.executable
    found = shutil.which(CLI_PYTHON)
    if found is None:
        raise ValueError(
            f"the CLI reference pages are generated with {CLI_PYTHON}, because "
            "argparse lays out --help differently in each Python minor version; "
            f"install {CLI_PYTHON} on PATH (the docs tools environment itself "
            "uses an older Python)"
        )
    return found


def cli_help(root):
    """Capture every `--help` text of the `rflow` command line from the checkout."""
    env = {"COLUMNS": "80", "LANG": "C.UTF-8", "NO_COLOR": "1"}
    result = subprocess.run(
        [cli_python(), "-I", "-B", "-c", CLI_CAPTURE, str(root / "python")],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise ValueError(f"cannot read the flow argparse tree:\n{result.stderr}")
    pages = json.loads(result.stdout)
    for page in pages:
        if page.get("delegated") and page["help"] is None:
            source = NATIVE_HELP.get(" ".join(page["path"]))
            if source is None:
                raise ValueError(
                    f"name the native help of flow {page['path']} in NATIVE_HELP"
                )
            page["help"] = read_source(root, source).decode()
            page["native"] = True
    return pages


def cli_reference(root):
    """One page per top-level `rflow` command, and an index page by purpose."""
    entries = cli_help(root)

    def title(entry):
        return " ".join(["rflow", *entry["path"]])

    def sentence(text):
        return inline_markdown(text[0].upper() + text[1:] + ".") + "\n"

    def section(entry, depth):
        parts = [f"{'#' * depth} {title(entry)}\n"]
        if entry["summary"]:
            parts.append(sentence(entry["summary"]))
        if entry.get("native"):
            parts.append(
                "The bundled native engine prints this help; its lines are not "
                "wrapped.\n"
            )
        parts.append(fenced(entry["help"].rstrip("\n"), "text"))
        return parts

    pages = {}
    # The index row of each top-level command: (title, link, summary).
    rows = {}
    shared = {}
    for entry in entries:
        path = entry["path"]
        if not path or entry.get("delegated"):
            continue
        page = f"{CLI_DIR}/{path[0]}.md"
        if len(path) == 1:
            pages[page] = [
                f"# {title(entry)}\n",
                GENERATED_NOTICE.format(
                    source="the `rflow` command line in `python/rflow`"
                ),
                *section(entry, 2)[1:],
            ]
            rows[path[0]] = (title(entry), f"{path[0]}.md", entry["summary"])
        else:
            pages[page].extend(section(entry, min(len(path), 3)))
    argparse_pages = set(pages)
    # The page of each delegated help text; commands that print one help share it.
    shared = {}
    aliases = {}
    for entry in entries:
        if not entry.get("delegated"):
            continue
        name = " ".join(entry["path"])
        first = entry["path"][0]
        page = f"{CLI_DIR}/{first}.md"
        if page in argparse_pages:
            # A delegated form of an argparse command, such as `rerun --parent`.
            pages[page].extend(section(entry, 2))
            link = f"{first}.md#{heading_anchor(title(entry))}"
        elif entry["help"] in shared:
            owner = shared[entry["help"]]
            aliases[owner].append(title(entry))
            link = f"{owner}.md"
        else:
            shared[entry["help"]] = first
            aliases[first] = []
            pages[page] = [
                f"# {title(entry)}\n",
                GENERATED_NOTICE.format(
                    source="the `rflow` command line in `python/rflow`"
                ),
                *section(entry, 2)[1:],
            ]
            link = f"{first}.md"
        rows[name] = (title(entry), link, entry["summary"])
    for owner, names in aliases.items():
        if names:
            pages[f"{CLI_DIR}/{owner}.md"].insert(
                3,
                f"This page also covers {', '.join(map(code, names[:-1]))} and "
                f"{code(names[-1])}, which print the same help.\n"
                if len(names) > 1
                else f"This page also covers {code(names[0])}, which prints the same help.\n",
            )

    listed = {name for _, names in CLI_GROUPS for name in names}
    if unknown := sorted(listed - rows.keys()):
        raise ValueError(f"CLI_GROUPS names unknown rflow commands: {unknown}")
    groups = [(group, list(names)) for group, names in CLI_GROUPS]
    if rest := [name for name in rows if name not in listed]:
        groups.append(("Other commands", rest))

    index = [
        "# Command-line reference\n",
        GENERATED_NOTICE.format(source="the `rflow` command line in `python/rflow`"),
        "The `rflow` command is installed with the `rflow` "
        "package. Each command page shows the exact `--help` output, at 80 "
        "columns, of that command and its subcommands; run `rflow COMMAND "
        "--help` for the same text in a terminal. `rflow --version` prints the "
        "package version.\n",
    ]
    for group, names in groups:
        index.append(f"## {group}\n")
        if group in CLI_GROUP_NOTES:
            index.append(inline_markdown(CLI_GROUP_NOTES[group]) + "\n")
        index.append(
            "| Command | Summary |\n| --- | --- |\n"
            + "".join(
                f"| [{code(rows[name][0])}]({rows[name][1]}) | "
                f"{inline_markdown(rows[name][2] or '').strip()} |\n"
                for name in names
            )
        )
    texts = {f"{CLI_DIR}/index.md": "\n".join(index)}
    nav = [("Overview", f"{CLI_DIR}/index.md")]
    for group, names in groups:
        items = []
        for name in names:
            page = f"{CLI_DIR}/{rows[name][1].split('#')[0]}"
            if all(page != target for _, target in items) and page not in texts:
                items.append((rows[name][0], page))
                texts[page] = "\n".join(pages[page])
        if items:
            nav.append((group, items))
    if missing := sorted(pages.keys() - texts.keys()):
        raise ValueError(f"CLI pages outside the navigation: {missing}")
    return texts, nav


def limits_reference(root):
    """Render the native limits block that a flow-cli test keeps current."""
    text = read_source(root, SDK_MODULE).decode()
    match = re.search(
        r"^# BEGIN native limits[^\n]*\n(?:#[^\n]*\n)*_LIMITS = (\{.*?\n\})\n# END native limits$",
        text,
        re.DOTALL | re.MULTILINE,
    )
    if match is None:
        raise ValueError(f"{SDK_MODULE}: missing native limits block")
    limits = ast.literal_eval(match[1])
    if missing := sorted(limits.keys() - LIMIT_MEANINGS.keys()):
        raise ValueError(f"describe the new native limits in LIMIT_MEANINGS: {missing}")
    if stale := sorted(LIMIT_MEANINGS.keys() - limits.keys()):
        raise ValueError(f"remove retired limits from LIMIT_MEANINGS: {stale}")

    def amount(name, value):
        if name.endswith("_bytes") and value >= 1024:
            for unit, size in (("MiB", 1024 * 1024), ("KiB", 1024)):
                if value % size == 0:
                    return f"{value:,} ({value // size} {unit})"
        return f"{value:,}"

    rows = "".join(
        f"| {code(name)} | {amount(name, value)} | {LIMIT_MEANINGS[name]} |\n"
        for name, value in sorted(limits.items())
    )
    return "\n".join(
        [
            "# Limits\n",
            GENERATED_NOTICE.format(source="the native limits table"),
            "RustFlow refuses a plan or request that exceeds one of these "
            "bounds. `rflow limits native` prints the same values as JSON and adds "
            "`max_plan_tasks`, the plan task limit in effect. Set "
            "`RUSTFLOW_MAX_PLAN_TASKS` to a value from 1 to `plan_tasks_ceiling` "
            "to change that limit.\n",
            "| Name | Value | Meaning |\n| --- | --- | --- |\n" + rows,
        ]
    )


def diagnostics_reference(root):
    """Render the generated refusal ledger as tables of plan diagnostics."""
    lines = [
        line
        for line in read_source(root, REFUSALS).decode().splitlines()
        if line and not line.startswith("#")
    ]
    header, *records = (line.split("\t") for line in lines)
    if header != ["code", "phase", "lifted_when", "message", "hint"]:
        raise ValueError(f"{REFUSALS}: unexpected columns {header}")
    rows = {phase: [] for phase in REFUSAL_PHASES}
    for record in records:
        if len(record) != 5:
            raise ValueError(f"{REFUSALS}: malformed row {record}")
        name, phase, lifted_when, message, hint = record
        if phase not in REFUSAL_PHASES:
            raise ValueError(f"{REFUSALS}: describe phase {phase!r} in REFUSAL_PHASES")
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", name):
            raise ValueError(f"{REFUSALS}: invalid diagnostic code {name!r}")
        if lifted_when.startswith("semantic:"):
            status = (
                "By design. "
                + inline_markdown(lifted_when.removeprefix("semantic:").strip()).strip()
            )
        else:
            status = "Planned to be lifted"
        hint = inline_markdown(hint).strip()
        rows[phase].append(
            # The code is its own anchor: diagnostics.md#PLAN_TOO_LARGE.
            f'| <code id="{name}">{name.replace("_", "_<wbr>")}</code> | '
            f"{inline_markdown(message).strip()} | "
            f"{hint[0].upper() + hint[1:] if hint else ''} | {status} |\n"
        )
    parts = [
        "# Diagnostics and unsupported combinations\n",
        GENERATED_NOTICE.format(source=f"`{REFUSALS}`"),
        "RustFlow checks each plan and command against one native table "
        "of refusals. A refused `rflow` command exits with status 2 and "
        "prints each diagnostic on one line as "
        "`WHERE: CODE: message (task T); hint`. With `--check`, `rflow run`, "
        "`rflow resume`, `rflow resume-linked` and `rflow rerun` only check the "
        "request and run nothing: they print one JSON object, "
        "`{\"version\":1,\"ok\":...,\"diagnostics\":[...]}`, and exit with "
        "status 0 if the request is accepted or 1 if it is refused. From Python, "
        "the `PlanRefused` exception lists them in `codes` and `diagnostics`. "
        "Errors that a command meets while it works are listed under "
        "[runtime errors](runtime-errors.md).\n",
        "Most rows are combinations of features that the current release "
        "does not run together yet. Rows marked *By design* stay refused, for the reason given. "
        "Each section names the step that refuses.\n",
    ]
    for phase, title in REFUSAL_PHASES.items():
        if rows[phase]:
            parts.append(f"## {title}\n")
            parts.append(
                "| Code | Message | What to do | Status |\n| --- | --- | --- | --- |\n"
                + "".join(rows[phase])
            )
    return "\n".join(parts)


# Runtime errors: the codes `rflow` and the SDK print in a coded message
# (`CODE: message`) that are not plan refusals of the ledger above. The code
# is the inventory: `runtime_error_sites` finds every such code in the
# shipped sources, and RUNTIME_ERRORS says what each one means.
RUNTIME_ERRORS = "docs/reference/runtime-errors.toml"
# Where codes are defined: the messages of LITERAL_SOURCES, plus the code
# constants of the execution engine, whose diagnostics the commands print
# under their own code.
ENGINE_SOURCES = "crates/flow-engine/src"
# A code at the start of a message, or after a `prefix: `: `STORE_BUSY: ...`,
# `rflow: SENSOR_NOT_FOUND: ...` or `orders.py:3: INVALID_ASSET_BINDING: ...`.
# A `{...}` part is a template that the file's `refused` helper fills in
# (`ENGINE_ARTIFACT_RESTORE_{code}`).
CODED_MESSAGE = re.compile(
    r"(?:\A|: )([A-Z][A-Z0-9]*(?:_(?:[A-Z0-9]+|\{\w*\}))+|\{\w*\}(?:_[A-Z0-9]+)+): "
)
# A coded-refusal helper call: `refused("DEPLOY_STORE", ...)` or
# `refused(flow_engine::order::ORDER_STREAM_UNKNOWN, ...)`.
CODED_CALL = re.compile(
    r"\brefused\(\s*(?:\"([A-Z][A-Z0-9_]*)\"|(?:\w+::)*([A-Z][A-Z0-9_]+))\s*,"
)
CODE_CONSTANT = re.compile(
    r"^\s*(?:pub(?:\([\w:]+\))? )?const ([A-Z][A-Z0-9_]*): &(?:'static )?str = "
    r"\"([A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+)\";",
    re.MULTILINE,
)
TEST_MODULE = re.compile(r"^#\[cfg\(test\)\]\s*\nmod \w+ \{", re.MULTILINE)


def ledger_codes(root):
    """The codes of the plan refusal ledger, which `diagnostics.md` lists."""
    return {
        line.split("\t", 1)[0]
        for line in read_source(root, REFUSALS).decode().splitlines()
        if line and not line.startswith("#")
    } - {"code"}


def without_tests(text):
    found = TEST_MODULE.search(text)
    return text[: found.start()] if found else text


def engine_files(root):
    for path in sorted((root / ENGINE_SOURCES).rglob("*.rs")):
        relative = path.relative_to(root)
        if "conformance" in relative.parts or re.search(r"_tests?\.rs$", path.name):
            continue
        yield str(relative), path


def runtime_error_sites(root):
    """Each runtime error code with its `file:line` sites, outside the ledger.

    A code is a runtime error code when a message of the SDK or `rflow`
    starts with it, a `refused(CODE, ...)` helper prints it, or the
    execution engine defines it as a code constant (`const NAME: &str =
    "NAME"`), which the commands print with the engine's message.
    """
    sites = {}
    constants = {}
    for relative, path in [*literal_files(root), *engine_files(root)]:
        if path.suffix != ".rs":
            continue
        text = without_tests(path.read_text(encoding="utf-8"))
        for match in CODE_CONSTANT.finditer(text):
            constants.setdefault(match[1], set()).add(match[2])
            if relative.startswith(ENGINE_SOURCES) and match[1] == match[2]:
                line = text.count("\n", 0, match.start()) + 1
                sites.setdefault(match[2], []).append(f"{relative}:{line}")
    for relative, path in literal_files(root):
        text = path.read_text(encoding="utf-8")
        messages = python_messages if path.suffix == ".py" else rust_messages
        templates = set()
        for line, message in messages(text):
            for found in CODED_MESSAGE.findall(message):
                if "{" in found:
                    templates.add(re.sub(r"\{\w*\}", "{}", found))
                else:
                    sites.setdefault(found, []).append(f"{relative}:{line}")
        if path.suffix != ".rs":
            continue
        # The file's own `refused` helper fills its code template; without
        # one the code is the whole prefix (`deployment::refused`).
        if len(templates) > 1:
            raise ValueError(
                f"{relative}: a file has at most one code template, found {sorted(templates)}"
            )
        template = templates.pop() if templates else "{}"
        text = without_tests(text)
        for call in CODED_CALL.finditer(text):
            line = text.count("\n", 0, call.start()) + 1
            if call[1]:
                value = call[1]
            elif len(constants.get(call[2], ())) == 1:
                (value,) = constants[call[2]]
            else:
                raise ValueError(f"{relative}:{line}: cannot resolve the code constant {call[2]}")
            sites.setdefault(template.format(value), []).append(f"{relative}:{line}")
    for code in ledger_codes(root):
        sites.pop(code, None)
    return sites


def runtime_error_sources(root):
    """The files that `source` entries of RUNTIME_ERRORS name."""
    catalog = tomllib.loads(read_source(root, RUNTIME_ERRORS).decode())
    return sorted({entry["source"] for entry in catalog["codes"].values() if "source" in entry})


def runtime_errors(root):
    """The described runtime error codes by section, checked against the code."""
    catalog = tomllib.loads(read_source(root, RUNTIME_ERRORS).decode())
    if set(catalog) != {"sections", "codes"}:
        raise ValueError(f"{RUNTIME_ERRORS}: expected [sections.*] and [codes.*] tables")
    sections = catalog["sections"]
    for name, section in sections.items():
        if set(section) - {"title", "intro"} or not isinstance(section.get("title"), str):
            raise ValueError(f"{RUNTIME_ERRORS}: section {name} needs a title and an optional intro")
    sites = runtime_error_sites(root)
    ledger = ledger_codes(root)
    rows = {name: [] for name in sections}
    for name, entry in catalog["codes"].items():
        if not re.fullmatch(r"[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+", name):
            raise ValueError(f"{RUNTIME_ERRORS}: invalid code {name!r}")
        if set(entry) - {"section", "when", "next", "source"} or not all(
            isinstance(entry.get(key), str) and entry[key].strip()
            for key in ("section", "when", "next")
        ):
            raise ValueError(f"{RUNTIME_ERRORS}: {name} needs section, when and next")
        if entry["section"] not in rows:
            raise ValueError(f"{RUNTIME_ERRORS}: {name} names no section {entry['section']!r}")
        if name in ledger:
            raise ValueError(
                f"{RUNTIME_ERRORS}: {name} is a plan refusal; `diagnostics.md` lists it"
            )
        # A code printed from a value the scan cannot follow (a table of
        # codes, or the Python run outcomes) names the file that defines it.
        if "source" in entry:
            if name in sites:
                raise ValueError(f"{RUNTIME_ERRORS}: {name} is found in the code; remove its source")
            text = read_source(root, entry["source"]).decode()
            if f'"{name}"' not in text:
                raise ValueError(f"{RUNTIME_ERRORS}: {entry['source']} no longer defines {name}")
        elif name not in sites:
            raise ValueError(
                f"{RUNTIME_ERRORS}: no message prints {name}; remove it or name its source"
            )
        rows[entry["section"]].append((name, entry))
    if missing := sorted(sites.keys() - catalog["codes"].keys()):
        raise ValueError(
            f"describe the new runtime error codes in {RUNTIME_ERRORS}: "
            + ", ".join(f"{name} ({sites[name][0]})" for name in missing)
        )
    if empty := [name for name, found in rows.items() if not found]:
        raise ValueError(f"{RUNTIME_ERRORS}: sections without codes: {empty}")
    return sections, rows


def runtime_errors_reference(root):
    """Render the runtime error codes, section by section."""
    sections, rows = runtime_errors(root)
    parts = [
        "# Runtime errors\n",
        GENERATED_NOTICE.format(source=f"`{RUNTIME_ERRORS}`, checked against the code"),
        "These are the codes that `rflow` and the Python SDK report when a "
        "command cannot do what it was asked, apart from the plan refusals "
        "listed under [diagnostics](diagnostics.md). A refused command prints "
        "one line on standard error that contains `CODE: message`, where the "
        "message names the exact value that was refused. Unless a row says "
        "otherwise, the command exits with status 2. From Python, the same "
        "text is the message of the exception, usually `LocalCommandError` "
        "for a command and `ValueError` for a declaration.\n",
        "Most messages also say what was written. *Nothing was written* means "
        "that repeating the command after a fix is safe.\n",
    ]
    for name, section in sections.items():
        parts.append(f"## {section['title']}\n")
        if section.get("intro"):
            parts.append(inline_markdown(section["intro"].strip()) + "\n")
        parts.append(
            "| Code | When it happens | What to do |\n| --- | --- | --- |\n"
            + "".join(
                f'| <code id="{code_name}">{code_name.replace("_", "_<wbr>")}</code> | '
                f"{inline_markdown(entry['when'].strip())} | "
                f"{inline_markdown(entry['next'].strip())} |\n"
                for code_name, entry in sorted(rows[name])
            )
        )
    return "\n".join(parts)


# Task and run states: the state vocabularies of the store schema, with
# the meaning of each state from STATES. The code is the inventory: a state
# added to or removed from a vocabulary fails `check-generated` until
# STATES describes exactly the stored spellings.
STATES = "docs/reference/states.toml"


def prose(text):
    """Hand-written Markdown from a reference TOML, safe inside a table cell."""
    return text.strip().replace("|", "\\|")



STATES_SOURCE = "crates/flow-store-api/src/rows.rs"
VOCABULARY = re.compile(
    r"^vocabulary! \{\n(?:\s*///[^\n]*\n)*\s*(\w+) \{\n((?:\s*\w+ => \"[a-z_]+\",\n)+)\s*\}\n\}",
    re.MULTILINE,
)


def state_vocabularies(root):
    """Each `vocabulary!` of the store schema: name -> stored spellings, in order."""
    text = read_source(root, STATES_SOURCE).decode()
    return {
        match[1]: re.findall(r'=> "([a-z_]+)"', match[2])
        for match in VOCABULARY.finditer(text)
    }


def terminal_states(root, name):
    """The spellings `NAME::is_terminal` accepts, or None when it has none."""
    text = read_source(root, STATES_SOURCE).decode()
    found = re.search(
        rf"impl {name} \{{.*?fn is_terminal\(self\) -> bool \{{\s*matches!\(\s*self,([^)]*)\)",
        text, re.DOTALL)
    if found is None:
        return None
    body = re.search(rf"{name} \{{\n((?:\s*\w+ => \"[a-z_]+\",\n)+)", text)[1]
    spelling = dict(re.findall(r'(\w+) => "([a-z_]+)"', body))
    return {spelling[variant] for variant in re.findall(r"Self::(\w+)", found[1])}


def states_reference(root):
    """Render each described state vocabulary, checked against the schema."""
    catalog = tomllib.loads(read_source(root, STATES).decode())
    vocabularies = state_vocabularies(root)
    parts = [
        "# Task and run states\n",
        GENERATED_NOTICE.format(source=f"`{STATES}`, checked against the store schema"),
        "These are the states that `rflow inspect`, `rflow runs list` and the "
        "Python SDK report, spelled as they are stored. The same states apply on "
        "SQLite and PostgreSQL.\n",
    ]
    if set(catalog) != {"vocabulary"}:
        raise ValueError(f"{STATES}: expected [[vocabulary]] tables only")
    for entry in catalog["vocabulary"]:
        name = entry.get("name")
        if not {"name", "title", "intro", "states"} <= set(entry) <= {
                "name", "title", "intro", "states", "column"}:
            raise ValueError(f"{STATES}: vocabulary {name} needs name, title, intro and states, "
                             "and may set column")
        column = entry.get("column", "State")
        if name not in vocabularies:
            raise ValueError(f"{STATES}: {STATES_SOURCE} has no vocabulary {name}")
        states = entry["states"]
        stored = vocabularies[name]
        if missing := [state for state in stored if state not in states]:
            raise ValueError(f"{STATES}: describe the {name} states {missing}")
        if stale := sorted(states.keys() - set(stored)):
            raise ValueError(f"{STATES}: {name} has no states {stale}; remove them")
        if empty := [state for state, meaning in states.items()
                     if not isinstance(meaning, str) or not meaning.strip()]:
            raise ValueError(f"{STATES}: {name} states without a meaning: {empty}")
        terminal = terminal_states(root, name)
        parts.append(f"## {entry['title']}\n")
        parts.append(prose(entry["intro"].strip()) + "\n")
        if terminal is None:
            parts.append(f"| {column} | Meaning |\n| --- | --- |\n" + "".join(
                f"| {code(state)} | {prose(states[state].strip())} |\n"
                for state in stored))
        else:
            parts.append(f"| {column} | Final | Meaning |\n| --- | --- | --- |\n" + "".join(
                f"| {code(state)} | {'yes' if state in terminal else 'no'} | "
                f"{prose(states[state].strip())} |\n"
                for state in stored))
    return "\n".join(parts)


# Environment variables: every `RUSTFLOW_*` name that the shipped sources
# read, with its meaning from ENVIRONMENT. A name only a test or a fault
# injection reads is declared there as `internal`, with the reason, and is
# not listed on the page; names that start with `RUSTFLOW_TEST_` are tests'
# own.
ENVIRONMENT = "docs/reference/environment.toml"
ENVIRONMENT_SOURCES = ("python/rflow", "crates")
ENVIRONMENT_NAME = re.compile(r"(?<![\w])RUSTFLOW_[A-Z0-9_]*[A-Z0-9]")
# Files that are not shipped behaviour: tests, benches and test support.
ENVIRONMENT_SKIPPED = re.compile(
    r"(?:^|/)(?:tests?|benches|examples|conformance|testkit)(?:/|$)"
    r"|(?:^|/|_)tests?(?:_\w+)?\.rs$|/\w*_tests?\.py$"
)


def environment_sources(root):
    """The shipped Python and Rust sources the environment scan reads, relative to root."""
    for base in ENVIRONMENT_SOURCES:
        for path in sorted((root / base).rglob("*")):
            relative = str(path.relative_to(root))
            if path.suffix not in {".py", ".rs"} or not path.is_file():
                continue
            if not ENVIRONMENT_SKIPPED.search(relative.removeprefix(base)):
                yield relative


def environment_sites(root):
    """Each `RUSTFLOW_*` name of the shipped sources, with its `file:line` sites."""
    sites = {}
    for relative in environment_sources(root):
        text = (root / relative).read_text(encoding="utf-8")
        if relative.endswith(".rs"):
            text = without_tests(text)
        for match in ENVIRONMENT_NAME.finditer(text):
            if match[0].startswith("RUSTFLOW_TEST_"):
                continue
            line = text.count("\n", 0, match.start()) + 1
            sites.setdefault(match[0], []).append(f"{relative}:{line}")
    return sites


def environment_reference(root):
    """Render the environment variables RustFlow reads, checked against the code."""
    catalog = tomllib.loads(read_source(root, ENVIRONMENT).decode())
    if set(catalog) != {"sections", "variables"}:
        raise ValueError(f"{ENVIRONMENT}: expected [sections.*] and [variables.*] tables")
    sites = environment_sites(root)
    sections = catalog["sections"]
    rows = {name: [] for name in sections}
    for name, entry in catalog["variables"].items():
        if name not in sites:
            raise ValueError(f"{ENVIRONMENT}: no shipped source reads {name}; remove it")
        if "internal" in entry:
            if set(entry) != {"internal"} or not entry["internal"].strip():
                raise ValueError(f"{ENVIRONMENT}: {name} is internal, with a reason only")
            continue
        if set(entry) - {"section", "meaning", "default"} or not all(
            isinstance(entry.get(key), str) and entry[key].strip()
            for key in ("section", "meaning")
        ):
            raise ValueError(f"{ENVIRONMENT}: {name} needs a section and a meaning")
        if entry["section"] not in rows:
            raise ValueError(f"{ENVIRONMENT}: {name} names no section {entry['section']!r}")
        rows[entry["section"]].append((name, entry))
    if missing := sorted(sites.keys() - catalog["variables"].keys()):
        raise ValueError(
            f"describe the new environment variables in {ENVIRONMENT}: "
            + ", ".join(f"{name} ({sites[name][0]})" for name in missing)
        )
    if empty := [name for name, found in rows.items() if not found]:
        raise ValueError(f"{ENVIRONMENT}: sections without variables: {empty}")
    parts = [
        "# Environment variables\n",
        GENERATED_NOTICE.format(source=f"`{ENVIRONMENT}`, checked against the code"),
        "These are the environment variables that `rflow` and the Python SDK "
        "read. Each is optional unless a command's help says it needs it. "
        "A task process receives the whole environment of the worker that "
        "starts it, unfiltered, so your tasks can read their own variables.\n",
    ]
    for name, section in sections.items():
        parts.append(f"## {section['title']}\n")
        if section.get("intro"):
            parts.append(prose(section["intro"].strip()) + "\n")
        parts.append(
            "| Variable | Default | Meaning |\n| --- | --- | --- |\n"
            + "".join(
                f'| <code id="{variable}">{variable.replace("_", "_<wbr>")}</code> | '
                f"{prose(entry.get('default', 'unset').strip())} | "
                f"{prose(entry['meaning'].strip())} |\n"
                for variable, entry in sorted(rows[name])
            )
        )
    return "\n".join(parts)


# Generated reference pages, committed under docs/ and rebuilt by
# `public_docs.py generate`. A renderer returns one page's text, or a
# (pages, nav) pair for a directory of pages.
LEGACY_FACETS_SOURCE = "crates/flow-cli/src/bin/local_preview/engine.rs"


def feature_facts(root):
    return feature_status.gather(
        root, cli_help=cli_help, cli_groups=CLI_GROUPS, public_pages=PUBLIC_PAGES.values(),
        legacy_facets_source=LEGACY_FACETS_SOURCE)


def feature_status_reference(root):
    """The feature status page; refuses declarations that disagree with the product."""
    declarations = feature_status.load(root)
    facts = feature_facts(root)
    found = feature_status.problems(declarations, facts)
    if found:
        raise ValueError(
            f"{feature_status.DECLARATIONS} and the product disagree:\n  " + "\n  ".join(found))
    titles = {page: title for title, page in PUBLIC_PAGES.items()}
    return feature_status.render(declarations, facts, titles)


GENERATED_PAGES = {
    "Python SDK": (SDK_DIR, sdk_reference),
    "Command line": (CLI_DIR, cli_reference),
    "Limits": ("reference/limits.md", limits_reference),
    "Diagnostics and refusals": ("reference/diagnostics.md", diagnostics_reference),
    "Runtime errors": ("reference/runtime-errors.md", runtime_errors_reference),
    "Task and run states": ("reference/states.md", states_reference),
    "Environment variables": ("reference/environment.md", environment_reference),
    "Feature status": (feature_status.PAGE, feature_status_reference),
}


def declared_lanes_region(interpreters):
    """The interpreter-matrix bullets of the journeys that declare ``GATE_LANES``."""

    def render(root):
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        try:
            import qualify_interpreters
        finally:
            sys.path.pop(0)
        declarations = sorted(
            (declaration for declaration in qualify_interpreters.declared_lanes(
                root / "tests/installed") if declaration.interpreters == interpreters),
            key=lambda declaration: (declaration.family, declaration.script),
        )
        return "".join(
            f"- {declaration.family}: {declaration.summary} "
            + ", ".join(f"`{name}`" for name, _ in declaration.lanes) + ".\n"
            for declaration in declarations
        )

    return render


def legacy_facets_region(root):
    """The facets ``engine::legacy_facets`` names, as one sentence."""
    text = (root / LEGACY_FACETS_SOURCE).read_text(encoding="utf-8")
    start = text.find("pub fn legacy_facets(")
    if start < 0:
        raise ValueError(f"{LEGACY_FACETS_SOURCE} has no `pub fn legacy_facets`")
    body = text[start:text.index("\n}\n", start)]
    names = re.findall(r'\bfacet\(\s*"([a-z_]+)"', body)
    if not names:
        return "none: no plan facet takes the older route.\n"
    quoted = [f"`{name}`" for name in names]
    listed = quoted[0] if len(quoted) == 1 else ", ".join(quoted[:-1]) + " and " + quoted[-1]
    return listed + ".\n"


# Generated regions of hand-written pages (paths from the repository root):
# the text between `<!-- generated: NAME -->` and `<!-- end generated: NAME -->`
# on the page, rebuilt by `public_docs.py generate` and checked by
# `check-generated`.
GENERATED_REGIONS = {
    "declared-lanes-release": ("docs/development/build-and-test.md",
                               declared_lanes_region("release")),
    "declared-lanes-3.14": ("docs/development/build-and-test.md", declared_lanes_region("3.14")),
    "legacy-facets": ("AGENTS.md", legacy_facets_region),
}


def region_bounds(text, name, page):
    """The (start, end) of region ``name``'s body in ``text``."""
    begin, end = f"<!-- generated: {name} -->\n", f"<!-- end generated: {name} -->"
    if text.count(begin) != 1 or text.count(end) != 1 or text.index(begin) > text.index(end):
        raise ValueError(f"{page} needs one `{begin.strip()}` ... `{end}` region")
    return text.index(begin) + len(begin), text.index(end)


# A status region under a public page's title: `<!-- generated: status ID -->`
# then `<!-- end generated: status ID -->`, naming one or more feature ids of
# `docs/reference/features.toml` separated by spaces. It stays empty while
# each feature is plainly Available, and otherwise holds a generated "Status"
# note, so no page types a status by hand.
STATUS_REGION = re.compile(r"^<!-- generated: (status(?: [a-z0-9][a-z0-9-]*)+) -->$", re.MULTILINE)


def status_regions(root):
    """Each status region of the public pages: name -> (path, render)."""
    regions = {}
    context = {}

    def render_status(page, ids):
        def render(root):
            if not context:
                context["declarations"] = feature_status.load(root)
                context["facts"] = feature_facts(root)
            return feature_status.status_note(
                ids, context["declarations"], context["facts"], page)
        return render

    for page in PUBLIC_PAGES.values():
        # A missing page is the site build's refusal, not this one's.
        path = root / "docs" / page
        if not path.is_file():
            continue
        for name in STATUS_REGION.findall(path.read_text(encoding="utf-8")):
            regions[(f"docs/{page}", name)] = render_status(page, name.split()[1:])
    return regions


def generated_regions(root):
    """Every hand-written page with its generated regions rebuilt: (page, current, rebuilt)."""
    pages = {}
    items = [(name, page, render) for name, (page, render) in GENERATED_REGIONS.items()]
    items += [(name, page, render) for (page, name), render in status_regions(root).items()]
    for name, page, render in items:
        if page not in pages:
            text = (root / page).read_text(encoding="utf-8")
            pages[page] = (text, text)
        current, text = pages[page]
        start, end = region_bounds(text, name, page)
        pages[page] = (current, text[:start] + render(root) + text[end:])
    return [(page, current, rebuilt) for page, (current, rebuilt) in pages.items()]


def generated(root):
    """Every generated page's text by docs-relative path, and their navigation:
    the nav entry of each GENERATED_PAGES page or directory, by that path."""
    pages = {}
    nav = {}
    for title, (page, render) in GENERATED_PAGES.items():
        result = render(root)
        if isinstance(result, str):
            pages[page] = result
            nav[page] = (title, page)
        else:
            directory_pages, directory_nav = result
            pages.update(directory_pages)
            nav[page] = (title, directory_nav)
    return pages, nav


def committed_generated(root):
    """The generated pages committed in the checkout, by docs-relative path."""
    found = set()
    for page, render in GENERATED_PAGES.values():
        if page.endswith(".md"):
            found.add(page)
        else:
            found.update(
                str(path.relative_to(root / "docs"))
                for path in sorted((root / "docs" / page).glob("*.md"))
            )
    return sorted(found)


def write_generated(root):
    pages, _ = generated(root)
    for page in set(committed_generated(root)) - pages.keys():
        (root / "docs" / page).unlink()
    for page, text in pages.items():
        (root / "docs" / page).parent.mkdir(parents=True, exist_ok=True)
        (root / "docs" / page).write_text(text, encoding="utf-8")
    for page, _, rebuilt in generated_regions(root):
        (root / page).write_text(rebuilt, encoding="utf-8")


def check_generated(root):
    """Refuse committed reference pages that differ from their sources.

    Return the generated pages and their navigation.
    """
    pages, nav = generated(root)
    stale = sorted(
        f"docs/{page}"
        for page in pages.keys() | set(committed_generated(root))
        if page not in pages
        or not (root / "docs" / page).is_file()
        or (root / "docs" / page).read_text(encoding="utf-8") != pages[page]
    )
    stale += sorted(f"{page} (generated region)"
                    for page, current, rebuilt in generated_regions(root) if current != rebuilt)
    if stale:
        raise ValueError(
            "stale generated reference pages or regions (run `python3 tools/public_docs.py "
            f"generate`): {', '.join(stale)}"
        )
    return pages, nav


# Internal vocabulary kept out of published pages, the README and the CLI
# help (which the generated CLI pages hold verbatim), and out of the messages
# the `rflow` command and the SDK print (`check-literals`).
#
# PROSE_TERMS match a word on its own. A word joined to an underscore, slash
# or dot is an identifier, such as the file `tests/installed/ordinary_yaml.py`
# or the code `ORDINARY_ROUTE`, and is not matched.
PROSE_TERMS = re.compile(
    r"(?<![\w/.-])(?:ordinary|legacy|old routes?|migration stages?)(?![\w-])",
    re.IGNORECASE,
)
# Work-item and milestone IDs, such as `R32-M2-02`, `LF-T030` or `M2`.
WORK_ITEM_IDS = re.compile(
    r"(?<![\w/.-])(?:(?:R32|LF)-[A-Z0-9][A-Z0-9-]*|M[0-6](?:-[\w-]+)?)(?![\w])"
)
# Hyphenated names built from "ordinary", such as a command or option name.
HYPHENATED_TERMS = re.compile(
    r"(?<![\w/.])(?:--)?ordinary-[\w-]*[\w]|(?<![/.])\b[\w-]+-ordinary\b"
)
# Terms that are internal on user pages but are the subject of the
# contributor build-and-test page: (name, pattern, pages allowed to use it).
CONTRIBUTOR_TESTING = ("development/build-and-test.md",)
PAGE_TERMS = (
    ("candidate", re.compile(r"(?<![\w/.-])candidates?(?![\w-])", re.I), CONTRIBUTOR_TESTING),
    ("fixture", re.compile(r"(?<![\w/.-])fixtures?(?![\w-])", re.I), CONTRIBUTOR_TESTING),
    ("format NN", re.compile(r"(?<![\w/.-])format \d+", re.I), CONTRIBUTOR_TESTING),
    ("tests/installed/", re.compile(r"tests/installed/"), CONTRIBUTOR_TESTING),
    ("r3.2", re.compile(r"(?<![\w.])r3\.2(?![\w])", re.I), ()),
    ("docs/architecture/", re.compile(r"docs/architecture/"), ()),
)
TERM_ADVICE = (
    "say 'task' (or 'task/DAG'); the protected class is 'protected operations'; "
    "name what the reader can do, not the delivery plan, a design packet or a test"
)
# Pages that keep internal vocabulary on purpose, with the reason. Each entry
# is a docs-relative page, or "README.md".
TERM_EXEMPT_PAGES = {}
# Single lines allowed to keep a banned term: (page, exact text in the line,
# reason). Keep this short; fix the source instead where you can.
TERM_ALLOWED_LINES = (
    (
        "development/build-and-test.md",
        "`ordinary-sensor-cursor-reset`",
        "the interpreter matrix names every installed journey by its exact selector",
    ),
    (
        "development/build-and-test.md",
        "`ordinary-capture-consumers`",
        "the interpreter matrix names every local H/I/J chain by its exact label",
    ),
)


def line_problems(line, *, page=None):
    """The internal terms in one line of published text or one message."""
    found = [match[0] for match in PROSE_TERMS.finditer(line)]
    found += [match[0] for match in WORK_ITEM_IDS.finditer(line)]
    found += [match[0] for match in HYPHENATED_TERMS.finditer(line)]
    if page is not None:
        found += [
            match[0]
            for _, pattern, allowed in PAGE_TERMS
            if page not in allowed
            for match in pattern.finditer(line)
        ]
    return found


def term_problems(texts):
    """Banned internal terms in published texts, as `page:line: term` strings."""
    problems = []
    for page, text in sorted(texts.items()):
        if page in TERM_EXEMPT_PAGES:
            continue
        for number, line in enumerate(text.splitlines(), 1):
            if any(
                page == allowed and fragment in line
                for allowed, fragment, _ in TERM_ALLOWED_LINES
            ):
                continue
            for term in line_problems(line, page=page):
                problems.append(f"{page}:{number}: {term!r}")
    return problems


def check_terms(root):
    """Refuse internal vocabulary in the published pages and the README."""
    texts = {page: data.decode() for page, data in site_sources(root).items()}
    texts["README.md"] = read_source(root, "README.md").decode()
    if problems := term_problems(texts):
        raise ValueError(
            f"internal terms in published text ({TERM_ADVICE}):\n" + "\n".join(problems)
        )


# The messages users read come from string literals in the SDK and the
# `rflow` command line. Literals in tests and fixtures, byte strings, values
# without spaces (protocol values such as a JSON phase tag or a scope ID),
# Rust `.expect()` panics and lint `reason =` strings are not messages and are
# not checked.
LITERAL_SOURCES = ("python/rflow", "crates/flow-cli/src")
# Literals allowed to keep a banned term: (file, exact text in the literal,
# reason). Fix the message instead where you can.
LITERAL_ALLOWED = (
    (
        "crates/flow-cli/src/bin/local_preview/engine.rs",
        "ENGINE_ROUTE_UNAVAILABLE: this plan stays on an old route",
        "TODO: the engine owner rewords the ENGINE_* messages; another worker "
        "owns engine.rs",
    ),
    (
        "crates/flow-cli/src/bin/local_preview/engine.rs",
        "ENGINE_NOT_LINKED: this build does not include",
        "TODO: the engine owner rewords the ENGINE_* messages; another worker "
        "owns engine.rs",
    ),
    (
        "python/rflow/_ordinary_definition.py",
        "# RustFlow ordinary config Definition v1: ",
        "format marker: the footer of stored Definition source, matched by "
        "the native Definition reader",
    ),
    (
        "crates/flow-cli/src/bin/local_preview/port_origin.rs",
        "rustflow/admitted-local-scalar/v1\\0{ordinary}",
        "format marker: a hashed revision domain; `{ordinary}` is an "
        "interpolated value, not text",
    ),
)
RUST_TOKEN = re.compile(
    r"//[^\n]*"
    r"|/\*.*?\*/"
    r"|(?<![\w])(?P<raw>b?r(?P<hashes>#*)\"(?P<raw_text>.*?)\"(?P=hashes))"
    r"|(?<![\w])(?P<plain>b?\"(?P<text>(?:[^\"\\]|\\.)*)\")"
    r"|'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]{1,6}\}|.)|[^\\'\n])'(?![\w'])",
    re.DOTALL,
)


def rust_messages(text):
    """(line, text) of each Rust string literal that can reach a user."""
    test_module = re.search(r"^#\[cfg\(test\)\]\s*\nmod \w+ \{", text, re.MULTILINE)
    end = test_module.start() if test_module else len(text)
    for match in RUST_TOKEN.finditer(text, 0, end):
        literal = match["raw"] or match["plain"]
        if literal is None or literal.startswith("b"):
            continue
        before = text[: match.start()].rstrip()
        if before.endswith(("reason =", ".expect(")):
            continue
        body = match["raw_text"] if match["raw"] else match["text"]
        yield text.count("\n", 0, match.start()) + 1, body


def python_messages(text):
    """(line, text) of each Python string literal, including docstrings."""
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.lineno, node.value


def literal_files(root):
    for base in LITERAL_SOURCES:
        for path in sorted((root / base).rglob("*")):
            relative = path.relative_to(root)
            if path.suffix not in {".py", ".rs"} or "tests" in relative.parts[:-1]:
                continue
            if re.search(r"(^tests?|_tests?|fixture\w*)\.(rs|py)$", path.name):
                continue
            yield str(relative), path


def literal_problems(root):
    """Internal terms in user-facing string literals, as `file:line: term`."""
    problems = []
    for relative, path in literal_files(root):
        text = path.read_text(encoding="utf-8")
        messages = python_messages if path.suffix == ".py" else rust_messages
        for line, message in messages(text):
            if re.fullmatch(r"[\w:/.-]*", message):
                continue
            if any(
                relative == allowed and fragment in message
                for allowed, fragment, _ in LITERAL_ALLOWED
            ):
                continue
            for term in line_problems(message):
                problems.append(f"{relative}:{line}: {term!r}")
    return problems


# Every message the user reads is prefixed `rflow:`, including the ones the
# bundled native engine prints. The retired prefixes are `flow:` and the
# engine's executable name followed by a colon. A retired prefix is found at the
# start of a string literal, a line or an escaped `\n`, or after a backtick;
# the engine's name with a colon is refused anywhere. A YAML mapping such as
# `"flow: orders\n"` in a test document is not a message.
OLD_PREFIX = re.compile(
    r"(?<![\w.-])flow[-]local:(?!:)"
    r"|(?:(?<=[\"'`])|(?<=^)|(?<=\\n)|(?<=stderr: ))flow: "
    r"(?![\w./-]+(?:$|\\n|[,}\"'`]|\s+#))",
    re.MULTILINE,
)
# Where an old prefix could reach a user or a test that matches one.
OLD_PREFIX_SOURCES = (
    "python", "crates", "tests", "tools", "web", "docs", "benchmarks", "examples",
    "packaging", "README.md",
)
OLD_PREFIX_SUFFIXES = {".py", ".rs", ".md", ".toml", ".json", ".txt", ".yml", ".yaml"}
OLD_PREFIX_SKIPPED = {".git", "target", "node_modules", "__pycache__", "history"}


def old_prefix_files(root):
    for base in OLD_PREFIX_SOURCES:
        start = root / base
        if start.is_file():
            yield base, start
            continue
        for directory, names, files in os.walk(start):
            names[:] = sorted(name for name in names if name not in OLD_PREFIX_SKIPPED)
            for name in sorted(files):
                path = Path(directory, name)
                if path.suffix in OLD_PREFIX_SUFFIXES:
                    yield str(path.relative_to(root)), path


def old_prefix_problems(texts):
    """Retired message prefixes in `{file: text}`, as `file:line: prefix`."""
    problems = []
    for relative, text in sorted(texts.items()):
        for match in OLD_PREFIX.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            problems.append(f"{relative}:{line}: {match[0].strip()!r}")
    return problems


def check_literals(root):
    """Refuse internal vocabulary and retired prefixes in user-facing messages."""
    if problems := literal_problems(root):
        raise ValueError(
            f"internal terms in user-facing messages ({TERM_ADVICE}):\n"
            + "\n".join(problems)
        )
    texts = {}
    for relative, path in old_prefix_files(root):
        try:
            texts[relative] = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
    if problems := old_prefix_problems(texts):
        raise ValueError(
            "retired message prefixes (a message the user reads starts with "
            "'rflow: '):\n" + "\n".join(problems)
        )


class Page(HTMLParser):
    def __init__(self, text):
        super().__init__()
        self.links = []
        self.anchors = set()
        self.feed(text)
        self.close()

    def handle_starttag(self, tag, attrs):
        if tag in {"base", "iframe", "object", "embed"} or (
            tag == "meta" and (dict(attrs).get("http-equiv") or "").lower() == "refresh"
        ):
            raise ValueError(f"unsupported public HTML element: {tag}")
        for name, value in attrs:
            if value is None:
                continue
            if name in {"href", "src", "action", "poster", "formaction"}:
                self.links.append((tag, name, value))
            elif name == "srcset":
                self.links.extend(
                    (tag, name, item.split()[0])
                    for item in value.split(",")
                    if item.strip()
                )
            elif name == "id" or (tag == "a" and name == "name"):
                self.anchors.add(value)


def check_public_source_references(sources):
    """Check links against the admitted Markdown pages and site assets.

    External citations are not fetched; raw HTML is checked in the rendered
    site output.
    """
    targets = sources.keys() | set(PUBLIC_ASSETS)
    inline = re.compile(r"!?\[[^\n\]]*\]\(\s*<?([^\s>)]+)")
    definition = re.compile(r"^\s{0,3}\[[^\]\n]+\]:\s*<?([^\s>]+)")
    for path, data in sources.items():
        fence = None
        for line_number, line in enumerate(data.decode().splitlines(), 1):
            delimiter = re.match(r"^\s{0,3}(`{3,}|~{3,})", line)
            if delimiter:
                mark = delimiter[1]
                if fence is None:
                    fence = mark
                elif mark[0] == fence[0] and len(mark) >= len(fence):
                    fence = None
                continue
            if fence is not None:
                continue
            links = inline.findall(line)
            if match := definition.match(line):
                links.append(match[1])
            for link in links:
                target = urlsplit(link)
                if target.scheme in {"https", "http", "mailto"}:
                    continue
                if not target.path and not target.netloc and not target.scheme:
                    continue
                relative = unquote(target.path)
                base = Path("/")
                dest = (base / path).parent / relative
                if (
                    target.scheme
                    or target.netloc
                    or relative.startswith("/")
                    or "\\" in relative
                    or os.path.normpath(dest).removeprefix("/") not in targets
                ):
                    raise ValueError(
                        f"{path}:{line_number}: reference outside public sources: {link}"
                    )


def check_site(site, site_url=""):
    """Check every rendered page, including links in raw HTML and deep pages.

    The site is served under the path of `site_url`, so a root-absolute link
    must start with that path; a link to `site_url` itself is a link into the
    site, not an external reference.
    """
    base = urlsplit(site_url)
    prefix = base.path.rstrip("/") + "/"
    files = set()
    pages = {}
    for path in site.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"unexpected symlink in rendered output: {path}")
        if path.is_file():
            files.add(path)
            if path.suffix == ".html":
                pages[path] = Page(path.read_text(encoding="utf-8"))

    search_index = site / "search.json"
    search_links = [
        ("search", "href", item["location"])
        for item in json.loads(search_index.read_text(encoding="utf-8"))["items"]
    ]
    problems = set()
    for path, links in [(path, page.links) for path, page in pages.items()] + [
        (search_index, search_links)
    ]:
        for tag, attr, link in links:
            url = urlsplit(link)
            if site_url and (url.scheme, url.netloc) == (base.scheme, base.netloc):
                if not url.path.startswith(prefix):
                    problems.add(
                        f"{path.relative_to(site)}: outside generated site or missing "
                        f"target: {link}"
                    )
                    continue
                url = url._replace(scheme="", netloc="")
            if (
                tag == "a"
                and attr == "href"
                and (
                    url.scheme in {"http", "https"}
                    and url.netloc
                    or url.scheme == "mailto"
                )
            ):
                continue  # External references are not fetched.
            dest = unquote(url.path)
            if url.scheme or url.netloc or "\\" in dest or dest.startswith("//"):
                target = None
            elif not dest:
                target = path
            elif dest.startswith("/"):
                target = (
                    (site / dest.removeprefix(prefix)).resolve()
                    if dest.startswith(prefix)
                    else None
                )
            else:
                target = (path.parent / dest).resolve()
            if target not in files and target is not None:
                target /= "index.html"
            fragment = unquote(url.fragment)
            if target not in files or (
                fragment and target in pages and fragment not in pages[target].anchors
            ):
                problems.add(
                    f"{path.relative_to(site)}: outside generated site or missing target: {link}"
                )
    if problems:
        raise ValueError("\n".join(sorted(problems)))


def external(tool, args, *, cwd, env=None, stdout=None):
    executable = Path(sys.executable).with_name(tool)
    if not executable.is_file():
        raise ValueError(f"missing {tool}; use its locked contributor group")
    subprocess.run([executable, *args], cwd=cwd, env=env, stdout=stdout, check=True)


def site_sources(root):
    """The maintained pages plus the committed generated reference pages."""
    return {
        **public_sources(root),
        **{
            page: read_source(root, f"docs/{page}")
            for page in committed_generated(root)
        },
    }


def snippet_files(sources):
    """Example files that pages include with `--8<-- "examples/..."` lines."""
    files = set()
    for path, data in sources.items():
        for name in SNIPPET.findall(data.decode()):
            if (
                not name.startswith("examples/")
                or os.path.normpath(name) != name
                or "\\" in name
            ):
                raise ValueError(f"{path}: snippets come only from examples/: {name}")
            files.add(name)
    return sorted(files)


def toml_nav(items, indent="  "):
    rendered = []
    for title, target in items:
        if isinstance(target, str):
            rendered.append(f"{indent}{{ {json.dumps(title)} = {json.dumps(target)} }}")
        else:
            inner = toml_nav(target, indent + "  ")
            rendered.append(
                f"{indent}{{ {json.dumps(title)} = [\n{inner}\n{indent}] }}"
            )
    return ",\n".join(rendered)


def site_nav(reference_nav):
    """The navigation tabs: each section's titled pages, in NAV_SECTIONS order.

    ``reference_nav`` maps each GENERATED_PAGES path to its nav entry.
    """
    titles = {page: title for title, page in PUBLIC_PAGES.items()}
    placed = []
    for pages in NAV_SECTIONS.values():
        for page in pages:
            if isinstance(page, tuple):
                placed.extend(page[1])
            else:
                placed.append(page)
    if sorted(placed) != sorted([*titles, *reference_nav]):
        raise ValueError(
            "NAV_SECTIONS must place every public page and generated page exactly once")

    def item(page):
        return reference_nav[page] if page in reference_nav else (titles[page], page)

    nav = []
    for section, pages in NAV_SECTIONS.items():
        items = []
        for page in pages:
            if isinstance(page, tuple):
                group, members = page
                items.append((group, [item(member) for member in members]))
            else:
                items.append(item(page))
        # Home is a plain tab; every other tab keeps its name with one page.
        nav.append(items[0] if section == "Home" else (section, items))
    return nav


def build_site(root, run):
    _, reference_nav = check_generated(root)
    check_terms(root)
    check_literals(root)
    sources = site_sources(root)
    check_public_source_references(sources)
    staged = run / "pages"
    staged.mkdir()
    for page, data in sources.items():
        target = staged / page
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    for asset in PUBLIC_ASSETS:
        target = staged / asset
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(read_source(root, f"docs/{asset}"))
    # Snippets resolve against the run directory, which holds only these files.
    for name in snippet_files(sources):
        target = run / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(read_source(root, name))

    nav = site_nav(reference_nav)
    config = read_source(root, "tools/docs_site/zensical.toml").decode()
    (run / "zensical.toml").write_text(
        config.replace(
            "[project.theme]", f"nav = [\n{toml_nav(nav)}\n]\n\n[project.theme]"
        ),
        encoding="utf-8",
    )
    external("zensical", ["build", "--strict", "--clean"], cwd=run, stdout=sys.stderr)
    check_site(run / "site", tomllib.loads(config)["project"].get("site_url", ""))
    (run / "site").rename(run / "public-site")
    return run / "public-site"


def output_path(path):
    path = path.resolve()
    if path.is_relative_to(ROOT):
        raise ValueError("output paths must be outside the product checkout")
    if not path.is_relative_to(OUTPUT_ROOT):
        raise ValueError(f"output paths must be under {OUTPUT_ROOT}")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    site = commands.add_parser("build")
    site.add_argument("--output", type=Path, required=True)
    site.add_argument(
        "--full",
        action="store_true",
        help="explicitly request the full maintained site (also the default)",
    )
    commands.add_parser(
        "generate",
        help="rewrite the generated reference pages and the generated regions of other pages"
    )
    commands.add_parser(
        "check-terms",
        help="fail if a published page or the README uses internal vocabulary",
    )
    commands.add_parser(
        "check-literals",
        help="fail if a message of the SDK or the rflow command uses internal vocabulary",
    )
    commands.add_parser(
        "check-generated",
        help="fail if a committed generated reference page differs from its source",
    )
    args = parser.parse_args()
    try:
        if args.command == "generate":
            write_generated(ROOT)
        elif args.command == "check-generated":
            check_generated(ROOT)
        elif args.command == "check-terms":
            check_terms(ROOT)
        elif args.command == "check-literals":
            check_literals(ROOT)
        else:
            output = output_path(args.output)
            output.mkdir(parents=True, exist_ok=True)
            run = Path(mkdtemp(prefix=f"{args.command}-", dir=output))
            print(build_site(ROOT, run))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"public docs: {error}\n")


if __name__ == "__main__":
    main()
