"""Build the explicitly maintained public docs and optional local retrieval."""

import argparse
import ast
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from html.parser import HTMLParser
from tempfile import mkdtemp
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
OUTPUT_ROOT = (
    Path(os.environ["RUSTFLOW_DOCS_OUTPUT_ROOT"]).expanduser().resolve()
    if "RUSTFLOW_DOCS_OUTPUT_ROOT" in os.environ
    else (Path.home() / ".cache/rustflow-docs").resolve()
)
PUBLIC_PAGES = {
    "Home": "index.md",
    "Why RustFlow": "get-started/why.md",
    "Install": "get-started/install.md",
    "Concepts": "get-started/concepts.md",
    "Run and resume your first workflow": "tutorials/first-workflow.md",
    "Download World Bank data and write a CSV": "tutorials/world-bank-etl.md",
    "Build an asset pipeline in YAML": "tutorials/yaml-assets.md",
    "Author a DAG in YAML": "runbooks/ordinary-yaml.md",
    "Static DAG planning and control edges": "runbooks/control-dag.md",
    "Resume a DAG": "runbooks/ordinary-resume.md",
    "Retry a task": "runbooks/ordinary-retry.md",
    "Rerun selected tasks": "runbooks/ordinary-rerun.md",
    "Cancel a task": "runbooks/ordinary-cancel.md",
    "Recover a local database": "runbooks/ordinary-recovery.md",
    "Evaluate a local sensor": "runbooks/local-sensor-evaluation.md",
    "PostgreSQL Unix-socket preview": "runbooks/postgres-preview.md",
    "Configure local task placement": "runbooks/ordinary-placement.md",
    "Shared deployments and workers": "runbooks/shared-deployments.md",
    "Local workflow guide": "runbooks/local-preview.md",
    "Write and inspect Python tasks": "runbooks/local-python-tasks.md",
    "Place tasks on local workers": "runbooks/local-placement.md",
    "Materialize assets": "runbooks/local-materialize.md",
    "Record, restore and select assets": "runbooks/local-asset-records.md",
    "Capture source data": "runbooks/local-captures.md",
    "Supply captured data and assess freshness": "runbooks/local-capture-freshness.md",
    "Poll source snapshots": "runbooks/local-polls.md",
    "Bind partition windows": "runbooks/local-windows.md",
    "Run backfill campaigns": "runbooks/local-backfills.md",
    "Schedule tasks": "runbooks/local-schedules.md",
    "Replay OpenLineage segments": "runbooks/local-openlineage.md",
    "Browse catalogs": "runbooks/local-catalogs.md",
    "Trace inputs and ancestry": "runbooks/local-ancestry.md",
    "Export run history": "runbooks/local-history.md",
    "Pack and inspect history batches": "runbooks/local-history-packs.md",
    "Limits, environment and verification": "runbooks/local-limits.md",
    "Static catalog screenshots": "screenshots/README.md",
    "Glossary": "reference/glossary.md",
    "Compare with other tools": "compare.md",
    "Roadmap": "roadmap.md",
    "Build and test from source": "development/build-and-test.md",
    "Native engine boundaries": "architecture/engine.md",
    "SDK-first integration decision": "adr/sdk-first.md",
    "Native acceptance decision": "adr/native-acceptance.md",
    "Operational profiles decision": "adr/operational-profiles.md",
    "Lifecycle authority decision": "adr/lifecycle-authority.md",
    "Identity and first-release formats": "adr/identity-and-compatibility.md",
}
PUBLIC_ASSETS = (
    "screenshots/catalog-run-discovery.png",
    "screenshots/catalog-run-detail.png",
    "screenshots/catalog-scheduled-empty.png",
    "screenshots/catalog-ordered-backlog.png",
    "screenshots/catalog-native-confirmation.png",
    "stylesheets/extra.css",
)
MEMORY_PROJECT = "rustflow-public-docs"
# Top-level navigation tabs and the public pages under each, in order. Every
# public page appears in exactly one section; GENERATED marks where the
# generated reference pages go.
GENERATED = None
NAV_SECTIONS = {
    "Home": ["index.md"],
    "Get started": [
        "get-started/why.md",
        "compare.md",
        "get-started/install.md",
        "get-started/concepts.md",
        "tutorials/first-workflow.md",
        "tutorials/world-bank-etl.md",
        "tutorials/yaml-assets.md",
    ],
    "Guides": [
        "runbooks/ordinary-yaml.md",
        "runbooks/control-dag.md",
        "runbooks/ordinary-resume.md",
        "runbooks/ordinary-retry.md",
        "runbooks/ordinary-rerun.md",
        "runbooks/ordinary-cancel.md",
        "runbooks/ordinary-recovery.md",
        "runbooks/local-sensor-evaluation.md",
        "runbooks/postgres-preview.md",
        "runbooks/ordinary-placement.md",
        "runbooks/shared-deployments.md",
        "screenshots/README.md",
        (
            "Local workflows",
            [
                "runbooks/local-preview.md",
                "runbooks/local-python-tasks.md",
                "runbooks/local-placement.md",
                "runbooks/local-materialize.md",
                "runbooks/local-asset-records.md",
                "runbooks/local-captures.md",
                "runbooks/local-capture-freshness.md",
                "runbooks/local-polls.md",
                "runbooks/local-windows.md",
                "runbooks/local-backfills.md",
                "runbooks/local-schedules.md",
                "runbooks/local-openlineage.md",
                "runbooks/local-catalogs.md",
                "runbooks/local-ancestry.md",
                "runbooks/local-history.md",
                "runbooks/local-history-packs.md",
                "runbooks/local-limits.md",
            ],
        ),
    ],
    "Reference": [GENERATED, "reference/glossary.md"],
    "Project": [
        "roadmap.md",
        "development/build-and-test.md",
        "architecture/engine.md",
        "adr/sdk-first.md",
        "adr/native-acceptance.md",
        "adr/operational-profiles.md",
        "adr/lifecycle-authority.md",
        "adr/identity-and-compatibility.md",
    ],
}
SNIPPET = re.compile(r'^[ \t]*-+8<-+[ \t]+"([^"\n]+)"[ \t]*$', re.MULTILINE)


def read_source(root, relative):
    path = root / relative
    if path.resolve() != path or not path.is_file():
        raise ValueError(f"expected regular canonical source: {relative}")
    return path.read_bytes()


def public_sources(root):
    return {page: read_source(root, f"docs/{page}") for page in PUBLIC_PAGES.values()}


def source_hashes(sources):
    return {
        f"docs/{page}": hashlib.sha256(data).hexdigest()
        for page, data in sources.items()
    }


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
SDK_MODULE = "python/flow_sdk/local.py"
REFUSALS = "docs/reference/refusals.tsv"
# The CLI page is argparse output, whose usage layout changed between Python
# minor versions. One pinned interpreter keeps the committed text stable.
CLI_PYTHON = "python3.14"
LIMIT_MEANINGS = {
    "artifact_bytes": "Largest inline materialization output, in bytes "
    "(`flow materialize` and mapped windows).",
    "asset_checks": "Declared asset checks of one task.",
    "assets_per_task": "Declared assets of one `flow run` task.",
    "keyed_child_bytes": "Largest keyed-children result of one task, in bytes.",
    "materialization_assets": "Declared assets of one task materialized with "
    "`flow materialize`.",
    "once_scopes": "Once-only write scopes (`once=`) of one task.",
    "placed_codec_source_files": "Source files hashed for one pinned "
    "custom-codec package.",
    "placement_facts": "Capability facts one task requires or one worker declares.",
    "placement_groups": "Task groups in one placement policy.",
    "placement_profiles": "Worker profiles in one placement policy.",
    "plan_assets": "Declared assets of one plan.",
    "plan_source_bytes": "Bytes of one plan's source file. Every attempt "
    "loads the whole source.",
    "plan_tasks_ceiling": "Highest task limit a deployment may configure for one plan.",
    "plan_tasks_default": "Task limit of one plan when the deployment does "
    "not configure one.",
    "recorded_assets": "Assets one `record_assets=True` task records.",
    "request_bytes": "Bytes of one complete plan request: the source plus "
    "every task declaration.",
    "route_tasks": "Tasks of one plan on the specialized routes that read "
    "their whole graph per attempt: worker placement, named returns, "
    "deferral, once-only scopes, keyed children, mapped windows and linked "
    "rerun selections.",
    "source_bytes": "Source bytes of the single-source routes: typed "
    "configuration, capture workspaces and YAML materialization.",
    "task_inputs": "Direct inputs (predecessors) of one task.",
    "task_resources": "Resource bindings of one task.",
    "wire_bytes": "Bytes of one message other than a whole plan: repair "
    "proposals, placement files and worker replies.",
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
            blocks.append(fenced(inspect.cleandoc(paragraph), "text").rstrip("\n"))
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


# `flow_sdk.local.__all__` by purpose, in the order a workflow uses it. An
# exported name not listed here appears under "Other exported names".
SDK_GROUPS = (
    (
        "Author tasks",
        (
            "task",
            "resource",
            "defer",
            "RetryTask",
            "AssetResult",
            "COMPLETED_EMPTY",
        ),
    ),
    ("Check a plan", ("plan", "list_tasks", "limits", "environment", "explain")),
    (
        "Run and inspect",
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
        (
            "materialize",
            "preview_materialization",
            "inspect_materialization",
            "restore_materialization_artifact",
        ),
    ),
    (
        "Operate deployments",
        (
            "provision_postgres",
            "submit_run",
            "approve_run",
            "revoke_run",
            "approved_runs",
            "work_approved_runs",
            "discover_placement",
            "discover_worker_placement",
            "inspect_placement",
            "inspect_placement_domain",
            "drain_placement_domain",
            "handoff_placement_domain",
        ),
    ),
    (
        "Recover",
        (
            "restore_artifact",
            "recovery_status",
            "recovery_deactivate",
            "recovery_copy",
            "recovery_validate",
            "recovery_activate",
        ),
    ),
    (
        "Errors",
        ("LocalCommandError", "LocalRunIncomplete", "PlanRefused", "AssetYamlError"),
    ),
)


def heading_anchor(title):
    """The default Markdown `toc` slug of a section heading."""
    return re.sub(r"[-\s]+", "-", re.sub(r"[^\w\s-]", "", title.lower())).strip("-")


def sdk_reference(root):
    """Render `flow_sdk.local` from its source, without importing or executing it."""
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
                f"cannot document flow_sdk.local.{name}: no source declaration"
            )
        node = definitions[name]
        parts = [f"### {name}\n"]
        if isinstance(node, ast.Assign):
            if name not in attributes:
                raise ValueError(f"flow_sdk.local.{name} has no docstring")
            parts.append(fenced(f"{name} = {ast.unparse(node.value)}", "python"))
            parts.append(docstring_markdown(attributes[name]))
            return "\n".join(parts)
        doc = ast.get_docstring(node)
        if not doc:
            raise ValueError(f"flow_sdk.local.{name} has no docstring")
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
                    parts.append(f"#### {name}.{member.name}\n")
                    parts.append(fenced(signature(member), "python"))
                    if member_doc := ast.get_docstring(member):
                        parts.append(docstring_markdown(member_doc))
            return "\n".join(parts)
        parts.append(fenced(signature(node), "python"))
        parts.append(docstring_markdown(doc))
        return "\n".join(parts)

    def doc_of(name):
        node = definitions.get(name)
        if isinstance(node, ast.Assign):
            return attributes.get(name)
        return ast.get_docstring(node) if node is not None else None

    grouped = {name for _, names in SDK_GROUPS for name in names}
    if unknown := sorted(grouped - set(exports)):
        raise ValueError(
            f"SDK_GROUPS names what flow_sdk.local does not export: {unknown}"
        )
    groups = [(title, [name for name in names]) for title, names in SDK_GROUPS]
    if rest := [name for name in exports if name not in grouped]:
        groups.append(("Other exported names", rest))
    if others:
        groups.append(("Other public definitions", others))

    def table(names):
        return "| Name | Summary |\n| --- | --- |\n" + "".join(
            f"| [{code(name)}](#{name.lower()}) | {summary_line(doc_of(name))} |\n"
            for name in names
        )

    parts = [
        "# Python SDK reference\n",
        GENERATED_NOTICE.format(source=f"`{SDK_MODULE}`"),
        "Workflows import from `flow_sdk.local`, for example "
        "`from flow_sdk.local import task`. This page lists the names in "
        "`flow_sdk.local.__all__` by purpose, then the module's other public "
        "definitions. It is generated from the module source; Python keeps "
        "each docstring, so `help(flow_sdk.local.task)` shows the same text.\n",
        "".join(f"- [{title}](#{heading_anchor(title)})\n" for title, _ in groups),
    ]
    for title, names in groups:
        parts.append(f"## {title}\n")
        if title == "Other public definitions":
            parts.append(
                "These names are importable from `flow_sdk.local` but are not in "
                "its `__all__`.\n"
            )
        parts.append(table(names))
        parts.extend(entry(name) for name in names)
    return "\n".join(parts)


CLI_CAPTURE = r"""
import argparse, contextlib, importlib, io, json, sys
sys.path.insert(0, sys.argv[1])
from flow_sdk import _local_cli

pages = []

def walk(parser, path, summary):
    pages.append({"path": path, "summary": summary, "help": parser.format_help()})
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            summaries = {item.dest: item.help for item in action._choices_actions}
            for name, child in action.choices.items():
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
        main = importlib.import_module("flow_sdk." + owner).main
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
    ("Check and explain", ("validate-asset-yaml", "limits", "environment", "explain")),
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
            "provision-postgres",
            "discover-placement",
            "inspect-placement",
            "placement-domain",
        ),
    ),
    (
        "Recover",
        (
            "recovery",
            "restore",
            "recovery-status",
            "recovery-deactivate",
            "recovery-copy",
            "recovery-validate",
            "recovery-activate",
            "restore-postgres",
        ),
    ),
    (
        "Data operations",
        (
            "capture",
            "catalog",
            "history",
            "observation",
            "mapped",
            "check",
            "backfill",
            "schedule",
        ),
    ),
)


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
    """Capture every `--help` text of the `flow` command line from the checkout."""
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
    """One page per top-level `flow` command, and an index page by purpose."""
    entries = cli_help(root)

    def title(entry):
        return " ".join(["flow", *entry["path"]])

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
                    source="the `flow` command line in `python/flow_sdk`"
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
                    source="the `flow` command line in `python/flow_sdk`"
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
        raise ValueError(f"CLI_GROUPS names unknown flow commands: {unknown}")
    groups = [(group, list(names)) for group, names in CLI_GROUPS]
    if rest := [name for name in rows if name not in listed]:
        groups.append(("Other commands", rest))

    index = [
        "# Command-line reference\n",
        GENERATED_NOTICE.format(source="the `flow` command line in `python/flow_sdk`"),
        "The `flow` command is installed with the `rustflow-local-preview` "
        "package. Each command page shows the exact `--help` output, at 80 "
        "columns, of that command and its subcommands; run `flow COMMAND "
        "--help` for the same text in a terminal. `flow --version` prints the "
        "package version.\n",
    ]
    for group, names in groups:
        index.append(f"## {group}\n")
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
            "bounds. `flow limits` prints the same values as JSON and adds "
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
    if header != ["code", "phase", "removed_by", "message", "hint"]:
        raise ValueError(f"{REFUSALS}: unexpected columns {header}")
    rows = {phase: [] for phase in REFUSAL_PHASES}
    for record in records:
        if len(record) != 5:
            raise ValueError(f"{REFUSALS}: malformed row {record}")
        name, phase, removed_by, message, hint = record
        if phase not in REFUSAL_PHASES:
            raise ValueError(f"{REFUSALS}: describe phase {phase!r} in REFUSAL_PHASES")
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", name):
            raise ValueError(f"{REFUSALS}: invalid diagnostic code {name!r}")
        if removed_by.startswith("semantic:"):
            status = (
                "By design. "
                + inline_markdown(removed_by.removeprefix("semantic:").strip()).strip()
            )
        else:
            status = "Planned to be lifted"
        hint = inline_markdown(hint).strip()
        rows[phase].append(
            # The code is its own anchor: diagnostics.md#PLAN_TOO_LARGE.
            f'| <code id="{name}">{name}</code> | '
            f"{inline_markdown(message).strip()} | "
            f"{hint[0].upper() + hint[1:] if hint else ''} | {status} |\n"
        )
    parts = [
        "# Diagnostics and unsupported combinations\n",
        GENERATED_NOTICE.format(source=f"`{REFUSALS}`"),
        "RustFlow checks each plan and command against one native table "
        "of refusals. A refused `flow` command exits with status 2 and "
        "prints each diagnostic on one line as "
        "`WHERE: CODE: message (task T); hint`. From Python, the "
        "`PlanRefused` exception lists them in `codes` and `diagnostics`.\n",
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


# Generated reference pages, committed under docs/ and rebuilt by
# `public_docs.py generate`. A renderer returns one page's text, or a
# (pages, nav) pair for a directory of pages.
GENERATED_PAGES = {
    "Python SDK (flow_sdk.local)": ("reference/python-sdk.md", sdk_reference),
    "Command line (flow)": (CLI_DIR, cli_reference),
    "Limits": ("reference/limits.md", limits_reference),
    "Diagnostics and refusals": ("reference/diagnostics.md", diagnostics_reference),
}


def generated(root):
    """Every generated page's text by docs-relative path, and their navigation."""
    pages = {}
    nav = []
    for title, (page, render) in GENERATED_PAGES.items():
        result = render(root)
        if isinstance(result, str):
            pages[page] = result
            nav.append((title, page))
        else:
            directory_pages, directory_nav = result
            pages.update(directory_pages)
            nav.append((title, directory_nav))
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
    if stale:
        raise ValueError(
            "stale generated reference pages (run `python3 tools/public_docs.py "
            f"generate`): {', '.join(stale)}"
        )
    return pages, nav


# Internal vocabulary kept out of published pages, the README and the CLI
# help (which the generated CLI pages hold verbatim). A word joined to a
# hyphen, underscore, slash or dot is an identifier, such as the command
# `flow capture ordinary-poll`, the option `--ordinary-ancestry`, the file
# `ordinary-yaml.md` or the code `ENGINE_TRIGGER_RULE_ON_OLD_ROUTE`; those are
# not renamed and are not matched.
BANNED_TERMS = re.compile(
    r"(?<![\w/.-])(?:ordinary|legacy|old routes?|migration stages?)(?![\w-])"
    r"|(?<![\w/.-])(?:R32|LF)-[A-Z0-9][\w-]*",
    re.IGNORECASE,
)
TERM_ADVICE = (
    "say 'task' (or 'task/DAG'); the protected class is 'protected operations'; "
    "name what the reader can do, not the delivery plan"
)
# Pages that keep internal vocabulary on purpose, with the reason. Each entry
# is a docs-relative page, or "README.md".
TERM_EXEMPT_PAGES = {}
# Single lines allowed to keep a banned term: (page, exact text in the line,
# reason). Keep this short; fix the source instead where you can.
TERM_ALLOWED_LINES = (
    (
        "development/build-and-test.md",
        "tools/project.py task R32-",
        "the contributor command that lists a work item's tests takes its ID",
    ),
)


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
            for match in BANNED_TERMS.finditer(line):
                problems.append(f"{page}:{number}: {match[0]!r}")
    return problems


def check_terms(root):
    """Refuse internal vocabulary in the published pages and the README."""
    texts = {page: data.decode() for page, data in site_sources(root).items()}
    texts["README.md"] = read_source(root, "README.md").decode()
    if problems := term_problems(texts):
        raise ValueError(
            f"internal terms in published text ({TERM_ADVICE}):\n" + "\n".join(problems)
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

    External citations are not fetched; raw HTML is checked in rendered output
    for publishing, and is not an active page or asset in the retrieval index.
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


def check_site(site):
    """Check every rendered page, including links in raw HTML and deep pages."""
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
                target = (site / dest.lstrip("/")).resolve()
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
    """The navigation tabs: each section's titled pages, in NAV_SECTIONS order."""
    titles = {page: title for title, page in PUBLIC_PAGES.items()}
    placed = []
    for pages in NAV_SECTIONS.values():
        for page in pages:
            if isinstance(page, tuple):
                placed.extend(page[1])
            elif page:
                placed.append(page)
    if sorted(placed) != sorted(titles):
        raise ValueError("NAV_SECTIONS must place every public page exactly once")
    nav = []
    for section, pages in NAV_SECTIONS.items():
        items = []
        for page in pages:
            if page is GENERATED:
                items.extend(reference_nav)
            elif isinstance(page, tuple):
                group, members = page
                items.append((group, [(titles[member], member) for member in members]))
            else:
                items.append((titles[page], page))
        # A section of one page, such as Home, is a plain tab.
        nav.append(items[0] if len(items) == 1 else (section, items))
    return nav


def build_site(root, run):
    _, reference_nav = check_generated(root)
    check_terms(root)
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
    check_site(run / "site")
    (run / "site").rename(run / "public-site")
    return run / "public-site"


def memory_command(run, args, *, stdout=None):
    # Do not inherit user projects, credentials, provider configuration or .env.
    env = {
        key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL") if key in os.environ
    }
    env.update(
        HOME=str(run),
        XDG_CACHE_HOME=str(run / "cache"),
        BASIC_MEMORY_CONFIG_DIR=str(run / "state"),
        LITELLM_LOCAL_MODEL_COST_MAP="True",
        HF_HUB_OFFLINE="1",
    )
    external("bm", args, cwd=run, env=env, stdout=stdout)


def build_memory(root, run):
    sources = site_sources(root)
    check_public_source_references(sources)
    hashes = source_hashes(sources)
    for page, data in sources.items():
        canonical = f"docs/{page}"
        target = run / "corpus" / canonical
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(
            data
            + (
                f"\n\nDerived retrieval copy. Canonical source: `{canonical}`. "
                f"SHA-256: `{hashes[canonical]}`.\n"
            ).encode()
        )
    state = run / "state"
    state.mkdir(mode=0o700)
    config = {
        "projects": {MEMORY_PROJECT: {"path": str(run / "corpus"), "mode": "local"}},
        "default_project": MEMORY_PROJECT,
        "default_search_type": "text",
        "index_changes": False,
        "auto_update": False,
        "logfire_enabled": False,
        "logfire_send_to_logfire": False,
        "cloud_promo_opt_out": True,
    }
    (state / "config.json").write_text(json.dumps(config) + "\n", encoding="utf-8")
    memory_command(
        run,
        ["reindex", "--full", "--search", "--project", MEMORY_PROJECT],
        stdout=sys.stderr,
    )
    (run / "sources.json").write_text(
        json.dumps(hashes, indent=2) + "\n", encoding="utf-8"
    )
    return run


def search_memory(root, run, query):
    if not (run / "sources.json").is_file() or not (run / "state/memory.db").is_file():
        raise ValueError(
            "missing Basic Memory index; rebuild it or use filesystem search"
        )
    if json.loads((run / "sources.json").read_text()) != source_hashes(
        site_sources(root)
    ):
        raise ValueError(
            "stale Basic Memory index; rebuild it or use filesystem search"
        )
    memory_command(
        run,
        [
            "tool",
            "search-notes",
            "--local",
            "--project",
            MEMORY_PROJECT,
            "--json",
            "--",
            query,
        ],
    )


def output_path(path):
    path = path.resolve()
    if path.is_relative_to(ROOT):
        raise ValueError("output and index paths must be outside the product checkout")
    if not path.is_relative_to(OUTPUT_ROOT):
        raise ValueError(f"output and index paths must be under {OUTPUT_ROOT}")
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
        "generate", help="rewrite the generated reference pages under docs/reference"
    )
    commands.add_parser(
        "check-terms",
        help="fail if a published page or the README uses internal vocabulary",
    )
    commands.add_parser(
        "check-generated",
        help="fail if a committed generated reference page differs from its source",
    )
    memory = commands.add_parser("memory-build")
    memory.add_argument("--output", type=Path, required=True)
    search = commands.add_parser("memory-search")
    search.add_argument("--index", type=Path, required=True)
    search.add_argument("query")
    args = parser.parse_args()
    try:
        if args.command == "generate":
            write_generated(ROOT)
        elif args.command == "check-generated":
            check_generated(ROOT)
        elif args.command == "check-terms":
            check_terms(ROOT)
        elif args.command == "memory-search":
            search_memory(ROOT, output_path(args.index), args.query)
        else:
            output = output_path(args.output)
            output.mkdir(parents=True, exist_ok=True)
            run = Path(mkdtemp(prefix=f"{args.command}-", dir=output))
            if args.command == "build":
                print(build_site(ROOT, run))
            else:
                print(build_memory(ROOT, run))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"public docs: {error}\n")


if __name__ == "__main__":
    main()
