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
    "Run and resume your first workflow": "tutorials/first-workflow.md",
    "Download World Bank data and write a CSV": "tutorials/world-bank-etl.md",
    "Ordinary YAML authoring": "runbooks/ordinary-yaml.md",
    "Static DAG planning and control edges": "runbooks/control-dag.md",
    "Resume an ordinary DAG": "runbooks/ordinary-resume.md",
    "Ordinary retry preview": "runbooks/ordinary-retry.md",
    "Rerun selected ordinary tasks": "runbooks/ordinary-rerun.md",
    "Ordinary task cancellation": "runbooks/ordinary-cancel.md",
    "Recover an ordinary local database": "runbooks/ordinary-recovery.md",
    "Evaluate an ordinary local sensor": "runbooks/local-sensor-evaluation.md",
    "PostgreSQL Unix-socket preview": "runbooks/postgres-preview.md",
    "Configure local task placement": "runbooks/ordinary-placement.md",
    "Shared deployments and workers": "runbooks/shared-deployments.md",
    "Local ordinary-task preview": "runbooks/local-preview.md",
    "Static catalog screenshots": "screenshots/README.md",
    "Current implementation": "reference/current-implementation.md",
    "Acceptance and delivery": "reference/acceptance-overview.md",
    "Build and test from source": "development/build-and-test.md",
    "Adopted initial-release scope": "architecture/initial-release.md",
    "Native engine boundaries": "architecture/engine.md",
    "SDK-first integration decision": "adr/sdk-first.md",
    "Native acceptance decision": "adr/native-acceptance.md",
    "Operational profiles decision": "adr/operational-profiles.md",
    "Lifecycle authority decision": "adr/lifecycle-authority.md",
    "Identity and first-release formats": "adr/identity-and-compatibility.md",
    "r3.2 revised plan": "architecture/r3.2/REVISED-PLAN.md",
    "r3.2 protocols": "architecture/r3.2/PROTOCOLS.md",
    "r3.2 extract/load case": "architecture/r3.2/WORKFLOW-CASE-STUDY.md",
    "r3.2 worker task/group policies": "architecture/r3.2/WORKER-PLACEMENT.md",
    "r3.2 semantic detail": "architecture/r3.2/SEMANTIC-DETAILS.md",
    "r3.2 OpenLineage and transforms": "architecture/r3.2/OPENLINEAGE-TRANSFORMS.md",
    "r3.2 source register": "architecture/r3.2/SOURCES.md",
}
PUBLIC_ASSETS = (
    "screenshots/catalog-run-discovery.png",
    "screenshots/catalog-run-detail.png",
    "screenshots/catalog-scheduled-empty.png",
    "screenshots/catalog-ordered-backlog.png",
    "screenshots/catalog-native-confirmation.png",
)
MEMORY_PROJECT = "rustflow-public-docs"
# The generated reference group follows the tutorials in the navigation.
NAV_REFERENCE_AFTER = "tutorials/world-bank-etl.md"
SNIPPET = re.compile(r'^[ \t]*-+8<-+[ \t]+"([^"\n]+)"[ \t]*$', re.MULTILINE)

# Presentation fixes are for these exact installed review pages, not a Markdown
# dialect for new sources. A changed page gets the ordinary strict renderer.
REVIEW_RENDER_HASHES = {
    "OPENLINEAGE-TRANSFORMS.md": "962dbe49a69fc0320c41070c279ecd562614fdc58718af0bd6664da49ba89bd4",
    "PROTOCOLS.md": "89552aea971d129587deaf878755b4f3f5cfb0ce09360a673b3b22b933a69961",
    "REVISED-PLAN.md": "4a96b058eedcb78642a1efbed38013ba0a753b9ee4bdb7c8d905c30c09dda801",
    "SEMANTIC-DETAILS.md": "115f53aaaee15cd31bceb3b62b6a52967eab83475dd96fe02629883c76857527",
    "WORKER-PLACEMENT.md": "fb349b3888491bca2532cf1926dc39e89f3b7b41d28c18f6102f677b18885629",
    "WORKFLOW-CASE-STUDY.md": "3bf6d34cb257519981812f912e296fa9abd9a0399ed6c0c5b911eba0448bacc6",
}
REVIEW_YAML_EXAMPLES = {
    "WORKER-PLACEMENT.md": "task_groups:",
    "WORKFLOW-CASE-STUDY.md": "ordering:",
}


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


def stage_review_page(page, data):
    directory, _, name = page.rpartition("/")
    if (
        directory != "architecture/r3.2"
        or REVIEW_RENDER_HASHES.get(name) != hashlib.sha256(data).hexdigest()
    ):
        return data

    # These citation labels are plain text, not Markdown reference links.
    text = re.sub(
        r"(?<= )\[(?:[SADLO]\d+(?:[-–,; ]+[SADLO]\d+)*|P[123][^\]\n]*)\]"
        r"(?=$|\. )",
        lambda match: "\\" + match[0],
        data.decode(),
        flags=re.MULTILINE,
    )
    if start := REVIEW_YAML_EXAMPLES.get(name):
        # Fence only the identified indented example, not arbitrary paragraphs.
        text = re.sub(
            rf"(?m)^    {re.escape(start)}\n(?:^    .*\n)+",
            lambda match: fenced(
                "\n".join(line[4:] for line in match[0].splitlines()), "yaml"
            ),
            text,
            count=1,
        )
    return text.encode()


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
# When the table is consulted: reading the plan, checking the command,
# admitting the plan, selecting a window or expanding a mapped task.
REFUSAL_PHASES = {
    "admission": "Admission",
    "mapping": "Mapping",
    "request": "Command",
    "window": "Window",
    "wire": "Plan",
}


def signature(node):
    if isinstance(node, ast.ClassDef):
        bases = [*node.bases, *node.keywords]
        suffix = f"({', '.join(map(ast.unparse, bases))})" if bases else ""
        return f"class {node.name}{suffix}"
    prefix = "async " if isinstance(node, ast.AsyncFunctionDef) else ""
    result = f" -> {ast.unparse(node.returns)}" if node.returns else ""
    line = f"{prefix}def {node.name}({ast.unparse(node.args)}){result}"
    if len(line) <= 88:
        return line
    return (
        f"{prefix}def {node.name}(\n"
        + "".join(f"    {item},\n" for item in parameters(node.args))
        + f"){result}"
    )


def parameters(args):
    """One source string per parameter, with the `/` and `*` markers."""

    def one(arg, default=None):
        text = arg.arg + (f": {ast.unparse(arg.annotation)}" if arg.annotation else "")
        if default is not None:
            text += (" = " if arg.annotation else "=") + ast.unparse(default)
        return text

    positional = [*args.posonlyargs, *args.args]
    defaults = [None] * (len(positional) - len(args.defaults)) + args.defaults
    items = [one(arg, default) for arg, default in zip(positional, defaults)]
    if args.posonlyargs:
        items.insert(len(args.posonlyargs), "/")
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


def docstring_markdown(text):
    """Docstring prose as Markdown: code spans stay, other markup is literal."""
    out = []
    for piece in re.split(r"(``.+?``|`[^`\n]+`)", text):
        if piece.startswith("`"):
            out.append(code(piece.strip("`")))
        else:
            out.append(re.sub(r"([\\\[\]<>*|#])", r"\\\1", piece))
    return "".join(out).strip() + "\n"


def parameter_rows(node):
    args = node.args
    positional = [*args.posonlyargs, *args.args]
    defaults = [None] * (len(positional) - len(args.defaults)) + args.defaults
    rows = []
    for index, (arg, default) in enumerate(zip(positional, defaults)):
        if arg.arg in {"self", "cls"} and index == 0:
            continue
        kind = "positional only" if arg in args.posonlyargs else "positional or keyword"
        rows.append((arg, kind, default))
    if args.vararg:
        rows.append((args.vararg, "variadic positional", None))
    rows.extend(
        (arg, "keyword only", default)
        for arg, default in zip(args.kwonlyargs, args.kw_defaults)
    )
    if args.kwarg:
        rows.append((args.kwarg, "variadic keyword", None))
    if not rows:
        return ""
    lines = ["| Parameter | Kind | Default |", "| --- | --- | --- |"]
    for arg, kind, default in rows:
        if default is None:
            value = "—" if kind.startswith("variadic") else "required"
        else:
            value = ast.unparse(default)
            # Private sentinels mean "not passed"; their names are not API.
            value = "omitted" if value.startswith("_") else code(value)
        lines.append(f"| {code(arg.arg)} | {kind} | {value} |")
    return "\n".join(lines) + "\n"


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
    return docstring_markdown(first).strip() if first else ""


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

    def kind(name):
        node = definitions[name]
        if isinstance(node, ast.ClassDef):
            return "class"
        return "constant" if isinstance(node, ast.Assign) else "function"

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
            if is_exception(node):
                init = None  # Raised by the SDK, not constructed by callers.
            if init is not None:
                declaration += f"\n{name}({ast.unparse(init.args).removeprefix('self, ').removeprefix('self')})"
            parts.append(fenced(declaration, "python"))
            parts.append(docstring_markdown(doc))
            if init is not None and (table := parameter_rows(init)):
                parts.append(table)
            for member in node.body:
                if isinstance(
                    member, (ast.FunctionDef, ast.AsyncFunctionDef)
                ) and not member.name.startswith("_"):
                    parts.append(f"#### {name}.{member.name}\n")
                    parts.append(fenced(signature(member), "python"))
                    if member_doc := ast.get_docstring(member):
                        parts.append(docstring_markdown(member_doc))
                    if table := parameter_rows(member):
                        parts.append(table)
            return "\n".join(parts)
        parts.append(fenced(signature(node), "python"))
        parts.append(docstring_markdown(doc))
        if table := parameter_rows(node):
            parts.append(table)
        return "\n".join(parts)

    def doc_of(name):
        node = definitions.get(name)
        if isinstance(node, ast.Assign):
            return attributes.get(name)
        return ast.get_docstring(node) if node is not None else None

    groups = (
        ("Classes", "class"),
        ("Constants", "constant"),
        ("Functions", "function"),
    )
    parts = [
        "# Python SDK reference\n",
        GENERATED_NOTICE.format(source=f"`{SDK_MODULE}`"),
        "Workflows import from `flow_sdk.local`, for example "
        "`from flow_sdk.local import task`. This page lists the names in "
        "`flow_sdk.local.__all__`, then the module's other public definitions. "
        "It is generated from the module source; Python keeps each docstring, "
        "so `help(flow_sdk.local.task)` shows the same text.\n",
        "| Name | Kind | Summary |\n| --- | --- | --- |\n"
        + "".join(
            f"| [{code(name)}](#{name.lower()}) | {kind(name)} | {summary_line(doc_of(name))} |\n"
            for name in [*exports, *others]
        ),
    ]
    for title, wanted in groups:
        names = [name for name in exports if kind(name) == wanted]
        if names:
            parts.append(f"## {title}\n")
            parts.extend(entry(name) for name in names)
    if others:
        parts.append(
            "## Other public definitions\n\n"
            "These names are importable from `flow_sdk.local` but are not in "
            "its `__all__`.\n"
        )
        parts.extend(entry(name) for name in others)
    return "\n".join(parts)


CLI_CAPTURE = r"""
import argparse, contextlib, io, json, sys
sys.path.insert(0, sys.argv[1])
from flow_sdk import _local_cli, _local_deployment, _local_engine_rerun

class Captured(Exception):
    pass

def capture(parser, *_args, **_kwargs):
    raise Captured(parser)

_local_cli._ArgumentParser.parse_args = capture
try:
    _local_cli.main(["plan"])
except Captured as found:
    (root,) = found.args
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

walk(root, [], None)
delegated = [
    (["rerun", "--parent"], "rerun selected tasks of an execution-engine run as a new linked run",
     _local_engine_rerun.main, ["rerun", "SOURCE", "--parent", "RUN", "--help"]),
    (["restore"], "check, deactivate, copy, validate or activate an execution-engine deployment",
     _local_engine_rerun.main, ["restore", "--help"]),
    (["deploy"], "shared deployments and workers: the deploy, worker, workers, tasks, policy "
     "and domains commands", _local_deployment.main, ["deploy", "--help"]),
]
for path, summary, main, argv in delegated:
    pages.append({"path": path, "summary": summary, "help": printed(main, argv)})
json.dump(pages, sys.stdout)
"""


def cli_python():
    if sys.version_info[:2] == (3, 14):
        return sys.executable
    found = shutil.which(CLI_PYTHON)
    if found is None:
        raise ValueError(
            f"the CLI reference is generated with {CLI_PYTHON}; install it"
        )
    return found


def cli_help(root):
    """Capture every `--help` text of the `flow` argparse tree from the checkout."""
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
    return json.loads(result.stdout)


def cli_reference(root):
    pages = cli_help(root)

    def title(page):
        return " ".join(["flow", *page["path"]])

    def anchor(page):
        # The default Markdown `toc` slug of the section heading.
        return re.sub(
            r"[-\s]+", "-", re.sub(r"[^\w\s-]", "", title(page).lower())
        ).strip("-")

    # Delegated parsers follow the argparse command they share a name with.
    first = {}
    for index, page in enumerate(pages):
        first.setdefault(tuple(page["path"][:1]), index)
    pages.sort(key=lambda page: first[tuple(page["path"][:1])])

    parts = [
        "# Command-line reference\n",
        GENERATED_NOTICE.format(source="the `flow` argparse tree in `python/flow_sdk`"),
        "Each section is the exact `--help` output, at 80 columns, of one `flow` command, as "
        "printed by the installed package. Run `flow COMMAND --help` for the "
        "same text in a terminal. `flow --version` prints the package version.\n",
        "`flow recovery` is answered by the bundled native engine; run "
        "`flow recovery --help` for its commands.\n",
        "| Command | Summary |\n| --- | --- |\n"
        + "".join(
            f"| [{code(title(page))}](#{anchor(page)}) | "
            f"{docstring_markdown(page['summary']).strip() if page['summary'] else ''} |\n"
            for page in pages
            if len(page["path"]) == 1
        ),
    ]
    for page in pages:
        depth = 2 if len(page["path"]) <= 1 else 3
        parts.append(f"{'#' * depth} {title(page)}\n")
        if page["summary"]:
            parts.append(
                docstring_markdown(
                    page["summary"][0].upper() + page["summary"][1:] + "."
                )
            )
        parts.append(fenced(page["help"].rstrip("\n"), "text"))
    return "\n".join(parts)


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
    """Render the generated refusal ledger as a table of plan diagnostics."""
    lines = [
        line
        for line in read_source(root, REFUSALS).decode().splitlines()
        if line and not line.startswith("#")
    ]
    header, *records = (line.split("\t") for line in lines)
    if header != ["code", "phase", "removed_by", "message"]:
        raise ValueError(f"{REFUSALS}: unexpected columns {header}")
    rows = []
    for record in records:
        if len(record) != 4:
            raise ValueError(f"{REFUSALS}: malformed row {record}")
        name, phase, removed_by, message = record
        if phase not in REFUSAL_PHASES:
            raise ValueError(f"{REFUSALS}: describe phase {phase!r} in REFUSAL_PHASES")
        if removed_by.startswith("semantic:"):
            status = (
                "By design: "
                + docstring_markdown(
                    removed_by.removeprefix("semantic:").strip()
                ).strip()
            )
        else:
            status = "Planned to be lifted"
        rows.append(
            f"| {code(name)} | {REFUSAL_PHASES[phase]} | "
            f"{docstring_markdown(message).strip()} | {status} |\n"
        )
    return "\n".join(
        [
            "# Diagnostics and unsupported combinations\n",
            GENERATED_NOTICE.format(source=f"`{REFUSALS}`"),
            "RustFlow checks each plan and command against one native table "
            "of refusals. A refused `flow` command exits with status 2 and "
            "prints each diagnostic as `WHERE: CODE: message`. From Python, "
            "the `PlanRefused` exception lists them in `codes` and "
            "`diagnostics`. `flow-local plan rules --tsv` prints the same "
            "table.\n",
            "Most rows are combinations of features that the current release "
            "does not run together yet. Rows marked *By design* stay refused. "
            "*Checked* names the step that refuses: reading the plan, checking "
            "the command's options, admitting the plan, selecting a window or "
            "expanding a mapped task.\n",
            "| Code | Checked | Message | Status |\n| --- | --- | --- | --- |\n"
            + "".join(rows),
        ]
    )


GENERATED_PAGES = {
    "Python SDK (flow_sdk.local)": ("reference/python-sdk.md", sdk_reference),
    "Command line (flow)": ("reference/cli.md", cli_reference),
    "Limits": ("reference/limits.md", limits_reference),
    "Diagnostics and refusals": ("reference/diagnostics.md", diagnostics_reference),
}


def generated_pages(root):
    return {page: render(root) for page, render in GENERATED_PAGES.values()}


def write_generated(root):
    for page, text in generated_pages(root).items():
        (root / "docs" / page).write_text(text, encoding="utf-8")


def check_generated(root):
    """Refuse committed reference pages that differ from their sources."""
    stale = [
        f"docs/{page}"
        for page, text in generated_pages(root).items()
        if not (root / "docs" / page).is_file()
        or (root / "docs" / page).read_text(encoding="utf-8") != text
    ]
    if stale:
        raise ValueError(
            "stale generated reference pages (run `python3 tools/public_docs.py "
            f"generate`): {', '.join(stale)}"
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
    targets = (
        sources.keys()
        | set(PUBLIC_ASSETS)
        | {page for page, _ in GENERATED_PAGES.values()}
    )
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
            for page, _ in GENERATED_PAGES.values()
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


def build_site(root, run):
    check_generated(root)
    sources = site_sources(root)
    check_public_source_references(sources)
    staged = run / "pages"
    staged.mkdir()
    for page, data in sources.items():
        target = staged / page
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(stage_review_page(page, data))
    for asset in PUBLIC_ASSETS:
        target = staged / asset
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(read_source(root, f"docs/{asset}"))
    # Snippets resolve against the run directory, which holds only these files.
    for name in snippet_files(sources):
        target = run / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(read_source(root, name))

    nav = []
    for title, page in PUBLIC_PAGES.items():
        nav.append((title, page))
        if page == NAV_REFERENCE_AFTER:
            nav.append(
                (
                    "Reference",
                    [(title, page) for title, (page, _) in GENERATED_PAGES.items()],
                )
            )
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
    sources = public_sources(root)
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
        public_sources(root)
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
