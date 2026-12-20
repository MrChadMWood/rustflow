"""Build the explicitly maintained public docs and optional local retrieval."""

import argparse
import ast
import hashlib
import json
import os
from pathlib import Path
import re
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


def signature(node):
    if isinstance(node, ast.ClassDef):
        bases = [*node.bases, *node.keywords]
        suffix = f"({', '.join(map(ast.unparse, bases))})" if bases else ""
        return f"class {node.name}{suffix}"
    prefix = "async " if isinstance(node, ast.AsyncFunctionDef) else ""
    result = f" -> {ast.unparse(node.returns)}" if node.returns else ""
    return f"{prefix}def {node.name}({ast.unparse(node.args)}){result}"


def sdk_reference(root):
    """Render the package-level exports without importing or executing SDK code."""
    sdk = "python/flow_sdk"
    entry = ast.parse(read_source(root, f"{sdk}/__init__.py"))
    (exports,) = [
        ast.literal_eval(node.value)
        for node in entry.body
        if isinstance(node, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets)
    ]
    imports = {
        alias.asname or alias.name: (node.module, alias.name)
        for node in entry.body
        if isinstance(node, ast.ImportFrom) and node.level == 1
        for alias in node.names
    }
    modules = {}
    parts = [
        "# Python SDK package exports\n",
        "Generated from the checkout's `flow_sdk.__all__`. This is the source-level "
        "package entry surface of the current implementation, not the complete "
        "adopted r3.2 API or an installation/release support claim. "
        "Class signatures show explicit declarations; generated or inherited "
        "members are not expanded.\n",
    ]
    for name in exports:
        module, original = imports[name]
        if module not in modules:
            modules[module] = ast.parse(read_source(root, f"{sdk}/{module}.py"))
        parts.append(f"## {name}\n\nDefined in `flow_sdk.{module}`.\n")
        definitions = (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
        for node in modules[module].body:
            if isinstance(node, definitions) and node.name == original:
                declaration = signature(node)
                if isinstance(node, ast.ClassDef):
                    methods = [
                        member
                        for member in node.body
                        if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef))
                        and (
                            member.name == "__init__" or not member.name.startswith("_")
                        )
                    ]
                    if methods:
                        declaration += ":\n" + "\n".join(
                            "    " + signature(member) for member in methods
                        )
                parts.append(fenced(declaration, "python"))
                if docstring := ast.get_docstring(node):
                    parts.append(fenced(docstring))
                break
            if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == original for t in node.targets
            ):
                parts.append(fenced(ast.unparse(node), "python"))
                break
        else:
            raise ValueError(f"cannot document flow_sdk.{name}: no source declaration")
    return "\n".join(parts)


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


def build_site(root, run):
    sources = public_sources(root)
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

    (staged / "python-api.md").write_text(sdk_reference(root), encoding="utf-8")
    nav = {**PUBLIC_PAGES, "Python SDK exports": "python-api.md"}
    config = read_source(root, "tools/docs_site/zensical.toml").decode()
    items = ",\n".join(
        f"  {{ {json.dumps(title)} = {json.dumps(page)} }}"
        for title, page in nav.items()
    )
    (run / "zensical.toml").write_text(
        config.replace("[project.theme]", f"nav = [\n{items}\n]\n\n[project.theme]"),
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
    memory = commands.add_parser("memory-build")
    memory.add_argument("--output", type=Path, required=True)
    search = commands.add_parser("memory-search")
    search.add_argument("--index", type=Path, required=True)
    search.add_argument("query")
    args = parser.parse_args()
    try:
        if args.command == "memory-search":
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
