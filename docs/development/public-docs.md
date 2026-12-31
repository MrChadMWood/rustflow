# Build and search the public documentation site

The published corpus is an explicit allowlist of user guides, tutorials, the
roadmap, generated references and contributor pages. The adopted scope
(`docs/architecture/initial-release.md`), the r3.2 design packet under
`docs/architecture/r3.2/`, the acceptance overview and the implementation
status page are internal sources: they stay in the repository and are not
published. Earlier candidate guides, decision trees, historical archives and
private state are excluded. No generated site or retrieval hit can override
the adopted scope or establish product implementation. Rebuild old derived
indexes before using them; direct canonical-file search is sufficient to
continue development.

These are contributor tools, not RustFlow runtime or installation requirements.
Run from the product checkout with `uv` and an installed CPython 3.13.
Environments, dependency cache and generated outputs stay outside the checkout.
The default output root is `$HOME/.cache/rustflow-docs`. Set
`RUSTFLOW_DOCS_OUTPUT_ROOT` to choose another directory outside the checkout.

## Requirements for user-facing documentation

- **README and site home:** say who RustFlow is for, which problem it solves,
  what works in the current preview, and how to try it. Keep contributor setup
  and future release scope behind their own links.
- **Tutorials:** start from a clean supported environment and deliver one
  recognizable outcome. Include the input, runnable code, commands, and
  observable results, including intentional nonzero exits. The
  [first workflow](../tutorials/first-workflow.md) is the canonical beginner
  path; link to it rather than maintaining separate quickstarts.
- **Task guides:** organize around user actions. State what state or credentials
  the command needs, what result to expect, and which route limits affect that
  action. Keep recovery and operating details in the relevant runbook.
- **Reference and design:** distinguish the installed interface and supported
  boundaries from the adopted target. Label proposed APIs and private
  fixtures so they cannot be mistaken for runnable product examples.

Run changed runnable examples against a matching built artifact, using a fresh
installation outside the source checkout. Check the output and exit status
that the page tells the reader to expect. For documentation-only changes
without runnable steps, use the relevant link and site checks below.

## Build and preview

```sh
out="${RUSTFLOW_DOCS_OUTPUT_ROOT:-$HOME/.cache/rustflow-docs}"
UV_PROJECT_ENVIRONMENT="$out/docs-env" uv --cache-dir "$out/uv" sync \
  --locked --no-python-downloads --python 3.13 --only-group docs
site=$("$out/docs-env/bin/python" -B tools/public_docs.py build \
  --output "$out/preview") && "$out/docs-env/bin/python" -B -m http.server \
  --bind 127.0.0.1 --directory "$site" 8000
```

`UV_PROJECT_ENVIRONMENT` keeps the docs environment under `$out`. Without it,
`uv sync` or `uv run --group docs` leaves an ignored `.venv` in the checkout;
delete it afterwards, or set the variable as above.

Open `http://127.0.0.1:8000/`. Serve only the printed `public-site` directory,
never its parent, the staged `pages/`, or the canonical mixed documentation
tree. The command runs Zensical in strict mode and checks local targets and
anchors across all rendered pages and the search index. External reference
links are not crawled. The build does not rewrite sources, start a service,
install the SDK, or require Basic Memory, Node, or an LLM.

The site is built for a sub-path: `site_url` in `tools/docs_site/zensical.toml`
(`https://mrchadmwood.github.io/rustflow/`) gives the 404 page, the canonical
links and the sitemap the `/rustflow/` prefix, and `repo_url` adds the
repository link to the header. The link check refuses a root-absolute link
outside that prefix. Pages link to each other relatively, so the local server
above works at its root; only the 404 page expects the prefix. Change
`site_url` if the site is published elsewhere.

The default build (also selected by `--full`) starts at canonical `docs/index.md`
and includes only the explicitly listed tutorial, guide, roadmap, contributor and
ADR pages, plus the generated reference pages below. Pages are staged
unchanged.
A clean site build does not qualify a runtime example.

`PUBLIC_PAGES` in `tools/public_docs.py` gives each published page its title,
and `NAV_SECTIONS` places every one of them under exactly one navigation tab
(Home, Get started, Guides, Reference, Project); the build refuses a page that
is listed in one but not the other. A page's title is also its first heading, and the
landing page links to it with the same words. These navigation checks need no
docs environment:

```sh
python3.14 -B -m unittest tools.tests.test_docs_navigation \
  tools.tests.test_docs_terms tools.tests.test_generated_docs
```

`python3 tools/project.py test-tools` runs the same tests. The theme, palette toggle and Markdown
extensions, including content tabs (`=== "Python"`), are in
`tools/docs_site/zensical.toml`. Zensical renders content tabs, navigation
tabs, light and dark schemes and code copy buttons, and the Python API page is
generated Markdown, so the site needs no MkDocs plugin.

## Generated reference pages

The reference pages under `docs/reference/` are generated and committed, so
reviewers see reference changes in the diff that causes them:

| Page | Source |
| --- | --- |
| `python-sdk.md` | `python/rflow/local.py`: `__all__` grouped by purpose (`SDK_GROUPS` in `tools/public_docs.py`), other public definitions, signatures and docstrings, read without importing the module |
| `cli/index.md` and one `cli/COMMAND.md` per top-level command | `build_parser()` and `DELEGATED` in `python/rflow/_local_cli.py`, the parsers it delegates to, and `recovery-help.txt` for the native `rflow recovery`, as exact `--help` text; grouped by `CLI_GROUPS` |
| `limits.md` | the native limits block in `python/rflow/local.py`, with meanings from `LIMIT_MEANINGS` in `tools/public_docs.py` |
| `diagnostics.md` | `docs/reference/refusals.tsv` |
| `runtime-errors.md` | `docs/reference/runtime-errors.toml`, checked against every runtime error code in the code (see below) |

`refusals.tsv` and `recovery-help.txt` are written from the native tables by
flow-cli tests, which fail when the committed copy is stale. Rewrite them with:

```sh
RUSTFLOW_WRITE_GENERATED=1 cargo test --locked -p flow-cli --bin flow-local \
  --bin rflow -- refusal_ledger native_recovery_help
```

Change the source, never the page, then regenerate:

```sh
python3 -B tools/public_docs.py generate
python3 -B tools/public_docs.py check-generated
```

`check-generated` needs no docs environment and fails on any difference or
on a leftover command page. `python3 tools/project.py test-tools` runs the
same check (`tools/tests/test_generated_docs.py`), and the site build runs it
first. The CLI pages capture argparse output with `python3.14` (the running
interpreter if it is 3.14), because the usage layout differs between Python
minor versions; the tools environment is Python 3.13, so install
`python3.14` on `PATH` separately. A new native limit, or a new refusal
phase, must be described in `tools/public_docs.py` before the page
generates. A new top-level command or SDK export without a group appears
under "Other commands" or "Other exported names" until it is added to
`CLI_GROUPS` or `SDK_GROUPS`. A public `rflow.local` definition without a
docstring is refused; for a constant, put the docstring in a string literal
right after the assignment. Docstrings are prose: a paragraph of `>>>`
examples, or one indented under the paragraph before it, renders as a code
block, and an unbalanced backtick is refused.

`runtime-errors.md` lists the codes that `rflow` and the SDK print in a coded
message (`CODE: message`) and that are not plan refusals of `refusals.tsv`.
The code is the inventory: `runtime_error_sites` in `tools/public_docs.py`
collects every code that a message in `python/rflow` or `crates/flow-cli/src`
starts with (also after a `prefix: `), every code a `refused(CODE, ...)`
helper prints (filling the file's `ENGINE_..._{code}` template, if it has
one), and every code constant (`const NAME: &str = "NAME"`) of
`crates/flow-engine/src`. `runtime-errors.toml` gives each code a section,
`when` and `next`; a code printed from a value the scan cannot follow, such as
the run outcome table, names its defining file in `source`. `check-generated`
fails when a code is found and not described, when a described code is no
longer found (or its `source` no longer contains it), and when a code is also
in `refusals.tsv`. Diagnostics that the engine nests in one message, such as
the `[CODE] message` list of `ENGINE_PLAN_INVALID`, are not listed one by one.

## Internal vocabulary

`python3 -B tools/public_docs.py check-terms` fails when a published page,
the README or the CLI help uses internal vocabulary: "ordinary" (say "task",
or "task/DAG"; the protected class is "protected operations"), "legacy",
"old route", "migration stage", a work-item or milestone ID such as
`R32-M2-02` or `M2`, "r3.2" or a `docs/architecture/` path. Outside the
contributor page `development/build-and-test.md` it also refuses "candidate",
"fixture", "format NN" and `tests/installed/` paths. The CLI help is checked
through the generated command pages, which hold it verbatim. A word joined to
an underscore, slash or dot is an identifier and is not matched, so file names
and diagnostic codes keep their names. A command or option name built from
"ordinary" is refused unless `ALLOWED_IDENTIFIERS` lists it; the four
`ordinary-*` capture and catalog names stay listed until the pending decision
on renaming them. `TERM_EXEMPT_PAGES` and `TERM_ALLOWED_LINES` in
`tools/public_docs.py` list the few pages and lines that keep a term, each with
its reason; prefer fixing the source.

`python3 -B tools/public_docs.py check-literals` applies the same terms to the
messages users read: the string literals and docstrings under
`python/rflow` and `crates/flow-cli/src`. Tests, fixtures, byte strings,
values without spaces (protocol values), Rust `.expect()` panics and lint
`reason =` strings are skipped. `LITERAL_ALLOWED` lists the few literals that
keep a term, each with its reason (a format marker matched by stored data, or
a message another owner will reword). When you reword a message, change any
test or format marker that matches it in the same commit.

`check-literals` also refuses the retired message prefixes. Every message
a user reads starts with `rflow:`, from the Python command line and from the
bundled native engine alike. The check scans the sources, tests, fixtures and
docs. It refuses `flow:` at the start of a literal, a line or an escaped
newline, unless it is a one-word YAML mapping such as `flow: orders`. It also
refuses the engine executable's name followed by a colon anywhere
(`OLD_PREFIX` in `tools/public_docs.py`).

The site build and `python3 tools/project.py test-tools`
(`tools/tests/test_docs_terms.py`) run both checks.

## Included example files

Tutorials and guides do not type complete workflow files in Markdown, with
one exception: the first workflow's single-file `orders.py`, which the first
tutorial, the Why RustFlow page and the RustFlow tab of the comparison show
inline so that a reader sees the whole program. Each copy must equal
`examples/tutorials/first-workflow/` (`tools/tests/test_docs_inline_examples.py`
checks it), and the installed journeys run the blocks they extract from the
pages. Other pages include files from `examples/` with a Snippets line inside
a fenced block:

````md
```python title="orders.py"
--8<-- "examples/tutorials/first-workflow/orders.py"
```
````

The builder copies only the referenced files from `examples/` into the build
and refuses any other snippet path. `tests/installed/tutorial_examples.py`
runs each tutorial's documented commands against an installed wheel. It
checks that every command it runs appears verbatim in the page, and that
every documented command runs unless it is listed in its `EXPECTED_UNRUN`
with a reason; its World
Bank step uses a recorded API response instead of the network.
`tests/installed/guide_examples.py` does the same for the guides that include
files from `examples/guides/`, and also compares the JSON blocks they show
with what the wheel prints.

When adding a maintained page, explicitly admit it in `tools/public_docs.py`
and check its links, including links from its destinations. The builder does
not traverse links to decide what to publish. Replace dependencies on private
material with self-contained public prose. Do not stage history, qualification,
task state, or packaging evidence to make the build succeed.

## Optional local retrieval

```sh
UV_PROJECT_ENVIRONMENT="$out/memory-env" uv --cache-dir "$out/uv" sync \
  --locked --no-python-downloads --python 3.13 --only-group memory
index=$("$out/memory-env/bin/python" -B tools/public_docs.py memory-build \
  --output "$out/memory") && "$out/memory-env/bin/python" -B tools/public_docs.py memory-search \
  --index "$index" 'task admission'
```

The isolated Basic Memory project indexes only derived copies of the same
Markdown pages the site publishes: the maintained public pages and the
committed generated reference pages. Each copy records its canonical path and
SHA-256; HTML, private projects, task state, evidence and history are not
indexed. The wrapper uses local full-text search, not embeddings,
cloud sync or the user's Basic Memory configuration. A missing or stale index
is refused; rerun `memory-build` and use the new directory. Already-generated
directories are disposable and can be removed when no longer in use.

Search hits locate sources, not decisions or task truth. Reopen the full
canonical Markdown before relying on a hit. If memory is not installed, missing,
or stale, find the same sources directly:

```sh
rg -n 'task' docs/architecture/initial-release.md docs/architecture/engine.md
```

## Verification and quality tools

```sh
"$out/docs-env/bin/python" -B -m unittest tools.docs_site.tests.Site tools.docs_site.tests.Generated tools.docs_site.tests.Boundaries
"$out/memory-env/bin/python" -B -m unittest tools.docs_site.tests.Memory
UV_PROJECT_ENVIRONMENT="$out/quality-env" uv --cache-dir "$out/uv" sync \
  --locked --no-python-downloads --python 3.13 --only-group quality
"$out/quality-env/bin/ruff" check --no-cache tools/public_docs.py tools/docs_site/tests.py
"$out/quality-env/bin/ruff" format --check --no-cache tools/public_docs.py tools/docs_site/tests.py
```

The quality group retains the versions in `tools/requirements-quality.txt`;
that file's existing prepared Linux wheel procedure remains available separately.
The lock covers the contributor groups together, but installing with
`--only-group` keeps their environments independent.
