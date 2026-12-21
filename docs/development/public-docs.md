# Build and search the public documentation site

The current corpus is an explicit allowlist of user guides, current
architecture/status and the adopted r3.2 design sources. Earlier candidate guides,
decision trees, historical archives and private state are excluded. The review’s
original proposal labels are interpreted through `docs/architecture/initial-release.md`.
No generated site or retrieval hit can override that scope or establish product
implementation. After this update, rebuild old derived indexes before using them;
direct canonical-file search is sufficient to continue development.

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

Open `http://127.0.0.1:8000/`. Serve only the printed `public-site` directory,
never its parent, the staged `pages/`, or the canonical mixed documentation
tree. The command runs Zensical in strict mode and checks local targets and
anchors across all rendered pages and the search index. External reference
links are not crawled. The build does not rewrite sources, start a service,
install the SDK, or require Basic Memory, Node, or an LLM.

For the byte-exact r3.2 review, the site builder escapes literal citation labels
and fences two indented YAML examples in the staged copies only. These fixes
apply only to the matching installed page hashes; changed or newly admitted
pages receive no such rewrite. The canonical packet, its manifest and the
retrieval input stay unchanged. Strict link and anchor checks still apply.

The default build (also selected by `--full`) starts at canonical `docs/index.md`
and includes only the explicitly listed tutorial, guides, reference, architecture,
review and ADR pages, plus the generated reference pages below.
A clean site build does not qualify a runtime example.

## Generated reference pages

Four pages under `docs/reference/` are generated and committed, so reviewers
see reference changes in the diff that causes them:

| Page | Source |
| --- | --- |
| `python-sdk.md` | `python/flow_sdk/local.py`: `__all__`, other public definitions, signatures and docstrings, read without importing the module |
| `cli.md` | the `flow` argparse tree in `python/flow_sdk/_local_cli.py` and the parsers it delegates to, as exact `--help` text |
| `limits.md` | the native limits block in `python/flow_sdk/local.py`, with meanings from `LIMIT_MEANINGS` in `tools/public_docs.py` |
| `diagnostics.md` | `docs/reference/refusals.tsv` |

Change the source, never the page, then regenerate:

```sh
python3 -B tools/public_docs.py generate
python3 -B tools/public_docs.py check-generated
```

`check-generated` needs no docs environment and fails on any difference; the
site build runs the same check first. The CLI page captures argparse output
with `python3.14` (the running interpreter if it is 3.14), because the usage
layout differs between Python minor versions. A new native limit, or a new
refusal phase, must be described in `tools/public_docs.py` before the page
generates. A public `flow_sdk.local` definition without a docstring is
refused; for a constant, put the docstring in a string literal right after
the assignment.

## Included example files

Tutorials do not type workflow code in Markdown. They include files from
`examples/` with a Snippets line inside a fenced block:

````md
```python title="orders.py"
--8<-- "examples/tutorials/first-workflow/orders.py"
```
````

The builder copies only the referenced files from `examples/` into the build
and refuses any other snippet path. `tests/installed/tutorial_examples.py`
runs each tutorial's documented commands against an installed wheel and
checks that every command it runs appears verbatim in the page; its World
Bank step uses a recorded API response instead of the network.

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
maintained public Markdown pages. Each copy records its canonical path and
SHA-256; generated API pages, HTML, private projects, task state, evidence and
history are not indexed. The wrapper uses local full-text search, not embeddings,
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
