# Build and search the public documentation preview

These are contributor tools, not RustFlow runtime or installation requirements.
Run from the product checkout with `uv` and an installed CPython 3.13. The
following `out` path is for a checkout under the outer workspace's `worktrees/`;
use `../.cache/rs-docs-tools` instead from the workspace's main product checkout.
Environments, dependency cache and generated outputs stay outside the checkout.

## Build and preview

```sh
out=$(realpath -m ../../.cache/rs-docs-tools)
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

This preview intentionally includes the native engine boundaries, acceptance
ADR, and a generated reference for the Python package-level exports. The export
reference is source-derived, not a claim of installation support. The preview
does not replace `docs/index.md` or qualify the omitted runbook examples.

Use the same build command with `--full` to diagnose the canonical landing page
and its intended guides. That build currently fails strict validation: the
quickstart and publication/reuse guides lead to private state or qualification;
the prepared-Python, native-record, storage and reuse pages also lead to
unconverted supporting formats, decisions, and runbooks. Review the exact
source/line diagnostics. Convert and explicitly admit maintained public targets,
or replace dependencies on private material with self-contained public prose.
Do not stage history, qualification, task state, or packaging evidence to make
the build succeed. Neither build traverses links to decide what to publish.

## Optional local retrieval

```sh
UV_PROJECT_ENVIRONMENT="$out/memory-env" uv --cache-dir "$out/uv" sync \
  --locked --no-python-downloads --python 3.13 --only-group memory
index=$("$out/memory-env/bin/python" -B tools/public_docs.py memory-build \
  --output "$out/memory") && "$out/memory-env/bin/python" -B tools/public_docs.py memory-search \
  --index "$index" 'fenced transaction'
```

The isolated Basic Memory project indexes only derived copies of the two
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
rg -n 'fenced transaction' docs/adr/native-acceptance.md docs/architecture/engine.md
```

## Verification and quality tools

```sh
"$out/docs-env/bin/python" -B -m unittest tools.docs_site.tests.Site tools.docs_site.tests.Boundaries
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
