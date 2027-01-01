# Build the public documentation site

The public site is built from `docs/` by `tools/public_docs.py` with
Zensical. It publishes an explicit list of pages; every other file under
`docs/`, this page included, stays in the repository only. The builder
never follows links to decide what to publish.

These are contributor tools, not RustFlow runtime requirements. Run them
from the product checkout with `uv` and CPython 3.13, plus `python3.14` on
`PATH` for the command-line reference. Environments, caches and built
sites stay outside the checkout: under `$HOME/.cache/rustflow-docs`, or
`RUSTFLOW_DOCS_OUTPUT_ROOT` if set.

## Layout

`PUBLIC_PAGES` in `tools/public_docs.py` maps each published page's title
to its path, and `NAV_SECTIONS` places every published and generated page
under exactly one tab. The build refuses a page that is listed in one and
not the other, and the navigation tests refuse a page whose first heading
is not its title.

| Tab | Holds | Kind |
| --- | --- | --- |
| Home | `index.md` | A landing page |
| Learn | `learn/`: why, install, the tutorial, examples | Tutorials: one path from a clean environment to one outcome, each page linking to the previous and next |
| Guides | `guides/author`, `data`, `run`, `automate`, `deploy` | How-to guides: one task each, from a working state named in the first paragraph |
| Concepts | `concepts/` | Explanations: why the product behaves as it does, with a diagram where there is a sequence or a state machine |
| Reference | `reference/`: generated pages, file formats, platforms, glossary | Facts to look up, in tables, with no instructions |
| About | `about/`, the contributor and design pages | Comparison, release notes, licence |

One kind per page. A guide opens with a plain paragraph that says what the
reader will have done, uses its own headings for the steps, runs 80 to 200
lines, and ends with links to at least one Reference and one Concept page.
A concept page opens with its answer in one paragraph and has one section
per "why" or "what if". A reference page states each fact once; other
pages link to it instead of repeating it.

The theme, palette and Markdown extensions (content tabs, admonitions,
`attr_list`, Mermaid diagrams, snippets) are set in
`tools/docs_site/zensical.toml`. `site_url` there
(`https://mrchadmwood.github.io/rustflow/`) gives the canonical links, the
sitemap and the 404 page their prefix; pages link to each other
relatively.

## Build and preview

```sh
out="${RUSTFLOW_DOCS_OUTPUT_ROOT:-$HOME/.cache/rustflow-docs}"
UV_PROJECT_ENVIRONMENT="$out/docs-env" uv --cache-dir "$out/uv" sync \
  --locked --no-python-downloads --python 3.13 --only-group docs
site=$("$out/docs-env/bin/python" -B tools/public_docs.py build \
  --output "$out/preview") && "$out/docs-env/bin/python" -B -m http.server \
  --bind 127.0.0.1 --directory "$site" 8000
```

The build first checks that the generated pages are current, then runs
Zensical in strict mode and checks every local link and anchor across the
rendered pages and the search index. External links are not crawled.
Open `http://127.0.0.1:8000/`, and serve only the printed site directory.
Without `UV_PROJECT_ENVIRONMENT`, `uv sync` leaves an ignored `.venv` in the
checkout; delete it afterwards.

## Generated pages

Generated pages are committed, so a review sees a reference change in the
diff that causes it. Change the source, never the page:

```sh
python3.14 -B tools/public_docs.py generate
python3.14 -B tools/public_docs.py check-generated
```

`check-generated` needs no docs environment. It fails on any difference,
on a leftover page, and on a source the generator cannot describe.

| Page | Source |
| --- | --- |
| `reference/sdk/` | `python/rflow/local.py`, read without importing it: one page per group of `SDK_GROUPS` in `tools/public_docs.py`, with signatures and docstrings. A public name in no group, or in two, is refused. |
| `reference/cli/` | the exact `--help` of every command, grouped by `CLI_GROUPS`; `recovery-help.txt` for `rflow recovery` |
| `reference/limits.md` | the native limits block in `python/rflow/local.py`, with meanings from `LIMIT_MEANINGS` |
| `reference/diagnostics.md` | `docs/reference/refusals.tsv` |
| `reference/runtime-errors.md` | `docs/reference/runtime-errors.toml`, checked against every runtime error code in the code |
| `reference/states.md` | the `vocabulary!` enums of `crates/flow-store-api/src/rows.rs`, with meanings from `docs/reference/states.toml` |
| `reference/environment.md` | every `RUSTFLOW_*` name that `python/rflow` and `crates/` read outside tests, with meanings from `docs/reference/environment.toml` |
| `reference/feature-status.md` | `docs/reference/features.toml` and the product facts below |

A new native limit, refusal, runtime error code, state or environment
variable fails `check-generated` until its TOML or table describes it, and
so does a described one that the code no longer has. In
`environment.toml`, a variable that is not for users (fault injection, test
fixtures) gets `internal = "REASON"` and stays off the page.

`refusals.tsv` and `recovery-help.txt` are written by flow-cli tests, which
fail when the committed copy is stale:

```sh
RUSTFLOW_WRITE_GENERATED=1 cargo test --locked -p flow-cli --bin flow-local \
  --bin rflow -- refusal_ledger native_recovery_help
```

The command pages capture argparse output with `python3.14`, because the
usage layout differs between Python minor versions. Docstrings are prose:
a paragraph of `>>>` examples renders as a code block, and an unbalanced
backtick is refused.

## Feature status

`docs/reference/features.toml` declares each feature: its area, name, one
sentence, the guide to read, and the facts that prove it (the `rflow`
commands, `rflow.local` names and installed journeys it owns). Nobody
writes a status. `tools/feature_status.py` derives it from the product:
the command tree, the SDK's exports, the journeys the test lanes run, the
earlier implementation's facets and commands, and the open rows of the
refusal table. A command, SDK name or journey that no feature owns, and a
feature that names something gone, fail `check-generated`.

A guide shows the status of the features it covers in a generated region
right under its title:

```md
# Resume a run
<!-- generated: status resume -->
<!-- end generated: status resume -->
```

List one or more feature ids after `status`. `generate` fills the region
with a "Status" note for each feature that is not plainly available, and
leaves it empty otherwise; `check-generated` fails when a region is stale
or names an unknown feature. Write no status words by hand.

## Examples and the docs lane

A page does not type a complete workflow file in Markdown. It includes one
from `examples/` with a snippet line in a fenced block:

````md
```python title="orders.py"
--8<-- "examples/tutorials/first-workflow/orders.py"
```
````

The builder copies only the referenced files and refuses any other snippet
path. The first tutorial's `orders.py` is the one inline exception, and
`tools/tests/test_docs_inline_examples.py` checks it against `examples/`.

`tests/installed/docs_examples.py WHEEL` follows each Learn and Guides page
the way a reader does, against an installed wheel: it writes each titled
block, runs each `sh` block and compares each `Output` block. A comment
before a block, `<!-- lane: skip REASON -->` or `<!-- lane: postgres -->`,
says what the lane must do differently; `--postgres` runs the pages that
need a server. Three tables in that file account for every Learn and
Guides page, and `tools/tests/test_docs_navigation.py` requires each to be
in exactly one:

| Table | Holds |
| --- | --- |
| `PAGES` | the pages this lane runs, with the directory each runs in; pages that share a directory run in order as one walk |
| `OTHER_LANES` | pages another installed journey runs (`guide_examples`, `tutorial_examples`, ...), with its name |
| `UNRUN` | pages whose commands no journey runs from the page, with the reason; it may only shrink |

## Add a page

1. Write the page under the directory of its tab, with the headings of its
   kind, and make its first heading its title.
2. Add `"Title": "dir/page.md"` to `PUBLIC_PAGES` and the path to its
   group in `NAV_SECTIONS`, next to the entries of the same section.
3. For a guide, add its features' status region under the title and its
   page to `features.toml` as the features' `guide`.
4. For a Learn or Guides page, add it to `PAGES` (or `OTHER_LANES`) and
   run the lane against a wheel built from your checkout.
5. Run the build. Link only to published pages; a page outside the list
   cannot be linked from one inside it.

## Checks

```sh
PYTHONPATH=.:tools/tests:python python3.14 -B -m unittest \
  tools.tests.test_docs_navigation tools.tests.test_generated_docs \
  tools.tests.test_docs_inline_examples
"$out/docs-env/bin/python" -B -m unittest tools.docs_site.tests
```

`python3 tools/project.py test-tools` runs the first group too.

## Continuous integration

`.github/workflows/docs.yml` runs on every pull request and every push to
`main`: it installs the docs group, builds the site (generated pages
current, strict, links checked) and runs the docs unit tests. Publishing
to GitHub Pages is a separate job that runs only when a person starts the
workflow by hand (Actions, "Docs", "Run workflow").
