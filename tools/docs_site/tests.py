"""Run Site with the docs group and Memory with the optional memory group."""

import ast
from functools import partial
from html import unescape
from http.server import HTTPServer, SimpleHTTPRequestHandler
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
import unittest.mock
from urllib.error import HTTPError
from urllib.request import urlopen

from tools import public_docs

PRIVATE = b"rustflowprivatemarker"
PUBLIC = b"rustflowpublicmarker"
PRIVATE_PATHS = (
    "todo.md",
    "docs/baseline/original.md",
    "docs/decisions/history/cut.md",
    "docs/history/pre-r3.2/cut.md",
    "docs/architecture/r3.2/historical-review/cut.md",
    "docs/runbooks/local-candidate-quickstart.md",
    "docs/formats/execution-policy.md",
    "docs/packaging-evidence/check.md",
    "qualification/result.md",
    "worktrees/other/docs/index.md",
    ".restructure-phase/notes.md",
    "previous-site/index.html",
)


class Fixture(unittest.TestCase):
    def setUp(self):
        public_docs.OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
        temporary = TemporaryDirectory(dir=public_docs.OUTPUT_ROOT, prefix="tests-")
        self.addCleanup(temporary.cleanup)
        self.tmp = Path(temporary.name)
        self.root = self.tmp / "product"
        self.adr = self.root / "docs/adr/native-acceptance.md"
        self.engine = self.root / "docs/architecture/engine.md"
        self.root.mkdir()
        shutil.copyfile(public_docs.ROOT / "README.md", self.root / "README.md")
        for relative in (
            *public_docs.PUBLIC_PAGES.values(),
            *public_docs.PUBLIC_ASSETS,
            *public_docs.committed_generated(public_docs.ROOT),
            public_docs.REFUSALS.removeprefix("docs/"),
            public_docs.RUNTIME_ERRORS.removeprefix("docs/"),
            *(path.removeprefix("docs/") for path in public_docs.NATIVE_HELP.values()),
        ):
            file = self.root / "docs" / relative
            file.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(public_docs.ROOT / file.relative_to(self.root), file)
        self.adr.write_bytes(
            b"---\ntitle: Acceptance with frontmatter\n---\n\n"
            + self.adr.read_bytes()
            + b"\n"
            + PUBLIC
            + b"\n"
        )
        for relative in PRIVATE_PATHS:
            file = self.root / relative
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(PRIVATE)

    def run_dir(self, name):
        run = self.tmp / name
        run.mkdir()
        return run


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *_args):
        pass


class SourceReferences(Fixture):
    def test_design_authority_and_status_pages_stay_internal(self):
        # The adopted scope, the r3.2 design packet and delivery bookkeeping are
        # contributor sources, not published pages; the roadmap replaces them.
        for relative in (
            "architecture/initial-release.md",
            "reference/current-implementation.md",
            "reference/acceptance-overview.md",
            "architecture/r3.2/WORKER-PLACEMENT.md",
        ):
            file = self.root / "docs" / relative
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("# Internal contract\n")
        sources = public_docs.public_sources(self.root)
        self.assertIn("roadmap.md", set(sources))
        for relative in (
            "architecture/initial-release.md",
            "reference/current-implementation.md",
            "reference/acceptance-overview.md",
            "architecture/r3.2/WORKER-PLACEMENT.md",
            "runbooks/local-candidate-quickstart.md",
        ):
            self.assertNotIn(relative, set(sources))
        self.assertFalse(any(PRIVATE in data for data in sources.values()))

    def test_nested_private_markdown_asset_refuses_before_index(self):
        self.engine.write_bytes(
            self.engine.read_bytes() + b"\n![private](../../qualification/result.md)\n"
        )
        run = self.run_dir("private-asset")
        with self.assertRaisesRegex(ValueError, "reference outside public sources"):
            public_docs.build_memory(self.root, run)
        self.assertEqual(list(run.iterdir()), [])


class SiteFixture(Fixture):
    def setUp(self):
        super().setUp()
        shutil.copytree(
            public_docs.ROOT / "python/rflow", self.root / "python/rflow"
        )
        (self.root / "tools").mkdir()
        shutil.copytree(
            public_docs.ROOT / "tools/docs_site", self.root / "tools/docs_site"
        )
        shutil.copytree(public_docs.ROOT / "examples", self.root / "examples")
        # The runtime error page checks its codes against these sources.
        for relative in ("crates/flow-cli/src", public_docs.ENGINE_SOURCES):
            shutil.copytree(public_docs.ROOT / relative, self.root / relative)
        # The interpreter-matrix regions list the journeys' GATE_LANES.
        (self.root / "tests/installed").mkdir(parents=True)
        for journey in (public_docs.ROOT / "tests/installed").glob("*.py"):
            shutil.copyfile(journey, self.root / "tests/installed" / journey.name)
        for relative in public_docs.runtime_error_sources(public_docs.ROOT):
            (self.root / relative).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(public_docs.ROOT / relative, self.root / relative)


class Site(SiteFixture):
    def test_strict_build_api_search_and_preview_scope(self):
        canonical_before = public_docs.public_sources(self.root)
        site = public_docs.build_site(self.root, self.run_dir("render"))
        for relative in canonical_before:
            page = Path(relative)
            rendered = (
                page.with_name("index.html")
                if page.name == "README.md"
                else page.with_suffix(".html")
            )
            self.assertTrue((site / rendered).is_file(), relative)
        home = (site / "index.html").read_text()
        self.assertIn("roadmap.html", home)
        self.assertFalse((site / "architecture/r3.2").exists())
        self.assertFalse((site / "architecture/initial-release.html").exists())

        self.assertFalse((site / "python-api.html").exists())
        text = (site / "reference/python-sdk.html").read_text()
        declared = subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                "import rflow.local as m; print(m.__all__)",
            ],
            cwd=public_docs.ROOT / "python",
            capture_output=True,
            text=True,
            check=True,
        )
        headings = re.findall(r"<h3[^>]*>(\w+)", text)
        exported = ast.literal_eval(declared.stdout)
        self.assertEqual(
            headings[: len(exported)], sorted(exported, key=headings.index)
        )
        self.assertEqual(set(exported) - set(headings), set())
        self.assertIn("resource", headings)
        self.assertIn("<table>", text)
        self.assertNotIn("compile_definition", text)
        cli = (site / "reference/cli/run.html").read_text()
        self.assertIn("usage: rflow run", unescape(cli))
        rerun = unescape((site / "reference/cli/rerun.html").read_text())
        self.assertIn('id="rflow-rerun-parent"', rerun)
        self.assertIn("usage: rflow rerun SOURCE --parent RUN", rerun)
        self.assertNotIn("usage: usage:", rerun)
        index = (site / "reference/cli/index.html").read_text()
        for page in ("run.html", "deploy.html", "recovery.html", "restore.html"):
            self.assertIn(f'href="{page}"', index)
        diagnostics = (site / "reference/diagnostics.html").read_text()
        self.assertIn('id="PLAN_TOO_LARGE"', diagnostics)
        self.assertIn("What to do", diagnostics)
        for page in ("reference/limits.html", "reference/diagnostics.html"):
            self.assertTrue((site / page).is_file(), page)
        runtime = (site / "reference/runtime-errors.html").read_text()
        for anchor in ("STORE_BUSY", "STATIC_CHECK_DEADLINE", "STATIC_CHECK_LIMIT_INVALID"):
            self.assertIn(f'id="{anchor}"', runtime)
        self.assertIn('href="runtime-errors.html"', diagnostics)
        tutorial = unescape(
            re.sub(r"<[^>]+>", "", (site / "tutorials/first-workflow.html").read_text())
        )
        self.assertIn("def paid_total(orders):", tutorial)
        self.assertNotIn("--8<--", tutorial)
        nav = (site / "index.html").read_text()
        self.assertIn("reference/cli/index.html", nav)
        self.assertEqual(canonical_before, public_docs.public_sources(self.root))
        for file in site.rglob("*"):
            if file.is_file():
                self.assertNotIn(PRIVATE, file.read_bytes(), file)
        self.assertIn(PUBLIC, (site / "search.json").read_bytes())
        with HTTPServer(
            ("127.0.0.1", 0), partial(QuietHandler, directory=site)
        ) as server:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                url = f"http://127.0.0.1:{server.server_port}"
                with urlopen(f"{url}/adr/native-acceptance.html", timeout=5) as page:
                    self.assertIn(PUBLIC, page.read())
                for path in (*PRIVATE_PATHS, "pages/index.md", "zensical.toml"):
                    with self.subTest(path=path), self.assertRaises(HTTPError) as error:
                        urlopen(f"{url}/{path}", timeout=5)
                    self.assertEqual(error.exception.code, 404)
            finally:
                server.shutdown()
                thread.join()

    def test_nested_markdown_link_fails_strict_build(self):
        # The landing page links the ADR, which links the engine. Introduce the
        # prohibited link there, not on the landing page itself.
        with self.engine.open("ab") as file:
            file.write(b"\n[Private](../../qualification/result.md)\n")
        run = self.run_dir("strict-refusal")
        with self.assertRaisesRegex(ValueError, "reference outside public sources"):
            public_docs.build_site(self.root, run)
        self.assertFalse((run / "public-site").exists())

    def test_unresolved_reference_fails_strict_build(self):
        roadmap = self.root / "docs/roadmap.md"
        with roadmap.open("ab") as file:
            file.write(b"\nMissing reference: [S01]\n")
        run = self.run_dir("strict-unresolved")
        with self.assertRaises(subprocess.CalledProcessError):
            public_docs.build_site(self.root, run)
        self.assertFalse((run / "public-site").exists())

    def test_internal_vocabulary_fails_build(self):
        roadmap = self.root / "docs/roadmap.md"
        with roadmap.open("ab") as file:
            file.write(b"\nResume an ordinary DAG.\n")
        run = self.run_dir("terms-refusal")
        with self.assertRaisesRegex(ValueError, "roadmap.md:.*'ordinary'"):
            public_docs.build_site(self.root, run)
        self.assertFalse((run / "public-site").exists())

    def test_rendered_html_missing_anchor_and_private_link_fail(self):
        run = self.run_dir("rendered-refusal")
        site = public_docs.build_site(self.root, run)
        rendered = site / "architecture/engine.html"
        with rendered.open("a") as file:
            file.write(
                '<a href="../adr/native-acceptance.html#nonexistent">bad anchor</a>'
            )
            file.write('<a href="../../qualification/result.md">private</a>')
        with self.assertRaises(ValueError) as error:
            public_docs.check_site(site)
        self.assertIn("architecture/engine.html:", str(error.exception))
        self.assertIn("#nonexistent", str(error.exception))
        self.assertIn("qualification/result.md", str(error.exception))


class Generated(SiteFixture):
    def test_sdk_reference_does_not_execute_the_module(self):
        module = self.root / public_docs.SDK_MODULE
        module.write_bytes(
            module.read_bytes() + b"\nraise RuntimeError('must not execute')\n"
        )
        text = public_docs.sdk_reference(self.root)
        self.assertIn("### task\n", text)
        self.assertNotIn("must not execute", text)

    def test_committed_pages_are_current(self):
        public_docs.check_generated(public_docs.ROOT)

    def test_stale_page_refuses_the_build(self):
        refusals = self.root / public_docs.REFUSALS
        with refusals.open("a") as file:
            file.write("NEW_REFUSAL\twire\tstage 9\tan added refusal\tremove it\n")
        run = self.run_dir("stale")
        with self.assertRaisesRegex(ValueError, "docs/reference/diagnostics.md"):
            public_docs.build_site(self.root, run)
        self.assertEqual(list(run.iterdir()), [])
        public_docs.write_generated(self.root)
        self.assertIn(
            "NEW_REFUSAL", (self.root / "docs/reference/diagnostics.md").read_text()
        )
        public_docs.check_generated(self.root)

    def test_undocumented_limit_refused(self):
        module = self.root / public_docs.SDK_MODULE
        module.write_text(
            module.read_text().replace(
                "_LIMITS = {\n", '_LIMITS = {\n    "new_bound": 1,\n', 1
            )
        )
        with self.assertRaisesRegex(ValueError, "new_bound"):
            public_docs.limits_reference(self.root)

    def test_snippets_only_from_examples(self):
        tutorial = self.root / "docs/tutorials/first-workflow.md"
        with tutorial.open("a") as file:
            file.write('\n```text\n--8<-- "todo.md"\n```\n')
        with self.assertRaisesRegex(ValueError, "snippets come only from examples/"):
            public_docs.build_site(self.root, self.run_dir("snippet"))


class Memory(Fixture):
    def search(self, run, query):
        code = (
            "from pathlib import Path; import sys; "
            "from tools.public_docs import search_memory; "
            "search_memory(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])"
        )
        result = subprocess.run(
            [sys.executable, "-B", "-c", code, self.root, run, query],
            cwd=public_docs.ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        return json.loads(result.stdout)["results"]

    def test_missing_stale_rebuild_and_isolated_full_text_search(self):
        canonical_before = public_docs.public_sources(self.root)
        before = self.adr.read_bytes()
        run = self.run_dir("memory")
        with self.assertRaisesRegex(ValueError, "missing Basic Memory index"):
            public_docs.search_memory(self.root, run, PUBLIC.decode())
        # Complete local fallback before an index exists.
        fallback = subprocess.run(
            ["rg", "-l", PUBLIC.decode(), "docs/adr", "docs/architecture"],
            cwd=self.root,
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(fallback.stdout.strip(), "docs/adr/native-acceptance.md")
        public_docs.build_memory(self.root, run)
        hits = self.search(run, PUBLIC.decode())
        self.assertEqual(
            [hit["file_path"] for hit in hits], ["docs/adr/native-acceptance.md"]
        )
        self.assertIn(
            "Canonical source: `docs/adr/native-acceptance.md`", hits[0]["content"]
        )
        hashes = json.loads((run / "sources.json").read_text())
        self.assertEqual(hashes, public_docs.source_hashes(canonical_before))
        self.assertEqual(
            set(hashes),
            {
                str(file.relative_to(run / "corpus"))
                for file in (run / "corpus").rglob("*.md")
            },
        )
        self.assertIn(hashes["docs/adr/native-acceptance.md"], hits[0]["content"])
        self.assertEqual(self.search(run, PRIVATE.decode()), [])
        self.assertEqual(public_docs.public_sources(self.root), canonical_before)

        after = before.replace(PUBLIC, b"rustflowlatestmarker")
        self.adr.write_bytes(after)
        with self.assertRaisesRegex(ValueError, "stale Basic Memory index"):
            public_docs.search_memory(self.root, run, PUBLIC.decode())
        refreshed = public_docs.build_memory(self.root, self.run_dir("refreshed"))
        self.assertEqual(self.search(refreshed, PUBLIC.decode()), [])
        self.assertEqual(len(self.search(refreshed, "rustflowlatestmarker")), 1)
        self.assertEqual(self.adr.read_bytes(), after)


class Boundaries(Fixture):
    def test_canonical_source_symlink_refused(self):
        self.adr.unlink()
        self.adr.symlink_to(self.root / "todo.md")
        with self.assertRaisesRegex(ValueError, "expected regular canonical source"):
            public_docs.public_sources(self.root)

    def test_outer_path_and_symlink_escape_refused(self):
        self.assertEqual(public_docs.output_path(self.tmp), self.tmp)
        with self.assertRaisesRegex(
            ValueError, "paths must be outside the product checkout"
        ):
            public_docs.output_path(public_docs.ROOT / "docs")
        outside = public_docs.OUTPUT_ROOT.parent
        with self.assertRaisesRegex(ValueError, "paths must be under"):
            public_docs.output_path(outside)
        escape = self.tmp / "escape"
        escape.symlink_to(outside, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "paths must be under"):
            public_docs.output_path(escape / "site")


class GeneratedCommandPages(SiteFixture):
    def test_leftover_command_page_is_stale_and_generate_removes_it(self):
        leftover = self.root / "docs/reference/cli/retired.md"
        leftover.write_text("# flow retired\n")
        with self.assertRaisesRegex(ValueError, "docs/reference/cli/retired.md"):
            public_docs.check_generated(self.root)
        public_docs.write_generated(self.root)
        self.assertFalse(leftover.exists())
        public_docs.check_generated(self.root)
