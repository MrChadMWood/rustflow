"""The committed reference pages match their sources.

`tools/public_docs.py` uses only the standard library, so this runs without
the docs environment. The CLI pages need `python3.14` on PATH (see
`python3 tools/project.py doctor`).
"""

import ast
import tempfile
import unittest
from pathlib import Path

from tools import public_docs


class GeneratedReference(unittest.TestCase):
    def test_committed_reference_pages_are_current(self):
        public_docs.check_generated(public_docs.ROOT)


class GeneratedRegions(unittest.TestCase):
    def test_declared_lanes_fill_their_interpreter_matrix_region(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "tests/installed").mkdir(parents=True)
            (root / "docs/development").mkdir(parents=True)
            (root / "tests/installed/zeta.py").write_text(
                'GATE_LANES = {"family": "zeta family", "interpreters": "3.14", '
                '"summary": "it proves zeta.", "lanes": {"zeta": (), "postgres-zeta": ("--postgres",)}}\n')
            (root / "tests/installed/alpha.py").write_text(
                'GATE_LANES = {"family": "alpha family", "interpreters": "3.14", '
                '"summary": "it proves alpha.", "lanes": {"alpha": ()}}\n')
            page = root / "docs/development/build-and-test.md"
            page.write_text(
                "Intro.\n\n- hand: kept.\n<!-- generated: declared-lanes-release -->\n"
                "- stale: gone.\n<!-- end generated: declared-lanes-release -->\n\n"
                "<!-- generated: declared-lanes-3.14 -->\n<!-- end generated: declared-lanes-3.14 -->\nEnd.\n")
            ((name, current, rebuilt),) = public_docs.generated_regions(root)
            self.assertEqual(name, "development/build-and-test.md")
            self.assertEqual(current, page.read_text())
            self.assertEqual(rebuilt, (
                "Intro.\n\n- hand: kept.\n<!-- generated: declared-lanes-release -->\n"
                "<!-- end generated: declared-lanes-release -->\n\n"
                "<!-- generated: declared-lanes-3.14 -->\n"
                "- alpha family: it proves alpha. `alpha`.\n"
                "- zeta family: it proves zeta. `zeta`, `postgres-zeta`.\n"
                "<!-- end generated: declared-lanes-3.14 -->\nEnd.\n"))
            page.write_text("No regions.\n")
            with self.assertRaisesRegex(ValueError, "needs one"):
                public_docs.generated_regions(root)


class DocstringMarkdown(unittest.TestCase):
    def test_literal_wrapped_across_lines_renders_as_one_code_span(self):
        text = "Return ``{\"version\": 1,\n    \"scope\": \"run\"}`` now."
        self.assertEqual(
            public_docs.docstring_markdown(text),
            'Return `{"version": 1, "scope": "run"}` now.\n',
        )

    def test_unbalanced_backtick_is_refused(self):
        with self.assertRaisesRegex(ValueError, "unbalanced backtick"):
            public_docs.docstring_markdown("A ``literal that never closes.")

    def test_markup_is_escaped_in_prose_only(self):
        self.assertEqual(
            public_docs.docstring_markdown("a <b> *c* and `<d>`"),
            "a \\<b\\> \\*c\\* and `<d>`\n",
        )

    def test_examples_and_indented_blocks_are_verbatim_code(self):
        text = (
            "Example:\n\n>>> plan('a<b>.py')\n{'tasks': []}\n\n"
            "Shape:\n\n    {\"a\": <value>}\n"
        )
        rendered = public_docs.docstring_markdown(text)
        self.assertIn("```pycon\n>>> plan('a<b>.py')\n{'tasks': []}\n```", rendered)
        self.assertIn('```text\n{"a": <value>}\n```', rendered)

    def test_private_sentinel_default_renders_as_ellipsis(self):
        node = ast.parse("def f(a, *, b=_OMITTED, c=None): pass").body[0]
        self.assertEqual(public_docs.signature(node), "def f(a, *, b=..., c=None)")


if __name__ == "__main__":
    unittest.main()
