"""The pages that show the first workflow inline show the tested file.

The first tutorial, the Why RustFlow page and the RustFlow tab of the
comparison write `orders.py` in the page instead of including it. Each copy
must equal `examples/tutorials/first-workflow/`, which the installed tutorial
and guide journeys run; this check needs no wheel.
"""

from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/installed"))

from tutorial_examples import page_files  # noqa: E402

EXAMPLE = ROOT / "examples/tutorials/first-workflow"
PAGES = {
    ("docs/tutorials/first-workflow.md", None): ("orders.csv", "orders.py"),
    ("docs/get-started/why.md", None): ("orders.py",),
    ("docs/compare.md", "RustFlow"): ("orders.py",),
}


class InlineExamples(unittest.TestCase):
    def test_each_page_shows_the_example_files(self):
        for (page, tab), names in PAGES.items():
            files = page_files(ROOT / page, tab)
            with self.subTest(page=page):
                self.assertEqual(sorted(files), sorted(names))
                for name in names:
                    self.assertEqual(
                        files[name], (EXAMPLE / name).read_text(encoding="utf-8"),
                        f"{page} shows a different {name}; change the page and "
                        f"examples/tutorials/first-workflow/{name} together",
                    )

    def test_a_changed_page_is_noticed(self):
        page = ROOT / "docs/get-started/why.md"
        text = page.read_text(encoding="utf-8").replace('db="orders.sqlite"', 'db="other.sqlite"')
        self.assertNotEqual(text, page.read_text(encoding="utf-8"))
        changed = Path(self.enterContext(tempfile.TemporaryDirectory())) / "why.md"
        changed.write_text(text, encoding="utf-8")
        self.assertNotEqual(
            page_files(changed)["orders.py"], (EXAMPLE / "orders.py").read_text(encoding="utf-8"),
        )


if __name__ == "__main__":
    unittest.main()
