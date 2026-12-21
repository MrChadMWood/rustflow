"""Published pages, the README and the CLI help avoid internal vocabulary.

The CLI help is checked through the generated command pages, which hold it
verbatim; `test_generated_docs` keeps those pages current.
"""

import unittest
from unittest.mock import patch

from tools import public_docs


class PublishedTerms(unittest.TestCase):
    def test_published_text_has_no_internal_terms(self):
        public_docs.check_terms(public_docs.ROOT)

    def test_allowlist_entries_still_match(self):
        texts = {
            page: data.decode()
            for page, data in public_docs.site_sources(public_docs.ROOT).items()
        }
        for page, fragment, reason in public_docs.TERM_ALLOWED_LINES:
            with self.subTest(page=page):
                self.assertTrue(reason)
                self.assertIn(fragment, texts.get(page, ""), "stale allowlist entry")
        for page, reason in public_docs.TERM_EXEMPT_PAGES.items():
            with self.subTest(page=page):
                self.assertTrue(reason)
                self.assertIn(page, texts, "stale exempt page")


class TermMatching(unittest.TestCase):
    def problems(self, line):
        return public_docs.term_problems({"page.md": line})

    def test_prose_terms_are_refused(self):
        for line in (
            "Resume an ordinary DAG.",
            "Ordinary tasks run first.",
            "a legacy facet keeps it",
            "it stays on an old route",
            "the old routes refuse it",
            "see R32-M2-02",
            "removed in migration stage 4",
        ):
            with self.subTest(line=line):
                self.assertTrue(self.problems(line))

    def test_identifiers_are_not_matched(self):
        for line in (
            "flow capture ordinary-poll --plan FILE",
            "  --ordinary-ancestry REVISION TASK ATTEMPT",
            "[notes](internal/ordinary-notes.md)",
            "python3 tests/installed/ordinary_hooks.py",
            "ENGINE_TRIGGER_RULE_ON_OLD_ROUTE",
            "extraordinary results",
        ):
            with self.subTest(line=line):
                self.assertEqual(self.problems(line), [])

    def test_exempt_pages_are_skipped(self):
        with patch.dict(public_docs.TERM_EXEMPT_PAGES, {"status.md": "a reason"}):
            self.assertEqual(public_docs.term_problems({"status.md": "ordinary"}), [])


if __name__ == "__main__":
    unittest.main()
