"""Published pages, the README, the CLI help and messages avoid internal vocabulary.

The CLI help is checked through the generated command pages, which hold it
verbatim; `test_generated_docs` keeps those pages current. The messages the
SDK and the `flow` command print are checked in their string literals.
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


class UserMessages(unittest.TestCase):
    def test_messages_have_no_internal_terms(self):
        public_docs.check_literals(public_docs.ROOT)

    def test_literal_allowlist_entries_still_match(self):
        for relative, fragment, reason in public_docs.LITERAL_ALLOWED:
            with self.subTest(file=relative, fragment=fragment):
                self.assertTrue(reason)
                text = (public_docs.ROOT / relative).read_text(encoding="utf-8")
                messages = (
                    public_docs.python_messages
                    if relative.endswith(".py")
                    else public_docs.rust_messages
                )
                self.assertTrue(
                    any(fragment in message for _, message in messages(text)),
                    "stale allowlist entry",
                )

    def test_allowed_cli_names_say_why(self):
        for name, reason in public_docs.ALLOWED_IDENTIFIERS.items():
            with self.subTest(name=name):
                self.assertIn("pending decision", reason)

    def test_rust_messages_skip_comments_panics_and_lint_reasons(self):
        source = """
// an ordinary comment
fn f() -> &'static str {
    let _ = x.expect("ordinary attempt reservation");
    let _ = b"ordinary bytes";
    #[allow(dead_code, reason = "the legacy flow binary")]
    let c = '"';
    "resume the ordinary DAG"
}
#[cfg(test)]
mod tests {
    const NOTE: &str = "an ordinary fixture";
}
"""
        self.assertEqual(
            [message for _, message in public_docs.rust_messages(source)],
            ["resume the ordinary DAG"],
        )

    def test_python_docstrings_are_messages(self):
        source = '"""Run an ordinary task."""\nPHASE = "ordinary"\n'
        self.assertEqual(
            [message for _, message in public_docs.python_messages(source)],
            ["Run an ordinary task.", "ordinary"],
        )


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
            "an ordinary-workflow archive",
            "run flow capture ordinary-check",
            "the r3.2 protocols",
            "see docs/architecture/initial-release.md",
            "an M2 deliverable",
            "the candidate profile",
            "a fixture database",
            "stock SQLite format 94",
            "python3 tests/installed/ordinary_hooks.py",
        ):
            with self.subTest(line=line):
                self.assertTrue(self.problems(line))

    def test_identifiers_are_not_matched(self):
        for line in (
            "flow capture ordinary-poll --plan FILE",
            "  --ordinary-ancestry REVISION TASK ATTEMPT",
            "[notes](internal/ordinary-notes.md)",
            "python3 tools/ordinary_placement_measurement.py",
            "ENGINE_TRIGGER_RULE_ON_OLD_ROUTE",
            "extraordinary results",
        ):
            with self.subTest(line=line):
                self.assertEqual(self.problems(line), [])

    def test_contributor_testing_page_may_name_tests(self):
        page = "development/build-and-test.md"
        for line in (
            "python3 tests/installed/ordinary_hooks.py",
            "the candidate profile on a fixture database, format 94",
        ):
            with self.subTest(line=line):
                self.assertEqual(public_docs.term_problems({page: line}), [])
        self.assertTrue(public_docs.term_problems({page: "the r3.2 protocols"}))

    def test_exempt_pages_are_skipped(self):
        with patch.dict(public_docs.TERM_EXEMPT_PAGES, {"status.md": "a reason"}):
            self.assertEqual(public_docs.term_problems({"status.md": "ordinary"}), [])


if __name__ == "__main__":
    unittest.main()
