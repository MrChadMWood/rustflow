"""Navigation of the public docs site: sections, titles and landing links.

These checks need no site generator, so they run with the plain interpreter
beside `test_docs_terms` and `test_generated_docs`.
"""

import re
import unittest
import unittest.mock

from tools import public_docs


def first_heading(page):
    text = (public_docs.ROOT / "docs" / page).read_text(encoding="utf-8")
    return next(line[2:] for line in text.splitlines() if line.startswith("# "))


class Navigation(unittest.TestCase):
    def test_sections_place_every_public_page_once(self):
        reference = [("Generated", "reference/limits.md")]
        nav = public_docs.site_nav(reference)
        self.assertEqual(
            [entry[0] for entry in nav],
            ["Home", "Learn", "Guides", "Concepts", "Reference", "About"],
        )
        self.assertEqual(nav[0], ("Home", "index.md"))
        self.assertEqual(dict(nav)["Reference"][0], reference[0])

    def test_unplaced_public_page_is_refused(self):
        sections = dict(public_docs.NAV_SECTIONS)
        sections["About"] = sections["About"][1:]
        with unittest.mock.patch.object(public_docs, "NAV_SECTIONS", sections):
            with self.assertRaisesRegex(ValueError, "exactly once"):
                public_docs.site_nav([])

    def test_navigation_title_is_the_page_heading(self):
        for title, page in public_docs.PUBLIC_PAGES.items():
            if page == "index.md":
                continue
            with self.subTest(page=page):
                self.assertEqual(first_heading(page), title)

    def test_landing_links_use_the_page_title(self):
        titles = {page: title for title, page in public_docs.PUBLIC_PAGES.items()}
        landing = (public_docs.ROOT / "docs/index.md").read_text(encoding="utf-8")
        for text, target in re.findall(r"\[([^\]]+)\]\(([^)#]+\.md)\)", landing):
            if target in titles and target != "roadmap.md":
                with self.subTest(target=target):
                    self.assertEqual(text, titles[target])

    def test_guides_open_with_a_plain_paragraph(self):
        # Each guide starts with prose, not a command or a link list, and the
        # opening paragraph stays short.
        for page in public_docs.section_pages("Guides"):
            with self.subTest(page=page):
                text = (public_docs.ROOT / "docs" / page).read_text(encoding="utf-8")
                opening = text.split("\n\n")[1]
                self.assertRegex(opening, r"^[A-Z`]")
                self.assertLessEqual(len(re.findall(r"[.!?](?:\s|$)", opening)), 3)


if __name__ == "__main__":
    unittest.main()
