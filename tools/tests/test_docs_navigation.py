"""Navigation of the public docs site: sections, titles and landing links.

These checks need no site generator, so they run with the plain interpreter
beside `test_docs_terms` and `test_generated_docs`.
"""

import re
import sys
import unittest
import unittest.mock

from tools import public_docs


def first_heading(page):
    text = (public_docs.ROOT / "docs" / page).read_text(encoding="utf-8")
    return next(line[2:] for line in text.splitlines() if line.startswith("# "))


class Navigation(unittest.TestCase):
    def reference(self):
        return {page: (title, page) for title, (page, _) in public_docs.GENERATED_PAGES.items()}

    def test_sections_place_every_public_page_once(self):
        nav = public_docs.site_nav(self.reference())
        self.assertEqual(
            [entry[0] for entry in nav],
            ["Home", "Learn", "Guides", "Concepts", "Reference", "About"],
        )
        self.assertEqual(nav[0], ("Home", "index.md"))
        self.assertEqual(dict(nav)["Reference"][0], ("Command line", "reference/cli"))

    def test_unplaced_public_page_is_refused(self):
        sections = dict(public_docs.NAV_SECTIONS)
        sections["About"] = sections["About"][1:]
        with unittest.mock.patch.object(public_docs, "NAV_SECTIONS", sections):
            with self.assertRaisesRegex(ValueError, "exactly once"):
                public_docs.site_nav(self.reference())

    def test_unplaced_generated_page_is_refused(self):
        sections = dict(public_docs.NAV_SECTIONS)
        sections["Reference"] = [entry for entry in sections["Reference"]
                                 if entry != "reference/feature-status.md"]
        with unittest.mock.patch.object(public_docs, "NAV_SECTIONS", sections):
            with self.assertRaisesRegex(ValueError, "exactly once"):
                public_docs.site_nav(self.reference())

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
            if target in titles:
                with self.subTest(target=target):
                    self.assertEqual(text, titles[target])

    def test_guides_open_with_a_plain_paragraph(self):
        # Each guide starts with prose, not a command or a link list, and the
        # opening paragraph stays short.
        for page in public_docs.section_pages("Guides"):
            with self.subTest(page=page):
                text = (public_docs.ROOT / "docs" / page).read_text(encoding="utf-8")
                # A generated status region under the title is not the opening.
                text = re.sub(r"<!-- generated: (status[^>]*) -->\n.*?"
                              r"<!-- end generated: \1 -->\n", "", text, flags=re.DOTALL)
                opening = text.split("\n\n")[1]
                self.assertRegex(opening, r"^[A-Z`]")
                self.assertLessEqual(len(re.findall(r"[.!?](?:\s|$)", opening)), 3)


if __name__ == "__main__":
    unittest.main()


class TestedExamples(unittest.TestCase):
    """Every Learn and Guides page is run by an installed journey, or says why not."""

    # The pages written before the docs lane read pages. The list only shrinks.
    UNRUN = {
        "learn/install.md", "learn/tutorial/index.md", "guides/author/tasks.md",
        "guides/author/values.md", "guides/author/yaml.md", "guides/data/partitions.md",
        "guides/data/consumers.md",
        "guides/automate/projects.md", "guides/automate/schedules.md",
        "guides/deploy/shared-deployment.md", "guides/deploy/retention.md",
    }

    def lane(self):
        installed = str(public_docs.ROOT / "tests/installed")
        sys.path.insert(0, installed)
        try:
            import docs_examples
        finally:
            sys.path.remove(installed)
        return docs_examples

    def test_each_page_is_in_exactly_one_table(self):
        lane = self.lane()
        tables = [set(lane.PAGES) - {"index.md"}, set(lane.OTHER_LANES), set(lane.UNRUN)]
        pages = public_docs.section_pages("Learn") + public_docs.section_pages("Guides")
        for page in pages:
            with self.subTest(page=page):
                self.assertEqual(sum(page in table for table in tables), 1)
        self.assertEqual(set().union(*tables) - set(pages), set())

    def test_other_journeys_read_their_pages(self):
        lane = self.lane()
        for page, journey in lane.OTHER_LANES.items():
            with self.subTest(page=page):
                source = (public_docs.ROOT / "tests/installed" / f"{journey}.py").read_text(
                    encoding="utf-8")
                self.assertTrue(page in source or page.split("/", 1)[1] in source)

    def test_no_new_page_goes_unrun(self):
        self.assertLessEqual(set(self.lane().UNRUN), self.UNRUN)
