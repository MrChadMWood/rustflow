"""The rendered-site link check works for a site served under a sub-path."""

import json
import tempfile
import unittest
from pathlib import Path

from tools import public_docs

SITE_URL = "https://example.org/rustflow/"


class SubPathLinks(unittest.TestCase):
    def check(self, *links):
        with tempfile.TemporaryDirectory() as directory:
            site = Path(directory)
            (site / "search.json").write_text(json.dumps({"items": []}))
            (site / "guide.html").write_text('<h1 id="top">Guide</h1>')
            body = "".join(f'<a href="{link}">x</a>' for link in links)
            (site / "404.html").write_text(body)
            public_docs.check_site(site, SITE_URL)

    def test_links_under_the_sub_path_resolve(self):
        self.check(
            "/rustflow/guide.html#top",
            "https://example.org/rustflow/guide.html",
            "guide.html",
            "https://github.com/MrChadMWood/rustflow",
        )

    def test_root_absolute_links_outside_the_sub_path_fail(self):
        for link in ("/guide.html", "https://example.org/guide.html"):
            with self.subTest(link=link):
                with self.assertRaisesRegex(ValueError, "missing target"):
                    self.check(link)

    def test_missing_page_under_the_sub_path_fails(self):
        with self.assertRaisesRegex(ValueError, "missing target"):
            self.check("/rustflow/missing.html")

    def test_configured_site_url_is_a_sub_path(self):
        import tomllib

        config = tomllib.loads(
            (public_docs.ROOT / "tools/docs_site/zensical.toml").read_text()
        )["project"]
        self.assertTrue(config["site_url"].endswith("/"))
        self.assertTrue(config["repo_url"].startswith("https://github.com/"))


if __name__ == "__main__":
    unittest.main()
