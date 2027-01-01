"""The project file reference lists exactly the settings the SDK resolves.

`rflow._project` holds the defaults table and the field tables in one
place; `docs/reference/project-file.md` must contain each table as that module
renders it, so a changed default or a new setting fails here until the page
is updated.
"""

import sys
import unittest

from tools import public_docs

sys.path.insert(0, str(public_docs.ROOT / "python"))
from rflow import _project  # noqa: E402

PAGE = public_docs.ROOT / "docs" / "reference" / "project-file.md"


class ProjectFileTables(unittest.TestCase):
    def setUp(self):
        self.text = PAGE.read_text(encoding="utf-8")

    def test_page_holds_every_table_as_rendered(self):
        for rows, heading in (
            (_project.SETTINGS, "Setting"),
            (_project.TARGET_FIELDS, "Field"),
            (_project.DESTINATION_FIELDS, "Field"),
            (_project.IMPORT_FIELDS, "Field"),
            (_project.PROFILE_FIELDS, "Field"),
            (_project.FLOW_FIELDS, "Field"),
            (_project.SCHEDULE_FIELDS, "Field"),
            (_project.TRIGGER_FIELDS, "Field"),
            (_project.BACKFILL_FIELDS, "Field"),
            (_project.RECOVERY_FIELDS, "Field"),
            (_project.LIMIT_FIELDS, "Field"),
            (_project.TASK_FIELDS, "Value"),
            (_project.ORDER_FIELDS, "Value"),
        ):
            with self.subTest(first=rows[0][0]):
                self.assertIn(_project.defaults_table(rows, heading), self.text)

    def test_defaults_section_lists_only_settings(self):
        section = self.text.split("## Defaults", 1)[1].split("\n## ", 1)[0]
        rows = [line for line in section.splitlines() if line.startswith("| `")]
        self.assertEqual(len(rows), len(_project.SETTINGS))

    def test_order_fields_are_the_planners(self):
        from rflow import _order

        fields = [field for field, *_ in _project.ORDER_FIELDS]
        self.assertEqual(fields, [field for field in _order.FIELDS if field != "group"])
        for field, _kind, default, _ in _project.ORDER_FIELDS:
            self.assertEqual(_order.DEFAULTS.get(field, "derived"), default, field)

    def test_settings_paths_are_unique(self):
        paths = [path for path, *_ in _project.SETTINGS]
        self.assertEqual(len(paths), len(set(paths)))


if __name__ == "__main__":
    unittest.main()
