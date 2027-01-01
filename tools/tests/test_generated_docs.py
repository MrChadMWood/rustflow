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
from tools.public_docs import feature_status


class GeneratedReference(unittest.TestCase):
    def test_committed_reference_pages_are_current(self):
        public_docs.check_generated(public_docs.ROOT)


class HiddenCommands(unittest.TestCase):
    """Old command forms with a qualified engine equivalent still run but are
    listed neither by `rflow --help` nor in the command reference."""

    def test_hidden_commands_parse_and_are_not_listed(self):
        import contextlib
        import io
        import sys

        sys.path.insert(0, str(public_docs.ROOT / "python"))
        try:
            from rflow import _local_cli
        finally:
            sys.path.pop(0)
        hidden = _local_cli.HIDDEN
        self.assertTrue({"schedule", "backfill", "provision-postgres", "restore-postgres",
                         "recovery-status", "recovery-deactivate"} <= hidden)
        parser = _local_cli.build_parser()
        listed = parser.format_help().split()
        for name in hidden:
            with self.subTest(name=name):
                self.assertNotIn(name, listed)
                out = io.StringIO()
                with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as exit:
                    parser.parse_args([name, "--help"])
                self.assertEqual(exit.exception.code, 0)
                self.assertIn(f"usage: rflow {name}", out.getvalue())
                self.assertFalse((public_docs.ROOT / "docs" / "reference" / "cli"
                                  / f"{name}.md").exists())
        index = (public_docs.ROOT / "docs" / "reference" / "cli" / "index.md").read_text()
        for name in hidden:
            self.assertNotIn(f"`rflow {name}`", index)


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
            engine = root / public_docs.LEGACY_FACETS_SOURCE
            engine.parent.mkdir(parents=True)
            engine.write_text(
                'fn facet(name: &str) {}\npub fn legacy_facets(plan: &Plan) -> Vec<Facet> {\n'
                '    [(a, facet("budgets", 5)), (b, facet(\n        "once"))]\n}\n'
                'fn other() { facet("elsewhere") }\n')
            agents = root / "AGENTS.md"
            agents.write_text(
                "Facets:\n<!-- generated: legacy-facets -->\nstale\n"
                "<!-- end generated: legacy-facets -->\nMore.\n")
            ((name, current, rebuilt), (facets, _, listed)) = public_docs.generated_regions(root)
            self.assertEqual(facets, "AGENTS.md")
            self.assertEqual(listed, (
                "Facets:\n<!-- generated: legacy-facets -->\n`budgets` and `once`.\n"
                "<!-- end generated: legacy-facets -->\nMore.\n"))
            self.assertEqual(name, "docs/development/build-and-test.md")
            self.assertEqual(current, page.read_text())
            self.assertEqual(rebuilt, (
                "Intro.\n\n- hand: kept.\n<!-- generated: declared-lanes-release -->\n"
                "<!-- end generated: declared-lanes-release -->\n\n"
                "<!-- generated: declared-lanes-3.14 -->\n"
                "- alpha family: it proves alpha. `alpha`.\n"
                "- zeta family: it proves zeta. `zeta`, `postgres-zeta`.\n"
                "<!-- end generated: declared-lanes-3.14 -->\nEnd.\n"))
            engine.write_text('pub fn legacy_facets(plan: &Plan) -> Vec<Facet> {\n    Vec::new()\n}\n'
                              'fn other() { facet("elsewhere") }\n')
            self.assertEqual(public_docs.legacy_facets_region(root),
                             "none: no plan facet takes the older route.\n")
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


class RuntimeErrors(unittest.TestCase):
    """The runtime error page is checked against the codes in the sources."""

    SOURCES = {
        "python/rflow/thing.py": (
            'def f(path):\n'
            '    raise ValueError(f"AUTO_CRON: {path} has five fields")\n'
            '    print(f"rflow: SENSOR_GONE: no sensor", file=None)\n'
            '    raise ValueError(f"{path}: AFTER_PREFIX: kept")\n'
            '    raise ValueError("PLAN_RULE: in the ledger")\n'
            '    raise ValueError("usage:\\n  1  NOT_A_CODE: indented, not a prefix")\n'
        ),
        "crates/flow-cli/src/bin/local_preview/deploy.rs": (
            'const LOCAL: &str = "LOCAL_CONST";\n'
            'fn refused(code: &str, message: &str) -> Error { todo!() }\n'
            'fn a() { refused("DEPLOY_GONE", "no deployment"); }\n'
            'fn b() { refused(flow_engine::LIMIT_GONE, "no limit"); }\n'
            'fn c() { refused(LOCAL, "local"); }\n'
            'fn d() -> String { "STORE_LOCKED: another writer holds the lock".into() }\n'
            '#[cfg(test)]\nmod tests {\n'
            '    fn t() { refused("TEST_ONLY", "in a test"); }\n}\n'
        ),
        "crates/flow-cli/src/bin/local_preview/restore.rs": (
            'fn refused(code: &str, message: &str) -> Error {\n'
            '    Error(format!("RESTORE_{code}: {message}; nothing was written"))\n}\n'
            'fn a() { refused("SLOT", "no slot"); }\n'
        ),
        "crates/flow-cli/src/tests/fixture.rs": '"FIXTURE_ONLY: not shipped"\n',
        "crates/flow-engine/src/limits.rs": (
            '/// No such limit.\npub const LIMIT_GONE: &str = "LIMIT_GONE";\n'
            'const OTHER_NAME: &str = "VALUE_DIFFERS";\n'
        ),
        "crates/flow-engine/src/conformance/cases.rs": 'pub const CASE_ONLY: &str = "CASE_ONLY";\n',
        "crates/flow-core/src/table.rs": 'match x { A => "TABLE_CODE" }\n',
    }
    FOUND = [
        "AFTER_PREFIX", "AUTO_CRON", "DEPLOY_GONE", "LIMIT_GONE", "LOCAL_CONST",
        "RESTORE_SLOT", "SENSOR_GONE", "STORE_LOCKED",
    ]

    def root(self, directory, codes=None, extra=""):
        root = Path(directory)
        for relative, text in self.SOURCES.items():
            (root / relative).parent.mkdir(parents=True, exist_ok=True)
            (root / relative).write_text(text)
        (root / "docs/reference").mkdir(parents=True)
        (root / public_docs.REFUSALS).write_text(
            "# ledger\ncode\tphase\tlifted_when\tmessage\thint\n"
            "PLAN_RULE\twire\tthe engine runs it\ta plan rule\tremove it\n"
        )
        entries = "".join(
            f'[codes.{code}]\nsection = "{"late" if code == "STORE_LOCKED" else "early"}"\n'
            f'when = "{code} happens."\nnext = "Fix `{code}`."\n'
            for code in (self.FOUND if codes is None else codes)
        )
        (root / public_docs.RUNTIME_ERRORS).write_text(
            '[sections.early]\ntitle = "Early"\nintro = "Before *anything* runs."\n'
            '[sections.late]\ntitle = "Late"\n' + entries + extra
        )
        return root

    def test_scan_finds_coded_messages_helpers_and_engine_constants(self):
        with tempfile.TemporaryDirectory() as directory:
            sites = public_docs.runtime_error_sites(self.root(directory))
        self.assertEqual(sorted(sites), self.FOUND)
        self.assertEqual(sites["DEPLOY_GONE"],
                         ["crates/flow-cli/src/bin/local_preview/deploy.rs:3"])
        self.assertEqual(sites["LIMIT_GONE"], [
            "crates/flow-engine/src/limits.rs:2",
            "crates/flow-cli/src/bin/local_preview/deploy.rs:4",
        ])

    def test_page_renders_sections_in_order_and_codes_sorted(self):
        with tempfile.TemporaryDirectory() as directory:
            text = public_docs.runtime_errors_reference(self.root(directory))
        self.assertTrue(text.startswith("# Runtime errors\n"))
        self.assertLess(text.index("## Early\n"), text.index("## Late\n"))
        self.assertIn("Before \\*anything\\* runs.\n", text)
        self.assertLess(text.index('id="AFTER_PREFIX"'), text.index('id="SENSOR_GONE"'))
        self.assertLess(text.index("## Late\n"), text.index('id="STORE_LOCKED"'))
        self.assertIn(
            '| <code id="RESTORE_SLOT">RESTORE_<wbr>SLOT</code> | RESTORE_SLOT happens. '
            "| Fix `RESTORE_SLOT`. |\n",
            text,
        )

    def test_new_code_without_description_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = self.root(directory, codes=self.FOUND[1:])
            with self.assertRaisesRegex(ValueError, "describe the new runtime error codes.*AFTER_PREFIX"):
                public_docs.runtime_errors_reference(root)

    def test_described_code_no_longer_printed_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            root = self.root(directory, codes=[*self.FOUND, "RETIRED_CODE"])
            with self.assertRaisesRegex(ValueError, "no message prints RETIRED_CODE"):
                public_docs.runtime_errors_reference(root)

    def test_source_entry_must_still_define_its_code(self):
        entry = ('[codes.TABLE_CODE]\nsection = "late"\nwhen = "A table."\n'
                 'next = "Read it."\nsource = "crates/flow-core/src/table.rs"\n')
        with tempfile.TemporaryDirectory() as directory:
            root = self.root(directory, extra=entry)
            self.assertIn('id="TABLE_CODE"', public_docs.runtime_errors_reference(root))
            (root / "crates/flow-core/src/table.rs").write_text("match x {}\n")
            with self.assertRaisesRegex(ValueError, "no longer defines TABLE_CODE"):
                public_docs.runtime_errors_reference(root)

    def test_plan_refusal_is_not_a_runtime_error(self):
        entry = '[codes.PLAN_RULE]\nsection = "late"\nwhen = "A rule."\nnext = "Fix it."\n'
        with tempfile.TemporaryDirectory() as directory:
            root = self.root(directory, extra=entry)
            with self.assertRaisesRegex(ValueError, "PLAN_RULE is a plan refusal"):
                public_docs.runtime_errors_reference(root)

    def test_entry_without_what_to_do_is_refused(self):
        entry = '[codes.EXTRA_CODE]\nsection = "late"\nwhen = "Something."\n'
        with tempfile.TemporaryDirectory() as directory:
            root = self.root(directory, extra=entry)
            with self.assertRaisesRegex(ValueError, "EXTRA_CODE needs section, when and next"):
                public_docs.runtime_errors_reference(root)

    def test_every_shipped_code_is_described(self):
        sections, rows = public_docs.runtime_errors(public_docs.ROOT)
        described = {code for found in rows.values() for code, _ in found}
        self.assertLessEqual(set(public_docs.runtime_error_sites(public_docs.ROOT)), described)
        for code in ("STORE_BUSY", "STATIC_CHECK_DEADLINE", "STATIC_CHECK_LIMIT_INVALID"):
            self.assertIn(code, described)


class MessageLiterals(unittest.TestCase):
    """The runtime error reference reads codes from the messages users see."""

    def test_rust_messages_skip_comments_panics_and_lint_reasons(self):
        source = """
// a comment
fn f() -> &'static str {
    let _ = x.expect("attempt reservation");
    let _ = b"some bytes";
    #[allow(dead_code, reason = "kept for the binary")]
    let c = '"';
    "resume the DAG"
}
#[cfg(test)]
mod tests {
    const NOTE: &str = "a test note";
}
"""
        self.assertEqual(
            [message for _, message in public_docs.rust_messages(source)],
            ["resume the DAG"],
        )

    def test_python_docstrings_are_messages(self):
        source = '"""Run a task."""\nPHASE = "running"\n'
        self.assertEqual(
            [message for _, message in public_docs.python_messages(source)],
            ["Run a task.", "running"],
        )


if __name__ == "__main__":
    unittest.main()


class FeatureStatus(unittest.TestCase):
    """The feature status page follows the product, and drift is refused."""

    def facts(self):
        return feature_status.Facts(
            commands={"run", "mapped"},
            earlier_commands={"mapped"},
            sdk={"task"},
            lanes={"first_run", "postgres-first_run"},
            old_keys={"mapped"},
            old_keys_used={"mapped"},
            refusals=[("ONCE_ROUTE", "the engine runs once")],
            pages={"guides/run.md"},
        )

    def declarations(self, **changes):
        run = {"id": "run", "area": "a", "name": "Run", "summary": "Runs.",
               "guide": "guides/run.md", "commands": ["run"], "sdk": ["task"],
               "journeys": ["first_run"], "lifted_when": ["the engine runs once"]}
        run.update(changes)
        return {
            "area": [{"id": "a", "title": "Area"}],
            "feature": [
                run,
                {"id": "mapped", "area": "a", "name": "Mapped", "summary": "Maps.",
                 "commands": ["mapped"], "old_route": ["mapped"], "replaced_by": "run"},
                {"id": "later", "area": "a", "name": "Later", "summary": "Not yet.",
                 "planned": True},
            ],
        }

    def problems(self, declarations=None, **facts):
        found = self.facts()
        for name, value in facts.items():
            setattr(found, name, value)
        return feature_status.problems(declarations or self.declarations(), found)

    def test_consistent_declarations_have_no_problem(self):
        self.assertEqual(self.problems(), [])

    def test_status_is_derived_from_the_product(self):
        facts = self.facts()
        run, mapped, later = self.declarations()["feature"]
        self.assertEqual(feature_status.status(run, facts),
                         (feature_status.REFUSED, ["ONCE_ROUTE"]))
        self.assertEqual(feature_status.status(mapped, facts)[0], feature_status.EARLIER)
        self.assertEqual(feature_status.status(later, facts)[0], feature_status.PLANNED)
        facts.refusals = []
        self.assertEqual(feature_status.status(run, facts), (feature_status.AVAILABLE, []))

    def test_new_command_without_a_feature_is_refused(self):
        self.assertEqual(self.problems(commands={"run", "mapped", "new"}),
                         ["command rflow new belongs to no feature"])

    def test_new_export_without_a_feature_is_refused(self):
        self.assertEqual(self.problems(sdk={"task", "fresh"}),
                         ["rflow.local.fresh belongs to no feature"])

    def test_new_test_lane_without_a_feature_is_refused(self):
        self.assertEqual(
            self.problems(lanes={"first_run", "postgres-first_run", "postgres-second"}),
            ["test lane postgres-second belongs to no feature"])

    def test_unowned_earlier_key_and_refusal_are_refused(self):
        self.assertEqual(
            self.problems(old_keys={"mapped", "check"}, old_keys_used={"mapped", "check"}),
            ["earlier-implementation key check belongs to no feature"])
        self.assertEqual(
            self.problems(refusals=[("ONCE_ROUTE", "the engine runs once"),
                                    ("NEW_CODE", "another reason")]),
            ["refusal NEW_CODE (another reason) belongs to no feature"])
        self.assertEqual(self.problems(facets={"window"}),
                         ["earlier-implementation plan facet window belongs to no feature"])

    def test_feature_naming_something_removed_is_refused(self):
        # What fires when earlier code is deleted: its feature must go too.
        self.assertIn("feature mapped: rflow has no command mapped",
                      self.problems(commands={"run"}, earlier_commands=set()))
        self.assertIn("feature run: rflow.local does not export task", self.problems(sdk=set()))
        self.assertIn("feature run: no test lane runs journey first_run",
                      self.problems(lanes=set()))
        self.assertIn("feature mapped: mapped is not an earlier-implementation key",
                      self.problems(old_keys=set(), old_keys_used=set()))
        self.assertIn("feature run: guide guides/run.md is not a public page",
                      self.problems(pages=set()))
        self.assertIn("feature run: no open refusal row has lifted_when 'the engine runs once'",
                      self.problems(refusals=[]))

    def test_planned_feature_that_has_shipped_is_refused(self):
        declarations = self.declarations()
        declarations["feature"][2]["commands"] = ["run"]
        self.assertEqual(
            self.problems(declarations),
            ["feature later: it names commands, so it has shipped: remove planned and "
             "declare what proves it"])

    def test_feature_without_proof_is_refused(self):
        self.assertIn(
            "feature run: name a journey that proves it, or declare it planned",
            self.problems(self.declarations(journeys=[])))

    def test_committed_declarations_agree_with_the_product(self):
        root = public_docs.ROOT
        self.assertEqual(
            feature_status.problems(feature_status.load(root), public_docs.feature_facts(root)),
            [])

    def test_page_prints_counts_and_no_status_by_hand(self):
        titles = {"guides/run.md": "Run it"}
        page = feature_status.render(self.declarations(), self.facts(), titles)
        self.assertIn("| [Run](../guides/run.md) | Runs. | "
                      "[Available, with refused combinations](#refused-combinations) |", page)
        self.assertIn("- **Run:** [`ONCE_ROUTE`](diagnostics.md#ONCE_ROUTE)", page)
        self.assertIn("| Mapped | Maps. | `rflow mapped` | [Run](../guides/run.md) |", page)
        self.assertIn("## Earlier implementation", page)
        self.assertIn("- **Later.** Not yet.", page)
        self.assertNotIn("status", feature_status.FEATURE_KEYS)
