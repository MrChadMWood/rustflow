"""Versioned source scopes must reject stale builds without prose churn."""
import json
import importlib.util
import hashlib
from pathlib import Path
import tempfile
import subprocess
import unittest

spec = importlib.util.spec_from_file_location('input_scopes', Path(__file__).resolve().parents[1] / 'input_scopes.py')
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)
capture, changes, reusable_build = tool.capture, tool.changes, tool.reusable_build


class InputScopes(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.files = {
            'Cargo.toml': '[workspace]\nmembers=[]\n',
            'Cargo.lock': 'version = 4\n',
            'crates/engine/src/lib.rs': 'const SDK: &str = include_str!("../../../python/sdk.py");\n',
            'python/sdk.py': '# embedded SDK\n',
            'crates/store/src/schema.sql': 'CREATE TABLE x(a);\n',
            'profiles/candidate.json': '{}\n',
            'tools/tests/test_example.py': '# a test\n',
            'qualification/progress/old/receipt.json': '{}\n',
            'todo.md': 'next action\n',
            'docs/decisions/ADOPTION.md': 'active contract\n',
        }
        for name, text in self.files.items():
            self.write(name, text)

    def write(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def snapshot(self):
        return capture(self.root, self.files)

    def retained_copy(self, text='include_str!("not-at-copy-location.json");', suffix='lib.rs'):
        name = 'ownlogs/management-20261111/example-tested-source/crates/engine/src/' + suffix
        provenance = 'ownlogs/management-20261111/example-source.json'
        self.files[name] = text
        self.write(name, text)
        self.files[provenance] = json.dumps({'current_source_sha256': {
            'crates/engine/src/' + suffix: hashlib.sha256(text.encode()).hexdigest()}})
        self.write(provenance, self.files[provenance])
        return name, provenance

    def test_retained_snapshot_bytes_are_hashed_without_becoming_code_roots(self):
        name, _ = self.retained_copy()
        before = self.snapshot()
        self.assertIn(name, before['product']['files'])
        self.assertIn(name, before['verification']['files'])
        self.assertEqual(before['product']['files'][name]['sha256'],
                         hashlib.sha256(self.files[name].encode()).hexdigest())
        # Changed archival bytes still invalidate the conservative product scope.
        self.write(name, '// changed raw snapshot')
        self.assertFalse(reusable_build(before, self.snapshot(), {}, {}))

    def test_copy_name_without_matching_provenance_cannot_hide_code(self):
        name, provenance = self.retained_copy()
        for replacement in ('{}', '{bad json', json.dumps({'current_source_sha256': {
                'crates/engine/src/lib.rs': '0' * 64}})):
            with self.subTest(provenance=replacement):
                self.write(provenance, replacement)
                with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
                    self.snapshot()
        self.write(provenance, self.files[provenance])
        self.write(name, self.files[name] + '\n// new code, no longer recorded bytes')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
            self.snapshot()

    def test_unknown_ownlogs_code_is_not_archival_even_when_bytes_match(self):
        name, _ = self.retained_copy()
        for unknown in ('ownlogs/active.rs', 'ownlogs/management-20261111/active.rs'):
            with self.subTest(name=unknown):
                self.files[unknown] = self.files[name]
                self.write(unknown, self.files[name])
                with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
                    self.snapshot()
                del self.files[unknown]

    def test_actual_code_reference_overrides_retained_data_role(self):
        name, _ = self.retained_copy()
        for code in (f'include!("../../../{name}");',
                     f'#[path = "../../../{name}"] mod archived;'):
            with self.subTest(code=code):
                self.write('crates/engine/src/lib.rs', code)
                with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
                    self.snapshot()

    def test_embedding_rust_snapshot_as_bytes_does_not_compile_its_contents(self):
        name, _ = self.retained_copy()
        for macro in ('include_str', 'include_bytes'):
            with self.subTest(macro=macro):
                self.write('crates/engine/src/lib.rs', f'{macro}!("../../../{name}");')
                self.assertIn(name, self.snapshot()['product']['files'])

    def test_promoted_snapshot_traverses_nested_code_and_control_data(self):
        name, _ = self.retained_copy('include!("generated.inc");')
        nested = str(Path(name).parent / 'generated.inc')
        self.files[nested] = 'include_bytes!("../../../../../../todo.md");'
        self.write(nested, self.files[nested])
        self.write('crates/engine/src/lib.rs', f'include!("../../../{name}");')
        self.assertIn('todo.md', self.snapshot()['product']['files'])
        self.write(nested, 'include_bytes!(".hidden-ignored");')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
            self.snapshot()

    def test_promoted_archived_module_cannot_hide_implicit_child_asset(self):
        self.cargo_package()
        name, provenance = self.retained_copy(
            "mod child; pub fn value()-> &'static str { child::VALUE }", 'mod.rs')
        child = str(Path(name).parent / 'child.rs')
        self.files[child] = 'pub const VALUE: &str = include_str!(".hidden-input");'
        self.write(child, self.files[child])
        self.write(provenance, json.dumps({'current_source_sha256': {
            'crates/engine/src/mod.rs': hashlib.sha256(self.files[name].encode()).hexdigest(),
            'crates/engine/src/child.rs': hashlib.sha256(self.files[child].encode()).hexdigest()}}))
        self.write('crates/engine/src/lib.rs', f'#[path = "../../../{name}"] mod archived; '
                   "pub fn value()-> &'static str { archived::value() }")
        hidden = str(Path(name).parent / '.hidden-input')
        for content in ('before', 'after'):
            with self.subTest(hidden_content=content):
                self.write(hidden, content)
                with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_MODULE_TRAVERSAL'):
                    self.snapshot()

    def test_archive_module_guard_applies_to_exact_data_code_and_non_rust_suffix(self):
        for name in ('ownlogs/management-20261111/' + value for value in tool.RETAINED_RAW_COPIES):
            with self.subTest(name=name):
                self.files[name] = 'mod child;'
                self.write(name, self.files[name])
                self.write('crates/engine/src/lib.rs', f'include!("../../../{name}");')
                with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_MODULE_TRAVERSAL'):
                    self.snapshot()
                self.write('crates/engine/src/lib.rs', '')
        name = 'ownlogs/management-20261111/active.inc'
        self.files[name] = 'mod child;'
        self.write(name, self.files[name])
        self.write('crates/engine/src/lib.rs', f'include!("../../../{name}");')
        with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_MODULE_TRAVERSAL'):
            self.snapshot()
        del self.files[name]
        self.files['ownlogs/management-20261111/active.rs'] = 'mod child;'
        self.write('ownlogs/management-20261111/active.rs', 'mod child;')
        self.write('crates/engine/src/lib.rs', '')
        with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_MODULE_TRAVERSAL'):
            self.snapshot()

    def test_archive_module_keyword_guard_is_conservative_and_code_only(self):
        for text in ('mod child;', 'mod/*comment*/r#type;', 'pub mod café;',
                     '#[path="child.rs"] mod child;', 'mod inline {}',
                     '// mod child;', 'const NOTE: &str = "mod child;";'):
            with self.subTest(text=text):
                name, _ = self.retained_copy(text, 'mod.rs')
                for macro in ('include_str', 'include_bytes'):
                    self.write('crates/engine/src/lib.rs', f'{macro}!("../../../{name}");')
                    self.snapshot()  # Raw bytes are not compiled as a module.
                self.write('crates/engine/src/lib.rs', f'include!("../../../{name}");')
                with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_MODULE_TRAVERSAL'):
                    self.snapshot()

    def test_git_ignored_hidden_consumed_asset_is_not_invented(self):
        subprocess.run(['git', 'init', '-q', str(self.root)], check=True)
        self.write('.gitignore', '.hidden-ignored\n')
        self.write('crates/engine/src/.hidden-ignored', 'ambient')
        self.write('crates/engine/src/lib.rs', 'include_bytes!(".hidden-ignored");')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
            capture(self.root)

    def test_version_two_cannot_authorize_new_scan_policy(self):
        before = self.snapshot()
        old = json.loads(json.dumps(before))
        old.update(schema_version=2, policy='CONSERVATIVE_UNKNOWN_AND_HISTORICAL_VERIFICATION_V1')
        self.assertFalse(reusable_build(old, before, {}, {}))
        self.assertFalse(reusable_build(old, old, {}, {}))

    def test_explicit_reviewed_raw_copy_is_data_until_consumed_as_code(self):
        name = 'ownlogs/management-20261111/' + tool.RETAINED_RAW_COPIES[0]
        self.files[name] = 'include_str!("not-retained-at-copy-location");'
        self.write(name, self.files[name])
        self.assertIn(name, self.snapshot()['product']['files'])
        self.write('crates/engine/src/lib.rs', f'include!("../../../{name}");')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
            self.snapshot()

    def test_cargo_selected_archive_cannot_hide_changed_ignored_asset(self):
        archived = 'ownlogs/management-20261111/example-tested-source/main.rs'
        source = 'fn main(){println!("{}",include_str!(".hidden-input"));}'
        additions = {
            'crates/flow-cli/Cargo.toml': '[package]\nname="cli"\nversion="0.0.0"\n'
                '[[bin]]\nname="cli"\npath="../../' + archived + '"\n',
            archived: source,
            'ownlogs/management-20261111/example-source.json': json.dumps({
                'current_source_sha256': {'crates/flow-cli/src/main.rs':
                    hashlib.sha256(source.encode()).hexdigest()}}),
        }
        self.write('Cargo.toml', '[workspace]\nmembers=["crates/flow-cli"]\n')
        for name, text in additions.items():
            self.files[name] = text
            self.write(name, text)
        hidden = str(Path(archived).parent / '.hidden-input')
        # Exists on disk but is not an enumerated input. Both cuts must refuse,
        # rather than incorrectly authorize reuse after its contents change.
        for content in ('before', 'after'):
            with self.subTest(hidden_content=content):
                self.write(hidden, content)
                with self.assertRaisesRegex(ValueError, 'CARGO|EMBEDDED_INPUT'):
                    self.snapshot()

    def cargo_package(self, extra='', manifest='crates/engine/Cargo.toml'):
        self.write('Cargo.toml', '[workspace]\nmembers=["crates/engine"]\n')
        self.files[manifest] = '[package]\nname="engine"\nversion="0.0.0"\n' + extra
        self.write(manifest, self.files[manifest])

    def test_all_cargo_explicit_target_kinds_refuse_both_archive_data_routes(self):
        archived, _ = self.retained_copy()
        for selected in (archived, *('ownlogs/management-20261111/' + value
                                    for value in tool.RETAINED_RAW_COPIES)):
            if selected not in self.files:
                self.files[selected] = 'include_str!(".hidden-input");'
                self.write(selected, self.files[selected])
            for kind in ('lib', 'bin', 'example', 'test', 'bench'):
                header = '[lib]' if kind == 'lib' else '[[' + kind + ']]'
                with self.subTest(selected=selected, kind=kind):
                    self.cargo_package('\n' + header + '\nname="entry"\npath="../../' + selected + '"\n')
                    with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_CARGO_CODE_ROOT'):
                        self.snapshot()
            with self.subTest(selected=selected, kind='custom build script'):
                self.cargo_package('build="../../' + selected + '"\n')
                with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_CARGO_CODE_ROOT'):
                    self.snapshot()

    def test_cargo_non_rust_suffix_code_and_embedded_control_are_promoted(self):
        self.files['docs/entry.code'] = 'include_bytes!("payload.txt");'
        self.files['docs/payload.txt'] = 'embedded control'
        for name in ('docs/entry.code', 'docs/payload.txt'):
            self.write(name, self.files[name])
        for kind in ('lib', 'bin', 'example', 'test', 'bench', 'build'):
            with self.subTest(kind=kind):
                extra = ('build="../../docs/entry.code"\n' if kind == 'build' else
                         ('[lib]' if kind == 'lib' else '[[' + kind + ']]') +
                         '\nname="entry"\npath="../../docs/entry.code"\n')
                self.cargo_package(extra)
                manifest = self.snapshot()
                scope = 'verification' if kind in ('example', 'test', 'bench') else 'product'
                self.assertIn('docs/entry.code', manifest[scope]['files'])
                self.assertIn('docs/payload.txt', manifest[scope]['files'])
                self.write('docs/entry.code', 'include_bytes!(".unlisted");')
                with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
                    self.snapshot()
                self.write('docs/entry.code', self.files['docs/entry.code'])
        self.write('Cargo.toml', '[package]\nname="root"\nversion="0.0.0"\n'
                   '[lib]\npath="docs/entry.code"\n')
        self.assertIn('docs/payload.txt', self.snapshot()['product']['files'])

    def test_cargo_members_globs_excludes_and_local_dependency_graph(self):
        self.cargo_package('[dependencies]\nhelper={workspace=true}\n')
        self.write('Cargo.toml', '[workspace]\nmembers=["crates/*"]\nexclude=["crates/inactive", "crates/store"]\n'
                   '[workspace.dependencies]\nhelper={path="local-helper"}\n')
        self.files['crates/inactive/Cargo.toml'] = 'not valid TOML'
        self.files['local-helper/Cargo.toml'] = '[package]\nname="helper"\nversion="0.0.0"\n'
        self.files['local-helper/build.rs'] = 'include_bytes!(".ignored");'
        for name in ('crates/inactive/Cargo.toml', 'local-helper/Cargo.toml', 'local-helper/build.rs'):
            self.write(name, self.files[name])
        with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
            self.snapshot()
        self.write('local-helper/build.rs', 'fn main() {}')
        self.snapshot()
        # Target-specific optional/dev/build edges and local patches are included
        # conservatively, independent of the selected feature/platform branch.
        for declaration in ('[dependencies]', '[dev-dependencies]', '[build-dependencies]',
                            '[target."cfg(unix)".dependencies]', '[patch.crates-io]'):
            with self.subTest(declaration=declaration):
                self.cargo_package(declaration + '\nhelper={path="../../local-helper"}\n')
                self.write('local-helper/build.rs', 'include_str!(".ignored");')
                with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
                    self.snapshot()

    def test_cargo_default_targets_and_archived_member_manifest_are_not_data(self):
        self.cargo_package()
        for target in ('src/main.rs', 'build.rs', 'src/bin/helper.rs', 'src/bin/helper/main.rs',
                       'examples/helper.rs', 'tests/helper.rs', 'benches/helper/main.rs'):
            name = 'crates/engine/' + target
            with self.subTest(target=target):
                self.write(name, 'fn main() {}')
                # Present but not listed, including automatic build.rs/targets.
                with self.assertRaisesRegex(ValueError, 'UNLISTED_CARGO_INPUT'):
                    self.snapshot()
                (self.root / name).unlink()
        archived, _ = self.retained_copy()
        directory = str(Path(archived).parents[3])
        self.files[directory + '/Cargo.toml'] = '[package]\nname="old"\nversion="0.0.0"\n'
        self.write(directory + '/Cargo.toml', self.files[directory + '/Cargo.toml'])
        self.snapshot()  # Inactive archived manifest is deliberately not traversed.
        self.write('Cargo.toml', '[workspace]\nmembers=["' + directory + '"]\n')
        with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_ARCHIVAL_CARGO_MANIFEST'):
            self.snapshot()

    def test_cargo_local_dependency_promotes_manifest_code_and_assets_to_caller_scope(self):
        self.cargo_package('[dependencies]\nhelper={path="../../docs/helper"}\n')
        self.write('Cargo.toml', '[workspace]\nmembers=["crates/engine", "docs/helper"]\n')
        added = {
            'docs/helper/Cargo.toml': '[package]\nname="helper"\nversion="0.0.0"\n'
                '[lib]\npath="entry.code"\n[dependencies]\nengine={path="../../crates/engine"}\n',
            'docs/helper/entry.code': 'include_bytes!("payload.txt");',
            'docs/helper/payload.txt': 'compiled bytes',
        }
        for name, text in added.items():
            self.files[name] = text
            self.write(name, text)
        before = self.snapshot()
        for name in added:
            self.assertIn(name, before['product']['files'])
        self.write('docs/helper/payload.txt', 'changed compiled bytes')
        self.assertFalse(reusable_build(before, self.snapshot(), {}, {}))

    def test_cargo_paths_manifests_and_unsupported_forms_fail_closed(self):
        self.cargo_package('[lib]\npath="missing.code"\n')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_CARGO_INPUT'):
            self.snapshot()
        for path, error in (('../../../../outside.rs', 'EXTERNAL_CARGO_INPUT'),
                            ('src/*.rs', 'UNSUPPORTED_CARGO_PATH'),
                            ('/absolute.rs', 'UNSUPPORTED_CARGO_PATH')):
            with self.subTest(path=path):
                self.cargo_package('[lib]\npath=' + json.dumps(path) + '\n')
                with self.assertRaisesRegex(ValueError, error):
                    self.snapshot()
        self.cargo_package('[lib]\npath="alias.code"\n')
        (self.root / 'crates/engine/alias.code').symlink_to(self.root / 'todo.md')
        with self.assertRaisesRegex(ValueError, 'SYMLINK_CARGO_INPUT'):
            self.snapshot()
        self.cargo_package('[dependencies]\nhelper={path="../../unlisted"}\n')
        self.write('unlisted/Cargo.toml', '[package]\nname="hidden"\nversion="0.0.0"\n')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_CARGO_INPUT'):
            self.snapshot()
        self.write('Cargo.toml', '[workspace]\nmembers=["does-not-exist-*"]\n')
        with self.assertRaisesRegex(ValueError, 'UNRESOLVED_CARGO_MEMBER'):
            self.snapshot()
        for document, error in (('[workspace]\nmembers=["**"]\n', 'UNSUPPORTED_CARGO_MEMBER'),
                                ('[workspace]\nmembers=[]\nexclude=["crates/*"]\n', 'UNSUPPORTED_CARGO_EXCLUDE'),
                                ('not valid TOML', 'INVALID_CARGO_MANIFEST')):
            with self.subTest(document=document):
                self.write('Cargo.toml', document)
                with self.assertRaisesRegex(ValueError, error):
                    self.snapshot()

    def test_pre_guard_version_three_cannot_authorize_corrected_policy(self):
        current = self.snapshot()
        for policy in ('CONSERVATIVE_UNKNOWN_WITH_PROVENANCE_BOUND_ARTIFACT_DATA_V1',
                       'CONSERVATIVE_UNKNOWN_WITH_PROVENANCE_BOUND_ARTIFACT_DATA_AND_STATIC_CARGO_ROOTS_V2'):
            with self.subTest(policy=policy):
                old = json.loads(json.dumps(current))
                old['policy'] = policy
                self.assertFalse(reusable_build(old, current, {}, {}))
                self.assertFalse(reusable_build(old, old, {}, {}))

    def test_control_and_history_growth_do_not_change_product_build(self):
        before = self.snapshot()
        self.write('todo.md', 'new next action\n')
        self.files['qualification/progress/new/receipt.json'] = '{}'
        self.write('qualification/progress/new/receipt.json', '{}')
        after = self.snapshot()
        self.assertEqual(before['product'], after['product'])
        self.assertNotEqual(before['control'], after['control'])
        self.assertIn('qualification/progress/new/receipt.json',
                      changes(before, after)['verification']['added'])
        self.assertTrue(reusable_build(before, after, {'rustc': 'a'}, {'rustc': 'a'}))

    def test_sdk_schema_profile_and_unknown_new_source_invalidate_build(self):
        before = self.snapshot()
        for name in ('python/sdk.py', 'crates/store/src/schema.sql', 'profiles/candidate.json', 'new-source.data'):
            with self.subTest(name=name):
                self.files[name] = 'changed'
                self.write(name, 'changed')
                after = self.snapshot()
                self.assertFalse(reusable_build(before, after, {}, {}))

    def test_fixture_and_consumed_historical_evidence_are_verification_inputs(self):
        before = self.snapshot()
        for name in ('tools/tests/test_example.py', 'qualification/progress/old/receipt.json'):
            self.write(name, 'changed')
        after = self.snapshot()
        self.assertEqual(before['product'], after['product'])
        self.assertEqual(set(changes(before, after)['verification']['changed']),
                         {'tools/tests/test_example.py', 'qualification/progress/old/receipt.json'})

    def test_embedding_promotes_otherwise_control_input_to_product(self):
        self.write('crates/engine/src/lib.rs', 'include_bytes!("../../../todo.md");')
        before = self.snapshot()
        self.assertIn('todo.md', before['product']['files'])
        self.write('todo.md', 'changed embedded control')
        self.assertFalse(reusable_build(before, self.snapshot(), {}, {}))

    def test_missing_or_unlisted_embedded_input_fails_closed(self):
        for source in ('include_str!("missing.rs");', 'include_str!("../../../not-listed.txt");'):
            self.write('crates/engine/src/lib.rs', source)
            self.write('not-listed.txt', 'ambient')
            with self.assertRaises(ValueError):
                self.snapshot()

    def test_missing_enumerated_source_and_unsafe_path_fail_closed(self):
        (self.root / 'Cargo.lock').unlink()
        with self.assertRaisesRegex(ValueError, 'MISSING_INPUT'):
            self.snapshot()
        with self.assertRaisesRegex(ValueError, 'UNSAFE_INPUT_PATH'):
            capture(self.root, ['../outside'])

    def test_dynamic_include_is_not_guessed_and_symlink_is_not_followed(self):
        self.write('crates/engine/src/lib.rs', 'include_str!(concat!(env!("OUT_DIR"),"/generated.rs"));')
        with self.assertRaises(ValueError):
            self.snapshot()
        self.write('crates/engine/src/lib.rs', '')
        path = self.root / 'python/sdk.py'
        path.unlink()
        path.symlink_to(self.root / 'todo.md')
        with self.assertRaises(ValueError):
            self.snapshot()

    def test_unlisted_symlink_alias_cannot_hide_an_embedded_path(self):
        (self.root / 'sdk-alias.py').symlink_to(self.root / 'python/sdk.py')
        self.write('crates/engine/src/lib.rs', 'include_str!("../../../sdk-alias.py");')
        with self.assertRaisesRegex(ValueError, 'SYMLINK_EMBEDDED_INPUT'):
            self.snapshot()

    def test_include_code_with_non_rust_suffix_is_scanned_transitively(self):
        self.files['crates/engine/src/generated.inc'] = 'include_str!("../../../missing.txt");'
        self.write('crates/engine/src/generated.inc', self.files['crates/engine/src/generated.inc'])
        self.write('crates/engine/src/lib.rs', 'include!("generated.inc");')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
            self.snapshot()

    def test_valid_macro_spacing_cannot_hide_dynamic_or_missing_inputs(self):
        for source in ('include_str !(concat!(env!("OUT_DIR"), "/generated.txt"))',
                       'include_bytes  ! ("missing.txt")'):
            self.write('crates/engine/src/lib.rs', source)
            with self.assertRaises(ValueError):
                self.snapshot()

    def test_path_module_cannot_hide_an_unlisted_input(self):
        self.write('crates/engine/src/lib.rs', '#[path = "hidden.rs"] mod hidden;')
        with self.assertRaisesRegex(ValueError, 'UNLISTED_EMBEDDED_INPUT'):
            self.snapshot()

    def test_self_consistently_hashed_malformed_product_cannot_reuse_build(self):
        before = self.snapshot()
        for files in (None, [], {}, {'Cargo.lock': {'sha256': 'x', 'size_bytes': -1, 'executable': True}}):
            forged = json.loads(json.dumps(before))
            forged['product'] = dict(files=files, sha256=tool.digest(files))
            self.assertFalse(reusable_build(forged, forged, {}, {}))

    def test_resealed_or_old_manifest_and_changed_toolchain_cannot_reuse_build(self):
        before = self.snapshot()
        forged = json.loads(json.dumps(before))
        forged['product']['files']['Cargo.lock']['sha256'] = '0' * 64
        self.assertFalse(reusable_build(before, forged, {}, {}))
        self.assertFalse(reusable_build(before, before, {'rustc': 'a'}, {'rustc': 'b'}))
        self.assertFalse(reusable_build({}, before, {}, {}))


if __name__ == '__main__':
    unittest.main()
