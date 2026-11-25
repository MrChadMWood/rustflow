"""Recorder command-to-receipt regression, with synthetic inputs, not native proof."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


TOOLS = Path(__file__).resolve().parents[1]


class RecordCommands(unittest.TestCase):
    def test_graph_cohort_projection_and_separate_control_drift(self):
        from record_graph_progress import current_graph_command, graph_input_drift

        command = [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests',
                   '-p', 'test_trusted_builder.py', '-k', 'case1', '-k', 'case2', '-v']
        self.assertEqual(current_graph_command(command), [sys.executable, '-B', 'tools/project.py',
                         'test-tools', '--module', 'test_trusted_builder.py', '--match', 'case1', '--match', 'case2'])
        with self.assertRaisesRegex(ValueError, 'Unrecognized Python cohort options'):
            current_graph_command(command[:-1] + ['-x', '-v'])
        src = {scope: {'sha256': scope} for scope in ('control', 'verification', 'product')}
        next_src = dict(src, control={'sha256': 'changed control'})
        git_before = dict(revision='initial', index_sha256='index a')
        git_after = dict(revision='new metadata', index_sha256='index b')
        drift, errors = graph_input_drift(src, next_src, git_before, git_after, qualification=False)
        self.assertEqual(drift['scopes'], dict(product=False, verification=False, control=True))
        self.assertEqual(drift['git_metadata'], dict(revision=True, index_sha256=True))
        self.assertEqual(errors, [])
        _, errors = graph_input_drift(src, next_src, git_before, git_after, qualification=True)
        self.assertEqual(errors, ['QUALIFICATION_CONTROL_SCOPE_CHANGED', 'QUALIFICATION_GIT_IDENTITY_CHANGED'])
        _, errors = graph_input_drift(src, dict(next_src, verification={'sha256': 'changed test'}),
                                      git_before, git_before, qualification=False)
        self.assertEqual(errors, ['INPUT_SCOPE_CHANGED:verification'])

    def test_authoring_and_config_retain_failed_real_command_runs(self):
        for cohort, task, review in (
            ('authoring', 'LF-T008', 'authoring-construction-review.md'),
            ('config', 'LF-T009', 'literal-config-review.md'),
        ):
            with self.subTest(cohort=cohort), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)

                def write(name, text):
                    path = root / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(text)
                    return path

                write('Cargo.lock', '')
                write('.gitignore', 'target/\nqualification/raw/\n')
                write('tests/fake_service/.keep', '')
                write('tests/fixtures/compatibility/cases.txt', '')
                write('tools/historical-test-cases.txt', '')
                write('tests/fixtures/minimal/two_tasks.py', '')
                write('profiles/candidates/builder-linux.json', '{}')
                write(f'qualification/reviews/{task}/{review}', 'synthetic review input\n')
                write('tools/dependencies.py', 'from pathlib import Path\nimport hashlib\n'
                      'def sha(path): return hashlib.sha256(Path(path).read_bytes()).hexdigest()\n')
                write('tools/tests/test_trusted_builder.py' if cohort == 'authoring' else
                      'tools/tests/test_config_cli.py', 'import unittest\nclass Sample(unittest.TestCase):\n'
                      ' def test_current(self): pass\n')
                for module in (f'record_{cohort}_progress', 'record_support', 'record_slice',
                               'record_gate_progress', 'project', 'config_exit', 'authoring_exit'):
                    shutil.copy(TOOLS / (module + '.py'), root / 'tools')
                for executable in ('cargo', 'rustc'):
                    write(f'bin/{executable}', '#!/bin/sh\nprintf "synthetic command\\n"\n').chmod(0o700)
                git = ['git', '-C', folder]
                subprocess.run([*git, 'init', '-q'], check=True)
                subprocess.run([*git, 'add', '.'], check=True)
                subprocess.run([*git, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                                '-c', 'commit.gpgsign=false', 'commit', '-qm', 'fixture'], check=True)
                out = root / f'qualification/progress/{task}/regression'
                result = subprocess.run([sys.executable, '-B', f'tools/record_{cohort}_progress.py',
                                         '--out', str(out.relative_to(root))], cwd=root,
                                        env=dict(os.environ, PATH=str(root / 'bin') + ':' + os.environ['PATH']),
                                        capture_output=True, text=True, timeout=20)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertTrue((out / 'receipt.json').is_file(), result.stdout + result.stderr)
                receipt = json.loads((out / 'receipt.json').read_text())
                self.assertFalse(receipt['checks_passed'])
                self.assertFalse(receipt['slice_complete'])
                rows = json.loads((out / 'observations.json').read_text())['commands']
                current = next(row for row in rows if row['argv'][-1] == 'test-tools')
                report = json.loads(json.loads((out / current['stdout']['path']).read_text())['text'])
                self.assertEqual(current['exit_code'], 0)
                self.assertEqual(report['case_outcomes'][0]['status'], 'PASS')
                retired = next(row for row in rows if row['argv'][-1] == 'test-baseline')
                self.assertEqual(retired['exit_code'], 2)
