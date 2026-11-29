"""Recorder command-to-receipt regression, with synthetic inputs, not native proof."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from test_maintained_contracts import write_catalog_fixture


TOOLS = Path(__file__).resolve().parents[1]


class RecordCommands(unittest.TestCase):
    def test_workflow_reuse_missing_oracle_remains_required(self):
        from record_graph_progress import current_graph_oracles, WORKFLOW_REUSE_UNAVAILABLE_ORACLE

        root = TOOLS.parent
        planned = subprocess.run([sys.executable,'-B','tools/record_graph_progress.py','--workflow-reuse',
                                  '--focused','--plan','--inventory','unused.json','--out',
                                  'qualification/progress/LF-T011/rs16-missing-oracle-test'],
                                 cwd=root,text=True,capture_output=True,timeout=15)
        self.assertEqual(planned.returncode,0,planned.stderr)
        plan = json.loads(planned.stdout)
        missing = WORKFLOW_REUSE_UNAVAILABLE_ORACLE
        self.assertEqual(plan['unavailable_required_oracles'],[missing])
        rows = [dict(argv=argv,exit_code=0,stdout='{}') for argv in plan['commands']]
        errors, separate = current_graph_oracles(root,rows,{missing})
        self.assertEqual(errors,['UNAVAILABLE_REQUIRED_NATIVE_GROUP_ORACLE:'+missing])
        self.assertEqual(separate,[])

    def test_retired_recorders_and_plan_test_refuse_before_execution(self):
        root = TOOLS.parent
        routes = [(['tools/record_slice.py','LF-T007','--task-exit',*args],'LF-T007')
                  for args in ([],['--plan'])]
        routes += [(['tools/record_slice.py',task],task) for task in ('LF-T003','LF-T004','LF-T005')]
        routes += [([f'tools/record_{name}_progress.py','--out','must-not-be-opened'],task)
                   for name,task in (('artifact','LF-T007'),('evidence','LF-T040'),('startup','LF-T053'))]
        for argv, task in routes:
            with self.subTest(argv=argv):
                result = subprocess.run([sys.executable,'-B',*argv],cwd=root,text=True,
                                        capture_output=True,timeout=10)
                self.assertEqual(result.returncode,4,result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report['task_id'],task)
                self.assertEqual(report['input_errors'],['HISTORICAL_RECIPE_REQUIRES_RECORDED_CUT'])
                self.assertFalse(report['task_exit_recorded'])
        for case in (
            'test_slice_exit.SliceExit.test_gate_exit_plan_binds_current_inputs_without_touching_staging_or_recording_exit',
            'test_frontend_exit.FrontendExit.test_public_exit_plan_reports_dirty_source_block_without_running_checks',
        ):
            result = subprocess.run([sys.executable,'-B','tools/project.py','test-tools','--historical','--case',case],
                                    cwd=root,text=True,capture_output=True,timeout=10)
            self.assertEqual(result.returncode,2,result.stdout)
            self.assertIn('Recorded source cut only: '+case,result.stderr)

    def test_graph_requires_full_id_pass_and_witness_from_same_batch(self):
        from record_graph_progress import current_graph_oracles

        root = TOOLS.parent
        old_selection = 'test_absent_target_plan_and_run_preimages_match_the_populated_predecessor'
        old_failure = 'test_completion_semantic_successor_preserves_matched_old_reader_and_refuses_wrong_reader'
        name = 'test_output_target_pins_ancestors_sibling_footprint_and_source_free_replay'
        case = 'test_workflow_selection.WorkflowSelection.' + name

        def row(module, ids, observations):
            return dict(argv=[sys.executable, '-B', 'tools/project.py', 'test-tools', '--module', module + '.py'],
                        exit_code=0, stdout=json.dumps(dict(scope='CURRENT_DEVELOPER_MODULE', status='PASS',
                            cases=ids, case_outcomes=[dict(case=item,status='PASS') for item in ids],
                            tests_run=len(ids), fixture_outcomes=[], cases_not_run=0, failures=0, errors=0, skips=0)),
                        group_observations=dict(observations=[dict(case=item) for item in observations]))

        good = row('test_workflow_selection', [case], [case])
        other = row('test_task_failure_diagnostics', [case], [])
        errors, historical = current_graph_oracles(root, [good, other], {name, old_selection, old_failure})
        self.assertEqual(errors, [])
        self.assertEqual({item.rsplit('.',1)[-1] for item in historical}, {old_selection, old_failure})
        for bad in (row('test_workflow_selection', [case], ['other.Class.' + name]),
                    row('test_workflow_selection', [case], [name]), dict(good,exit_code=2),
                    row('test_workflow_selection', ['other.Class.' + name], [case])):
            self.assertEqual(current_graph_oracles(root, [bad, other], {name})[0],
                             ['MISSING_NATIVE_GROUP_ORACLE:' + case])
        self.assertEqual(current_graph_oracles(root, [row('test_workflow_selection',[case],[]),
                         row('test_task_failure_diagnostics',[case],[case])], {name})[0],
                         ['MISSING_NATIVE_GROUP_ORACLE:' + case])

    def test_frontend_current_batches_do_not_run_historical_recipes_or_ambient_state(self):
        from frontend_exit import batches, completion_errors, current_batches, identify

        planned = current_batches()
        named = dict(planned)
        self.assertIn('check-progress', dict(batches()))  # historical input meanings retained
        self.assertTrue({'exit-admission-controls', 'baseline-reference', 'check-progress', 'verify'}.isdisjoint(named))
        self.assertEqual(named['static-contracts'][-1], 'check-contracts')
        self.assertEqual(named['native-frontends'][-3:], ['test-tools','--module','test_frontend_cli.py'])
        row = dict(batch_id='native-frontends', argv=named['native-frontends'], exit_code=0, stdout='{}')
        self.assertIsNone(identify(row))
        self.assertEqual(identify(row, planned), 'native-frontends')
        self.assertIn('NAMED_SUITE_NOT_COMPLETE:native-frontends',
                      completion_errors([row],None,[],[],require_clean=False,planned=planned))

    def test_timeout_retains_failed_receipts_and_later_command_results(self):
        for cohort, task, variable, key in (
            ('gate','LF-T006','RUSTFLOW_GATE_EVIDENCE','gate_boundaries'),
            ('authoring','LF-T008','RUSTFLOW_BUILDER_EVIDENCE','native_builder_controls'),
            ('config','LF-T009','RUSTFLOW_CONFIG_EVIDENCE','config_controls'),
            ('frontend','LF-T010','RUSTFLOW_FRONTEND_EVIDENCE','frontend_observations'),
        ):
            with self.subTest(cohort=cohort):
                self.check_timeout_receipt(cohort, task, variable, key)
            if cohort in ('authoring', 'config'):
                with self.subTest(cohort=cohort, removed_review=True):
                    self.check_timeout_receipt(cohort, task, variable, key, remove_review=True)

    def check_timeout_receipt(self, cohort, task, variable, key, *, remove_review=False):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)

            def write(name, text=''):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
                return path

            for name in ('Cargo.lock', 'profiles/candidates/gate-linux.json', 'profiles/candidates/builder-linux.json',
                         'contracts/namespace-helper.json', 'contracts/python-bootstrap-interpreter.json',
                         'contracts/python-fixed-runtime.json', 'contracts/python-builder-interpreter.json',
                         'python/rustflow_worker/bootstrap.py', 'tests/fixtures/compatibility/cases.txt',
                         'tools/historical-test-cases.txt', 'tests/fake_service/.keep', 'tools/tests/.keep',
                         'tests/fixtures/minimal/two_tasks.py'):
                write(name)
            write('.gitignore','target/\n')
            review = None
            if remove_review:
                filename = 'authoring-construction-review.md' if cohort == 'authoring' else 'literal-config-review.md'
                review = write(f'qualification/reviews/{task}/{filename}').relative_to(root).as_posix()
            write('tools/dependencies.py', f'''from pathlib import Path
import hashlib
ROOT = Path(__file__).resolve().parents[1]
def sha(path): return hashlib.sha256(Path(path).read_bytes()).hexdigest()
if __name__ == '__main__':
 import os, time
 Path(os.environ[{variable!r}]).write_text('{{')
 review = {review!r}
 if review is not None: (ROOT / review).unlink()
 print('partial output', flush=True)
 time.sleep(30)
''')
            for module in {'record_gate_progress', 'record_slice', 'record_support', 'project',
                           f'record_{cohort}_progress', 'frontend_exit', 'frontend_corpus'}:
                shutil.copy(TOOLS / (module + '.py'), root / 'tools')
            for executable in ('cargo', 'rustc'):
                write(f'bin/{executable}', '#!/bin/sh\nprintf "synthetic command\\n"\n').chmod(0o700)
            git = ['git', '-C', folder]
            subprocess.run([*git,'init','-q'],check=True)
            subprocess.run([*git,'add','.'],check=True)
            subprocess.run([*git,'-c','user.name=Fixture','-c','user.email=fixture@example.invalid',
                            '-c','commit.gpgsign=false','commit','-qm','fixture'],check=True)
            out = root / f'qualification/progress/{task}/regression'
            # Shorten only the test's first wait; the real subprocess and the
            # production timeout/receipt handling execute unchanged.
            script = f'''import sys
sys.path.insert(0,'tools')
import record_{cohort}_progress as recorder
run = recorder.run_command
def shortened(argv, **kw):
 if 'tools/dependencies.py' in argv: kw['timeout'] = 2
 return run(argv, **kw)
recorder.run_command = shortened
raise SystemExit(recorder.main())
'''
            result = subprocess.run([sys.executable,'-B','-c',script,'--out',str(out.relative_to(root))],
                                    cwd=root, env=dict(os.environ,PATH=str(root/'bin')+':'+os.environ['PATH']),
                                    text=True,capture_output=True,timeout=15)
            self.assertEqual(result.returncode,1,result.stdout+result.stderr)
            self.assertTrue((out/'receipt.json').is_file(),result.stdout+result.stderr)
            receipt = json.loads((out/'receipt.json').read_text())
            self.assertFalse(receipt['checks_passed'])
            observed = json.loads((out/'observations.json').read_text())
            if cohort == 'gate':
                build = json.loads((out/'build-manifest.json').read_text())
                self.assertIn('fixed_runtime_pin_sha256', build)
                self.assertNotIn('interpreter_location_sha256', build)
            if cohort == 'frontend':
                observed = dict(commands=observed, errors=receipt['errors'])
            first = observed['commands'][0]
            self.assertIsNone(first['exit_code'])
            self.assertTrue(first['timeout'])
            stdout = first['stdout']
            if cohort != 'gate':
                stdout = (out/stdout['path']).read_text()
            self.assertIn('partial output',stdout)
            self.assertNotIn(key,first)
            self.assertIn('UNREADABLE_NATIVE_PACKET:'+key,observed['errors'])
            if cohort in ('authoring', 'config'):
                self.assertIn('REVIEW_SOURCE_UNAVAILABLE', observed['errors'])
            if remove_review:
                self.assertIn('SOURCE_CHANGED_DURING_CHECKS', observed['errors'])
            self.assertTrue(any(row['argv'][-1]=='check-contracts' for row in observed['commands']))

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
                # Historical reader selection is separate from current tests.
                # The current command below must omit this fixture selector.
                write('tests/fixtures/compatibility/cases.txt',
                      'test_reader_fixture.Reader.test_compatibility\n')
                write('tests/fixtures/compatibility/README.md', 'Synthetic reader input instructions.\n')
                write('tools/tests/test_reader_fixture.py', 'import unittest\nclass Reader(unittest.TestCase):\n'
                      ' def test_compatibility(self): self.fail("not a current case")\n')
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
                write_catalog_fixture(root)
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
                self.assertEqual(report['separate_compatibility_cases'],
                                 ['test_reader_fixture.Reader.test_compatibility'])
                self.assertFalse(any(set(row['argv']) & {'test-baseline','verify','discover'} for row in rows))
                structural = next(row for row in rows if row['argv'][-1] == 'check-contracts')
                self.assertEqual(structural['exit_code'], 0)
                self.assertEqual(sum('--module' in row['argv'] for row in rows), 1)
