"""Negative controls for exit admission; synthetic predicates are not receipts."""
import json
import unittest
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
try:import authoring_exit
finally:sys.path.pop(0)


class AuthoringExit(unittest.TestCase):
    def setUp(self):
        summary=dict(status='PASS',tests_run=1,failures=0,errors=0,skips=0)
        self.rows=[dict(argv=['cargo','test'],stdout='test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;')]
        self.rows += [dict(argv=['python','tools/project.py',name],stdout=json.dumps(summary)) for name in ('test-tools','test-baseline')]
        self.binaries=[{'name':name} for name in ('flow','trusted_builder','task_context','python_workflow')]

    def errors(self,before=(),after=(),allow=False):
        return authoring_exit.completion_errors(self.rows,self.binaries,before,after,allow)

    def test_tracked_harness_and_product_changes_cannot_be_exempted(self):
        self.assertEqual(self.errors(),[])
        for entry in ('AM .opencode/opencode-loop/loop.log',' M crates/flow-runtime/src/python.rs','?? python/new_product.py'):
            with self.subTest(entry=entry):self.assertIn('INITIAL_SOURCE_NOT_CLEAN',self.errors(before=[entry],allow=True))
        self.assertEqual(self.errors(before=['?? .opencode/opencode-loop/session.json'],allow=True),[])

    def test_final_dirty_source_and_missing_binary_prevent_exit(self):
        self.assertIn('FINAL_SOURCE_NOT_CLEAN',self.errors(after=[' M Cargo.lock']))
        self.binaries.pop();self.assertIn('NATIVE_BINARY_MISSING:python_workflow',self.errors())

    def test_ignored_filtered_or_missing_rust_results_prevent_exit(self):
        for text in ('','test result: ok. 1 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out;',
            'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out;'):
            with self.subTest(text=text):
                self.rows[0]['stdout']=text;self.assertIn('RUST_SUITE_NOT_COMPLETE',self.errors())

    def test_skipped_or_missing_native_and_reference_suites_prevent_exit(self):
        for index,label in ((1,'DEVELOPER'),(2,'REFERENCE')):
            with self.subTest(label=label):
                original=self.rows[index]['stdout'];value=json.loads(original);value['skips']=1
                self.rows[index]['stdout']=json.dumps(value);self.assertIn(label+'_SUITE_NOT_COMPLETE',self.errors())
                self.rows[index]['stdout']=original
