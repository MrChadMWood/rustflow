"""Exit admission predicates: synthetic controls cannot stand in for native evidence."""
import importlib
import json
from pathlib import Path
import sys
import tempfile
import unittest


def helper():
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    try:return importlib.import_module('config_exit')
    finally:sys.path.pop(0)


class ConfigExit(unittest.TestCase):
    def test_dirty_product_or_harness_blocks_exit_admission(self):
        gate=helper()
        for entry in (' M Cargo.lock','AM .opencode/opencode-loop/loop.log','?? .opencode/opencode-loop/session.json','?? python/unreviewed.py'):
            with self.subTest(entry=entry):
                plan=gate.readiness('a'*40,[entry])
                self.assertEqual(plan['status'],'BLOCKED');self.assertIn(entry,plan['unexpected_tree_entries'])
                self.assertFalse(plan['task_exit_recorded']);self.assertFalse(plan['product_qualification'])

    def rows(self):
        summary=dict(status='PASS',tests_run=1,failures=0,errors=0,skips=0)
        return [dict(argv=['cargo','test'],exit_code=0,stdout='test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;')]+[
            dict(argv=['python','tools/project.py',name],exit_code=0,stdout=json.dumps(summary)) for name in ('test-tools','test-baseline')]

    def test_incomplete_rust_native_reference_or_binary_set_prevents_exit(self):
        gate=helper();binaries=[dict(name=name) for name in gate.BINARIES]
        self.assertEqual(gate.completion_errors(self.rows(),binaries,[],[]),[])
        for index,label in ((1,'DEVELOPER'),(2,'REFERENCE')):
            rows=self.rows();summary=json.loads(rows[index]['stdout']);summary['skips']=1;rows[index]['stdout']=json.dumps(summary)
            self.assertIn(label+'_SUITE_NOT_COMPLETE',gate.completion_errors(rows,binaries,[],[]))
        rows=self.rows();rows[0]['stdout']='test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out;'
        self.assertIn('RUST_SUITE_NOT_COMPLETE',gate.completion_errors(rows,binaries,[],[]))
        self.assertIn('NATIVE_BINARY_MISSING:execution_policy',gate.completion_errors(self.rows(),binaries[:-1],[],[]))

    def test_failed_command_or_final_dirty_tree_prevents_exit(self):
        gate=helper();rows=self.rows();rows[0]['exit_code']=1;binaries=[dict(name=name) for name in gate.BINARIES]
        self.assertIn('MANDATORY_COMMAND_FAILED',gate.completion_errors(rows,binaries,[],[]))
        self.assertIn('FINAL_SOURCE_NOT_CLEAN',gate.completion_errors(self.rows(),binaries,[],[' M Cargo.lock']))

    def test_predecessor_missing_input_and_existing_evidence_block_readiness(self):
        gate=helper();original=gate.ROOT
        with tempfile.TemporaryDirectory(prefix='config-exit-',dir=original/'target') as temporary:
            try:
                gate.ROOT=Path(temporary)
                for name in gate.INPUTS:
                    path=gate.ROOT/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_text('synthetic admission input')
                predecessor=gate.ROOT/gate.PREDECESSOR
                predecessor.write_text(json.dumps(dict(task_id='LF-T008',slice_complete=True,checks_passed=True,evidence_level='E2',source_revision='d2a27aed2c288e6f8fc63746db240e8c7579523f')))
                plan=gate.readiness('a'*40,[]);self.assertEqual(plan['status'],'READY_TO_EXECUTE_CHECKS');self.assertFalse(plan['task_exit_recorded'])
                prior=json.loads(predecessor.read_text());prior['slice_complete']=False;predecessor.write_text(json.dumps(prior))
                self.assertIn('PREDECESSOR_SLICE_NOT_COMPLETE',gate.readiness('a'*40,[])['input_errors'])
                predecessor.unlink();self.assertIn('MISSING_INPUT:'+gate.PREDECESSOR,gate.readiness('a'*40,[])['input_errors'])
                (gate.ROOT/plan['out_path']).mkdir(parents=True)
                self.assertIn('EXIT_EVIDENCE_ALREADY_EXISTS',gate.readiness('a'*40,[])['input_errors'])
            finally:gate.ROOT=original
