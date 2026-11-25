"""Task-exit recipe/readiness checks are governance, never product qualification."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class SliceExit(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec=importlib.util.spec_from_file_location('slice_recorder',ROOT/'tools/record_slice.py')
        cls.recorder=importlib.util.module_from_spec(spec)
        sys.path.insert(0,str(ROOT/'tools'))
        try:spec.loader.exec_module(cls.recorder)
        finally:sys.path.remove(str(ROOT/'tools'))
        cls.recorder.prepare_target(ROOT)

    def test_gate_exit_plan_binds_current_inputs_without_touching_staging_or_recording_exit(self):
        before=subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT)
        result=subprocess.run([sys.executable,'-B','tools/record_slice.py','LF-T006','--task-exit','--plan'],
            cwd=ROOT,capture_output=True,text=True,timeout=15)
        self.assertIn(result.returncode,(0,4),result.stderr)
        data=json.loads(result.stdout)
        self.assertEqual(data['scope'],'TASK_EXIT_READINESS_ONLY');self.assertFalse(data['task_exit_recorded'])
        self.assertFalse(data['product_qualification']);self.assertEqual(data['profile_path'],'profiles/candidates/builder-linux.json')
        self.assertEqual(data['inventory_path'],'qualification/candidates/native-startup/workspace-inventory.json')
        self.assertTrue(data['out_path'].startswith('qualification/tasks/LF-T006/'))
        self.assertIn('trusted_builder',data['required_binaries'])
        self.assertIn('trusted_builder_boundaries',data['required_native_packets'])
        self.assertEqual(data['input_errors'],[])
        for reference in data['inputs']:
            raw=(ROOT/reference['path']).read_bytes()
            self.assertEqual(hashlib.sha256(raw).hexdigest(),reference['sha256'])
        self.assertFalse((ROOT/data['out_path']).exists())
        self.assertEqual(before,subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT))
        if data['unexpected_tree_entries']:
            self.assertEqual(result.returncode,4);self.assertEqual(data['status'],'BLOCKED')

    def test_clean_source_gate_cannot_exempt_staged_product_or_tracked_harness_changes(self):
        entries=['?? .opencode/opencode-loop/live.json',' M crates/flow-runtime/src/ipc.rs','A  .opencode/opencode-loop/staged.json']
        self.assertEqual(self.recorder.unexpected_entries(entries,False),entries)
        self.assertEqual(self.recorder.unexpected_entries(entries,True),entries[1:])

    def test_fresh_execution_creates_scratch_but_cannot_follow_a_target_symlink(self):
        with tempfile.TemporaryDirectory(prefix='slice-scratch-',dir=ROOT/'target') as temporary:
            root=Path(temporary);target=self.recorder.prepare_target(root)
            self.assertTrue(target.is_dir());self.assertEqual(target.stat().st_mode&0o777,0o700)
            target.rmdir();target.symlink_to(ROOT/'target',target_is_directory=True)
            with self.assertRaisesRegex(ValueError,'Symlink is not allowed'):self.recorder.prepare_target(root)

    def test_missing_native_oracles_or_skipped_suite_cannot_become_slice_exit(self):
        suite={'status':'PASS','tests_run':10,'failures':0,'errors':0,'skips':0}
        packets={name:[] for name in self.recorder.GATE_PACKETS}
        self.assertTrue(any(error.startswith('MISSING_SLICE_ORACLE:') for error in self.recorder.gate_packet_errors(packets,suite)))
        packets['gate_boundaries']=[{'case':'E0.'+name} for name in self.recorder.GATE_REQUIRED_CASES]
        self.assertEqual(self.recorder.gate_packet_errors(packets,suite),[],'E0 tests admission predicates, not product evidence truth')
        changed=dict(suite,skips=1);self.assertIn('NATIVE_SUITE_NOT_COMPLETE',self.recorder.gate_packet_errors(packets,changed))
        for name in ('tests_run','failures','errors','skips'):
            self.assertIn('NATIVE_SUITE_NOT_COMPLETE',self.recorder.gate_packet_errors(packets,dict(suite,**{name:False})))
        packets.pop('trusted_builder_boundaries')
        self.assertIn('MISSING_NATIVE_PACKET:trusted_builder_boundaries',self.recorder.gate_packet_errors(packets,suite))

    def test_exit_execution_refuses_dirty_source_before_test_or_receipt_writes(self):
        if not subprocess.check_output(['git','status','--porcelain','--untracked-files=all'],cwd=ROOT):
            self.assertEqual(self.recorder.unexpected_entries([],False),[])
            return
        result=subprocess.run([sys.executable,'-B','tools/record_slice.py','LF-T006','--task-exit'],
            cwd=ROOT,capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,4)
        self.assertIn('HISTORICAL_RECIPE_REQUIRES_RECORDED_CUT',json.loads(result.stdout)['input_errors'])

    def test_task_exit_switch_cannot_redirect_unrelated_task_receipts(self):
        result=subprocess.run([sys.executable,'-B','tools/record_slice.py','LF-T005','--task-exit','--plan'],
            cwd=ROOT,capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,2);self.assertIn('applies only to LF-T006',result.stderr)

    def test_readiness_preview_is_bounded_without_hiding_the_dirty_gate(self):
        entries=[' M synthetic-input-'+str(index) for index in range(100)]
        data=self.recorder.gate_exit_readiness('E0_NOT_A_CHECKPOINT',entries,False)
        self.assertEqual(data['status'],'BLOCKED');self.assertEqual(len(data['unexpected_tree_entries']),32)
        self.assertEqual(data['unexpected_tree_entry_count'],100);self.assertTrue(data['tree_entries_truncated'])
        self.assertEqual(data['unexpected_tree_entries_sha256'],hashlib.sha256(json.dumps(entries,separators=(',',':')).encode()).hexdigest())

    def test_artifact_exit_plan_requires_current_native_oracles_sizes_and_clean_source(self):
        before=subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT)
        result=subprocess.run([sys.executable,'-B','tools/record_slice.py','LF-T007','--task-exit','--plan'],cwd=ROOT,capture_output=True,text=True,timeout=15)
        self.assertIn(result.returncode,(0,4),result.stderr);data=json.loads(result.stdout)
        self.assertEqual(data['task_id'],'LF-T007');self.assertFalse(data['task_exit_recorded']);self.assertFalse(data['product_qualification'])
        self.assertEqual(data['mandatory_payloads_bytes'],[1048576,5368709120])
        self.assertIn('managed_output-release',data['required_binaries']);self.assertIn('output_boundaries',data['required_native_packets'])
        self.assertIn('test_exclusive_stage_create_enospc_never_releases_producer',data['required_slice_oracles'])
        self.assertEqual(data['input_errors'],[]);self.assertFalse((ROOT/data['out_path']).exists())
        self.assertEqual(before,subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT))
        if data['unexpected_tree_entry_count']:self.assertEqual(data['status'],'BLOCKED')

    def artifact_recorder(self):
        sys.path.insert(0,str(ROOT/'tools'))
        try:
            spec=importlib.util.spec_from_file_location('artifact_exit_recorder',ROOT/'tools/artifact_exit.py')
            module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module
        finally:sys.path.remove(str(ROOT/'tools'))

    def test_artifact_exit_rejects_missing_oracles_and_incomplete_or_skipped_sizes(self):
        module=self.artifact_recorder();suite={'status':'PASS','tests_run':1,'failures':0,'errors':0,'skips':0}
        errors=module.packet_errors({name:[] for name in module.PACKETS},suite)
        self.assertTrue(any(error.startswith('MISSING_SLICE_ORACLE:') for error in errors))
        packets={name:[] for name in module.PACKETS};packets['output_boundaries']=[{'test':'E0.'+case} for case in module.REQUIRED_CASES]
        self.assertEqual(module.packet_errors(packets,suite),[],'E0 admission-predicate vectors are not product proof')
        self.assertIn('NATIVE_SUITE_NOT_COMPLETE',module.packet_errors(packets,dict(suite,skips=1)))
        self.assertTrue(module.size_probe_errors({'checks_passed':True,'cases':[]},{}))
        self.assertTrue(module.size_probe_errors({'checks_passed':True,'cases':[{'size_bytes':1048576}]},{}))
        self.assertTrue(module.size_probe_errors({'checks_passed':True,'cases':[{'size_bytes':True}]},{}))

    def test_artifact_exit_rejects_ignored_filtered_or_missing_rust_tests(self):
        module=self.artifact_recorder()
        good='test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s'
        self.assertEqual(module.rust_suite_errors(good),[])
        for changed in ('',good.replace('0 ignored','1 ignored'),good.replace('0 filtered out','1 filtered out'),good.replace('1 passed','0 passed')):
            self.assertIn('RUST_SUITE_NOT_COMPLETE',module.rust_suite_errors(changed))

    def test_artifact_exit_execution_refuses_dirty_source_and_implicit_exit_mode(self):
        result=subprocess.run([sys.executable,'-B','tools/record_slice.py','LF-T007'],cwd=ROOT,capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,2);self.assertIn('requires --task-exit',result.stderr)
        if subprocess.check_output(['git','status','--porcelain','--untracked-files=all'],cwd=ROOT):
            result=subprocess.run([sys.executable,'-B','tools/record_slice.py','LF-T007','--task-exit'],cwd=ROOT,capture_output=True,text=True,timeout=15)
            self.assertNotEqual(result.returncode,0);self.assertIn('Commit product source first',result.stderr)


if __name__=='__main__':unittest.main()
