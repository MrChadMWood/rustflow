"""Actual public native frontend lifecycle boundaries; observer-on, not timing."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import sys

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools'))
from frontend_faults import observe
from wall_clock_profile import bound_profile, wall_clock_incidental, wall_clock_subject
PROFILE=ROOT/'profiles/candidates/builder-linux.json'
spec=importlib.util.spec_from_file_location('frontend_startup_observer',ROOT/'benchmarks/startup/linux_trace.py')
startup=importlib.util.module_from_spec(spec);spec.loader.exec_module(startup)


# Helper loss and reap oracles, not elapsed time: bind the candidate with only
# its wall-clock lifetimes raised (wall_clock_profile.py). The hold-helper
# cases end at the candidate deadline, so they keep it.
@wall_clock_incidental
class FrontendLoss(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli','--bin', 'rflow'],cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/rflow';cls.observations=[]

    def setUp(self):
        temp=tempfile.TemporaryDirectory(prefix='frontend-loss-',dir=ROOT/'target');self.addCleanup(temp.cleanup)
        self.root=Path(temp.name);self.protected=self.root/'canary';self.protected.mkdir()
        # Outside the root, whose exact contents the cases check.
        profiles=tempfile.TemporaryDirectory(prefix='frontend-loss-profile-',dir=ROOT/'target');self.addCleanup(profiles.cleanup)
        self.profile=bound_profile(self,PROFILE,profiles.name)
        self.source=self.root/'input.yaml';self.source.write_text('schema_version: 1\ndag_id: report\nsteps: {report: {python: unavailable.module:generate}}\n')
        self.argv=[str(self.binary),'validate-yaml',str(self.source),'--profile',str(self.profile),'--candidate-profile','--json']

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FRONTEND_LOSS_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='NATIVE_FRONTEND_LIFECYCLE_OBSERVER_ON',observations=cls.observations),stream,indent=2);stream.write('\n')

    def test_real_native_helper_reaches_observed_private_body_boundary(self):
        report=self.run_case()
        self.assertEqual(report['cut']['boundary'],'HELPER_INPUT_HEADER_ENTRY')
        self.assertEqual(report['root_exit_code'],0);self.assertEqual(json.loads(report['stdout'])['operation_status'],'OK')
        self.assertTrue(report['native_parent_reaps']);self.assertTrue(report['native_parent_control_eof'])

    def run_case(self,mode='control',boundary='input',**bounds):
        descriptors=set(os.listdir('/proc/self/fd'));before=self.source.read_bytes()
        report=observe(self.argv,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},mode=mode,boundary=boundary,**bounds)
        self.observations.append(dict(case=self.id(),report=report))
        self.assertEqual(set(os.listdir('/proc/self/fd')),descriptors)
        self.assertEqual(self.source.read_bytes(),before);self.assertEqual(set(self.root.iterdir()),{self.source,self.protected})
        self.assertEqual(report['status'],'OBSERVED',report)
        self.assertTrue(report['cleanup']['all_known_terminal']);self.assertTrue(report['cleanup']['output_eof'])
        self.assertTrue(all(report['cleanup']['pidfd_dead'].values()));self.assertTrue(all(report['cleanup']['processes_absent'].values()))
        self.assertFalse(any(row['reason']=='OBSERVER_FAILURE_CLEANUP' for row in report['signals']),report)
        return report

    def test_helper_death_before_input_cannot_return_success(self):
        report=self.run_case('kill-helper');self.assertNotEqual(report['root_exit_code'],0)
        self.assertIn(json.loads(report['stdout'])['error']['code'],{'FRONTEND_HELPER_FAILED','FRONTEND_HELPER_IO'})
        self.assertEqual(report['cleanup']['terminal_waits'][str(report['helper_pid'])],-9)
        self.assertTrue(report['native_parent_control_eof']);self.assertTrue(report['native_parent_reaps'])

    def test_parent_death_kills_armed_helper_without_observer_helper_signal(self):
        report=self.run_case('kill-parent');self.assertEqual(report['stdout'],'');self.assertEqual(report['root_exit_code'],-9)
        self.assertEqual(report['cleanup']['terminal_waits'][str(report['helper_pid'])],-9)
        self.assertTrue(report['cut']['parent_death_set_success'])
        self.assertFalse(any(row['pid']==report['helper_pid'] for row in report['signals']))

    def test_parent_lost_before_native_entry_refuses_before_ready_or_input(self):
        report=self.run_case('kill-parent','exec');self.assertEqual(report['stdout'],'');self.assertEqual(report['root_exit_code'],-9)
        self.assertEqual(report['cleanup']['terminal_waits'][str(report['helper_pid'])],125)
        self.assertFalse(report['cut']['parent_death_set_success']);self.assertFalse(report['cut']['ready_write_success'])
        self.assertIn(report['observer_pid'],report['helper_parent_observations'])
        self.assertFalse(any(row['pid']==report['helper_pid'] for row in report['signals']))

    @wall_clock_subject
    def test_held_helper_deadline_observes_native_reap_and_channel_eof(self):
        report=self.run_case('hold-helper');self.assertEqual(json.loads(report['stdout'])['error']['code'],'DEADLINE_EXCEEDED')
        self.assertTrue(report['native_parent_kills']);self.assertTrue(report['native_parent_reaps'])
        self.assertTrue(report['native_parent_control_eof'],report)

    @wall_clock_subject
    def test_complete_response_is_not_accepted_before_helper_exit(self):
        report=self.run_case('hold-helper','exit')
        self.assertGreater(report['cut']['response_body_bytes_written'],0)
        self.assertEqual(report['cut']['response_body_bytes_written'],report['cut']['response_body_bytes_declared'])
        self.assertNotEqual(report['root_exit_code'],0);self.assertNotEqual(json.loads(report['stdout'])['operation_status'],'OK')
        self.assertTrue(report['native_parent_reaps']);self.assertTrue(report['native_parent_control_eof'],report)

    def test_parent_death_after_complete_response_still_kills_unexited_helper(self):
        report=self.run_case('kill-parent','exit');self.assertEqual(report['stdout'],'');self.assertEqual(report['root_exit_code'],-9)
        self.assertEqual(report['cleanup']['terminal_waits'][str(report['helper_pid'])],-9)
        self.assertFalse(any(row['pid']==report['helper_pid'] for row in report['signals']))

    @wall_clock_subject
    def test_asset_manifest_uses_the_same_observed_helper_cleanup_and_response_barrier(self):
        self.source.write_text('schema_version: 1\ndag_id: assets\nproducers:\n  produce:\n    callable: retained_tasks.produce\n    assets:\n      result: {namespace: demo, path: [answer]}\n')
        self.argv.append('--asset-workflow')
        control = self.run_case()
        self.assertEqual(json.loads(control['stdout'])['data']['status'],'ASSET_MANIFEST_VALIDATED')
        self.assertTrue(control['native_parent_reaps'] and control['native_parent_control_eof'])
        held = self.run_case('hold-helper','exit')
        self.assertGreater(held['cut']['response_body_bytes_written'],0)
        self.assertNotEqual(held['root_exit_code'],0)
        self.assertTrue(held['native_parent_reaps'] and held['native_parent_control_eof'])
        killed = self.run_case('kill-parent')
        self.assertEqual(killed['root_exit_code'],-9)
        self.assertEqual(killed['cleanup']['terminal_waits'][str(killed['helper_pid'])],-9)
        self.assertFalse(any(row['pid']==killed['helper_pid'] for row in killed['signals']))

    def test_observer_stop_failure_cleanup_is_not_subject_lifecycle_evidence(self):
        report=observe(self.argv,cwd=self.root,env={'PATH':'/nonexistent'},max_stops=1)
        self.observations.append(dict(case=self.id(),report=report))
        self.assertEqual(report['status'],'REJECTED');self.assertEqual(report['error'],'OBSERVER_STOP_LIMIT');self.assertIsNone(report['cut'])
        self.assertTrue(report['cleanup']['all_known_terminal']);self.assertTrue(report['cleanup']['output_eof'])
        self.assertTrue(any(row['reason']=='OBSERVER_FAILURE_CLEANUP' for row in report['signals']))

    def test_startup_observer_cannot_mislabel_required_ipc_as_helper_qualification(self):
        report=startup.observe(self.argv,cwd=self.root,env={'PATH':'/nonexistent'},protected_root=self.protected)
        self.observations.append(dict(case=self.id(),report=report))
        self.assertEqual(report['status'],'REJECTED');self.assertEqual(report['error'],'NETWORK_ENTRY')
        self.assertEqual(report['offending_syscall'],'socketpair');self.assertEqual(report['task_creation_attempts'],0)
