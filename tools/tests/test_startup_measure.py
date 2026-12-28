"""Real untraced startup pilot controls; no numeric performance acceptance."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from current_cli import build_current_cli
from process_waits import communicate_unless_blocked_on_fifo

ROOT=Path(__file__).resolve().parents[2]


class StartupMeasurement(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        # Optimized: the harness refuses to hash an executable above 128 MiB,
        # which an unoptimized flow exceeds.
        selected=os.environ.get('RUSTFLOW_STARTUP_TEST_BINARY')
        cls.binary=Path(selected).resolve(strict=True) if selected else build_current_cli(ROOT,release=True)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_STARTUP_MEASUREMENT_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep pilot packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'EXPLORATORY_UNTRACED_STARTUP_PILOTS','runs':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='startup-measure-tests-',dir=ROOT/'target')
        self.addCleanup(self.temporary.cleanup); self.root=Path(self.temporary.name)

    def module(self):
        spec=importlib.util.spec_from_file_location('rustflow_startup_measure',ROOT/'benchmarks/startup/measure.py')
        module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
        return module

    def test_real_native_pilot_retains_order_modes_and_cleanup_without_acceptance(self):
        module=self.module()
        # Room for every sample's full stdout: the help text outgrew the default 64 KiB total.
        report=module.run(self.binary,self.root,iterations=2,total_output_cap=16*16384)
        self.observations.append({'test':self.id(),**report})
        self.assertTrue(report['run_completed'],report)
        self.assertTrue(report['behavior_checks_passed'],report)
        self.assertEqual(report['acceptance_verdict'],'INCONCLUSIVE')
        self.assertFalse(report['performance_qualified'])
        self.assertEqual(len(report['samples']),16)
        self.assertEqual([row['sequence'] for row in report['samples']],list(range(16)))
        self.assertEqual({row['mode'] for row in report['samples']},{'plain','json','observation_off','observation_on'})
        for sample in report['samples']:
            self.assertEqual(sample['status'],'OBSERVED',sample)
            self.assertTrue(sample['cleanup']['reaped']); self.assertTrue(sample['cleanup']['pidfd_dead'])
            self.assertTrue(sample['cleanup']['output_eof'])
            self.assertGreater(sample['launch_through_reap_ns'],0)
            self.assertIsNotNone(sample['wait4'])
        self.assertTrue(report['fixture_cleanup']['removed'])
        self.assertFalse(Path(report['fixture_cleanup']['path']).exists())
        self.assertEqual(report['measurement']['tracing_enabled'],False)

    def fixture(self, body):
        path=self.root/'fixture-program'
        path.write_text(f'#!{sys.executable} -B\n'+body+'\n'); path.chmod(0o700)
        return path

    def test_nonzero_outcomes_are_retained_in_every_planned_slot(self):
        program=self.fixture('import sys; sys.exit(7)')
        report=self.module().run(program,self.root,iterations=1)
        self.observations.append({'test':self.id(),'role':'NONZERO_NEGATIVE_CONTROL',**report})
        self.assertTrue(report['run_completed']); self.assertFalse(report['behavior_checks_passed'])
        self.assertEqual(len(report['samples']),8)
        self.assertTrue(all(row['status']=='OPERATION_FAILED' and row['exit_code']==7 for row in report['samples']))
        self.assertTrue(all(row['cleanup']['reaped'] and row['cleanup']['pidfd_dead'] for row in report['samples']))

    def test_timeout_outcomes_are_killed_reaped_and_not_filtered(self):
        program=self.fixture('import time; time.sleep(5)')
        report=self.module().run(program,self.root,iterations=1,sample_timeout_ms=20)
        self.observations.append({'test':self.id(),'role':'DEADLINE_NEGATIVE_CONTROL',**report})
        self.assertEqual(len(report['samples']),8)
        self.assertFalse(report['behavior_checks_passed'])
        self.assertTrue(all(row['status']=='SAMPLE_DEADLINE' and row['exit_code']==-9 for row in report['samples']))
        self.assertTrue(report['fixture_cleanup']['removed'])

    def test_output_budget_loss_is_explicit_and_remaining_slots_are_not_run(self):
        report=self.module().run(self.binary,self.root,iterations=1,total_output_cap=32)
        self.observations.append({'test':self.id(),'role':'EVIDENCE_BUDGET_NEGATIVE_CONTROL',**report})
        self.assertEqual(report['samples'][0]['status'],'OUTPUT_LIMIT')
        self.assertEqual(len(bytes.fromhex(report['samples'][0]['stdout_hex'])),32)
        self.assertGreater(report['samples'][0]['stdout_discarded_bytes'],0)
        self.assertTrue(all(row['status']=='NOT_RUN' and row['reason']=='TOTAL_OUTPUT_CAP' for row in report['samples'][1:]))
        self.assertFalse(report['run_completed']); self.assertFalse(report['behavior_checks_passed'])
        self.assertTrue(report['fixture_cleanup']['removed'])

    def test_zero_exit_with_broken_essential_accounting_is_not_valid_measurement(self):
        result=subprocess.run([str(self.binary),'version','--json','--startup-observation','--no-startup-timing'],
            capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr)
        response=json.loads(result.stdout)
        response['data']['startup_observation']['operation_counters']['essential_records']='0'
        program=self.fixture('print('+repr(json.dumps(response))+')')
        report=self.module().run(program,self.root,iterations=1)
        self.observations.append({'test':self.id(),'role':'BROKEN_ESSENTIAL_RESPONSE_CONTROL',**report})
        selected=next(row for row in report['samples'] if row['operation']=='version' and row['mode']=='observation_off')
        self.assertEqual(selected['exit_code'],0)
        self.assertEqual(selected['status'],'RESPONSE_INVALID')
        self.assertEqual(selected['response_error'],'INVALID_ESSENTIAL_ACCOUNTING')
        self.assertFalse(report['behavior_checks_passed'])

    def test_invalid_profiles_have_no_fixture_side_effects(self):
        module=self.module(); before=set(self.root.iterdir())
        for changes in ({'iterations':0},{'iterations':33},{'iterations':True},{'iterations':1.5},
                        {'output_cap':0},{'total_output_cap':262145},{'run_timeout_ms':0}):
            with self.subTest(changes=changes):
                with self.assertRaisesRegex(ValueError,'INVALID_PILOT_PROFILE'):module.run(self.binary,self.root,**changes)
                self.assertEqual(set(self.root.iterdir()),before)

    def test_global_deadline_preserves_the_unattempted_suffix(self):
        program=self.fixture('import time; time.sleep(5)')
        report=self.module().run(program,self.root,iterations=1,run_timeout_ms=1)
        self.observations.append({'test':self.id(),'role':'GLOBAL_ADMISSION_DEADLINE_CONTROL',**report})
        self.assertEqual(len(report['samples']),8)
        self.assertTrue(any(row['status']=='NOT_RUN' for row in report['samples']))
        self.assertFalse(report['run_completed']); self.assertTrue(report['fixture_cleanup']['removed'])

    def test_cli_writes_a_pilot_once_and_does_not_overwrite_existing_evidence(self):
        destination=self.root/'pilot.json'
        command=[sys.executable,'-B',str(ROOT/'benchmarks/startup/measure.py'),'--binary',str(self.binary),
            '--scratch-parent',str(self.root),'--iterations','1','--out',str(destination)]
        first=subprocess.run(command,cwd=ROOT,capture_output=True,text=True)
        self.assertEqual(first.returncode,0,first.stdout+first.stderr)
        data=destination.read_bytes()
        second=subprocess.run(command,cwd=ROOT,capture_output=True,text=True)
        self.observations.append({'test':self.id(),'first_exit_code':first.returncode,'first_stdout':first.stdout,
            'repeated_exit_code':second.returncode,'repeated_stderr':second.stderr})
        self.assertNotEqual(second.returncode,0)
        self.assertEqual(destination.read_bytes(),data)

    def test_held_output_fd_retains_fixture_and_blocks_new_samples_until_external_reap(self):
        command=[sys.executable,'-B','-I','-S',str(ROOT/'tests/fixtures/process_tree/startup_measure_held_fd.py'),str(self.root)]
        result=subprocess.run(command,cwd=ROOT,capture_output=True,text=True)
        self.observations.append({'test':self.id(),'role':'HELD_FD_WITNESS','argv':command,
            'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout); measurement=data['measurement']; witness=data['witness']
        self.assertFalse(measurement['fixture_cleanup']['removed'])
        self.assertEqual(measurement['fixture_cleanup']['reason'],'SHUTDOWN_UNRESOLVED')
        statuses=[row['status'] for row in measurement['samples']]; held=statuses.index('SHUTDOWN_UNRESOLVED')
        self.assertTrue(all(status=='SAMPLE_DEADLINE' for status in statuses[:held]),statuses)
        self.assertTrue(all(status=='NOT_RUN' for status in statuses[held+1:]),statuses)
        self.assertTrue(witness['holder_reaped']); self.assertTrue(witness['holder_pidfd_dead'])
        self.assertEqual(witness['holder_exit_code'],-9)
        self.assertTrue(witness['retained_fixture_removed_after_reap'])

    def test_changed_executable_bytes_invalidate_the_recorded_binding(self):
        program=self.fixture('import sys\nwith open(__file__,"a") as stream:stream.write("# changed\\n")\nsys.exit(7)')
        report=self.module().run(program,self.root,iterations=1)
        self.observations.append({'test':self.id(),'role':'SOURCE_BINDING_NEGATIVE_CONTROL',**report})
        self.assertFalse(report['binary_binding_unchanged'])
        self.assertNotEqual(report['binary']['sha256'],report['binary_after']['sha256'])
        self.assertFalse(report['behavior_checks_passed'])

    def test_launch_errors_keep_slots_and_do_not_leave_a_returned_child(self):
        program=self.root/'invalid-executable'; program.write_bytes(b'not an executable image\n'); program.chmod(0o700)
        children=Path(f'/proc/self/task/{os.getpid()}/children')
        before=children.read_text().split()
        report=self.module().run(program,self.root,iterations=1)
        self.observations.append({'test':self.id(),'role':'LAUNCH_ERROR_NEGATIVE_CONTROL',**report})
        self.assertEqual(len(report['samples']),8)
        self.assertTrue(all(row['status']=='LAUNCH_FAILED' and row['pid'] is None for row in report['samples']))
        self.assertTrue(all(row['wait4'] is None for row in report['samples']))
        self.assertFalse(report['behavior_checks_passed']); self.assertTrue(report['fixture_cleanup']['removed'])
        self.assertEqual(children.read_text().split(),before)

    def test_cleanup_refuses_a_fifo_owner_marker_without_blocking_or_deleting_fixture(self):
        program=self.fixture('import os,sys\nos.unlink("fixture-owner")\nos.mkfifo("fixture-owner",0o600)\nsys.exit(7)')
        destination=self.root/'fifo-owner-report.json'
        command=[sys.executable,'-B',str(ROOT/'benchmarks/startup/measure.py'),'--binary',str(program),
            '--scratch-parent',str(self.root),'--iterations','1','--out',str(destination)]
        process=subprocess.Popen(command,cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        try:
            stdout,stderr,blocked=communicate_unless_blocked_on_fifo(process)
        finally:
            if process.poll() is None:process.kill(); process.wait()
        self.observations.append({'test':self.id(),'role':'FIFO_OWNER_MARKER_CONTROL','argv':command,
            'exit_code':process.returncode,'blocked_on_fifo':blocked,'stdout':stdout,'stderr':stderr,
            'observer_reaped':process.poll() is not None})
        self.assertFalse(blocked,'Cleanup blocked opening the FIFO ownership marker')
        self.assertNotEqual(process.returncode,0)
        report=json.loads(destination.read_text())
        self.assertFalse(report['fixture_cleanup']['removed'])
        self.assertEqual(report['fixture_cleanup']['reason'],'INVALID_FIXTURE_OWNER_MARKER')
        self.assertTrue(Path(report['fixture_cleanup']['path']).exists())
        self.assertFalse(report['behavior_checks_passed'])

    def test_cleanup_preserves_fixtures_with_nonregular_linked_or_wrong_owner_tokens(self):
        controls=[
            ('symlink','os.unlink("fixture-owner"); os.symlink("cloud.fifo","fixture-owner")','INVALID_FIXTURE_OWNER_MARKER'),
            ('directory','os.unlink("fixture-owner"); os.mkdir("fixture-owner")','INVALID_FIXTURE_OWNER_MARKER'),
            ('hardlink','os.link("fixture-owner","owner-alias")','INVALID_FIXTURE_OWNER_MARKER'),
            ('wrong-token','open("fixture-owner","wb").write(b"x"*32)','FIXTURE_OWNERSHIP_MISMATCH')]
        for name,body,reason in controls:
            with self.subTest(name=name):
                program=self.fixture('import os,sys\n'+body+'\nsys.exit(7)')
                report=self.module().run(program,self.root,iterations=1)
                self.observations.append({'test':self.id(),'role':'OWNER_MARKER_NEGATIVE_CONTROL','variant':name,**report})
                self.assertFalse(report['fixture_cleanup']['removed'])
                self.assertEqual(report['fixture_cleanup']['reason'],reason)
                self.assertTrue(Path(report['fixture_cleanup']['path']).exists())
                self.assertTrue(all(row['cleanup']['reaped'] and row['cleanup']['output_eof'] for row in report['samples']))
