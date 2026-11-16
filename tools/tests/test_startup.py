"""Fresh native help/version controls; external syscall proof is a separate lane."""
import json
import os
import resource
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

ROOT=Path(__file__).resolve().parents[2]


def collect(process, timeout):
    timed_out=False
    try:
        try:stdout,stderr=process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out=True; process.kill(); stdout,stderr=process.communicate(timeout=5)
        return stdout,stderr,timed_out
    finally:
        if process.poll() is None:process.kill(); process.wait(timeout=5)


class StartupBoundary(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/flow'

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_STARTUP_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep startup packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'FRESH_PROCESS_POISONED_CONFIGURATION_CONTROLS',
                    'physical_syscall_observation':'NOT_RUN','samples':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='startup-',dir=ROOT/'target'); self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)
        (self.root/'.localflow').symlink_to('.localflow')
        self.poison=self.root/'cloud-config.fifo'; os.mkfifo(self.poison)
        self.env={'PATH':'/nonexistent','HOME':str(self.root),'XDG_CONFIG_HOME':str(self.root),
            'FLOW_WORKSPACE':str(self.root/'.localflow'),'LOCALFLOW_WORKSPACE':str(self.root/'.localflow'),
            'RUSTFLOW_WORKSPACE':str(self.root/'.localflow'),'AWS_CONFIG_FILE':str(self.poison),
            'AWS_SHARED_CREDENTIALS_FILE':str(self.poison),'GOOGLE_APPLICATION_CREDENTIALS':str(self.poison)}

    def invoke(self, args):
        before=resource.getrusage(resource.RUSAGE_CHILDREN)
        start=time.perf_counter_ns()
        command=[str(self.binary),*args]
        process=subprocess.Popen(command,cwd=self.root,env=self.env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        stdout,stderr,timed_out=collect(process,5)
        result=subprocess.CompletedProcess(command,process.returncode,stdout,stderr)
        wall=time.perf_counter_ns()-start; after=resource.getrusage(resource.RUSAGE_CHILDREN)
        self.observations.append({'argv':result.args,'wall_ns':wall,
            'cpu_user_ns':round((after.ru_utime-before.ru_utime)*1_000_000_000),
            'cpu_system_ns':round((after.ru_stime-before.ru_stime)*1_000_000_000),
            'cpu_definition':'RUSAGE_CHILDREN_DELTA_ROUNDED_TO_NS_NOT_PROCESS_TREE_PEAK',
            'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr,
            'pid':process.pid,'timed_out':timed_out,
            'regime':'UNCONTROLLED_FILESYSTEM_CACHE_FRESH_PROCESS','observer':'PYTHON_PARENT_MONOTONIC',
            'direct_child_reaped':process.poll() is not None})
        self.assertFalse(timed_out,'Startup timed out; killed/reaped outcome retained')
        return result

    def test_plain_and_json_baselines_remain_available_with_poisoned_configuration(self):
        for operation in ('help','version'):
            for options in ([],['--json']):
                with self.subTest(operation=operation,options=options):
                    result=self.invoke([operation,*options])
                    self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                    self.assertIn('Rustflow',result.stdout)
                    if options:self.assertNotIn('startup_observation',json.loads(result.stdout)['data'])

    def test_poisoned_fifo_is_an_actual_blocking_negative_control(self):
        command=[sys.executable,'-I','-S','-c',
            'import os,sys; print("opening-poison",flush=True); os.open(sys.argv[1],os.O_RDONLY)',str(self.poison)]
        process=subprocess.Popen(command,cwd=self.root,env=self.env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        stdout,stderr,timed_out=collect(process,0.5)
        self.observations.append({'role':'HARNESS_NEGATIVE_CONTROL_NOT_NATIVE_STARTUP','argv':command,
            'pid':process.pid,'exit_code':process.returncode,'stdout':stdout.decode(),'stderr':stderr.decode(),
            'timed_out':timed_out,'direct_child_reaped':process.poll() is not None})
        self.assertTrue(timed_out)
        self.assertIn(b'opening-poison',stdout)
        self.assertNotEqual(process.returncode,0)

    def test_diagnostic_flags_reject_before_any_workspace_command(self):
        for args in (['init','--json','--startup-observation','--workspace',str(self.root/'would-create'),
                      '--profile',str(self.poison),'--candidate-profile','--intent','command:r128:'+'a'*32],
                     ['help','--startup-observation'],
                     ['version','--json','--no-startup-timing'],
                     ['version','--json','--startup-observation','--startup-observation']):
            with self.subTest(args=args):
                result=self.invoke(args)
                self.assertNotEqual(result.returncode,0,result.stdout+result.stderr)
                self.assertEqual(set(path.name for path in self.root.iterdir()),{'.localflow','cloud-config.fifo'})

    def test_help_version_observation_does_not_touch_poisoned_workspace_or_cloud(self):
        before=set(self.root.iterdir())
        for operation in ('help','--help','version','--version'):
            with self.subTest(operation=operation):
                result=self.invoke([operation,'--json','--startup-observation'])
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                report=json.loads(result.stdout)['data']['startup_observation']
                self.assertEqual(report['scope'],'HELP_VERSION_DISPATCH_ONLY')
                counters=report['operation_counters']
                for name in ('workspace_opens','python_starts','network_calls','cloud_clients','async_pools','blocking_pools'):
                    self.assertEqual(counters[name],'0')
                self.assertEqual(counters['dispatches'],'1'); self.assertEqual(counters['essential_records'],'1')
                self.assertGreater(int(counters['essential_bytes']),0)
                self.assertLessEqual(int(counters['storage_bytes']),128)
                self.assertEqual(result.stderr,'')
                self.assertEqual(set(self.root.iterdir()),before)

    def test_optional_timing_off_keeps_essential_accounting(self):
        result=self.invoke(['version','--json','--startup-observation','--no-startup-timing'])
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        report=json.loads(result.stdout)['data']['startup_observation']
        self.assertFalse(report['timing_enabled']); self.assertIsNone(report['elapsed_ns'])
        self.assertEqual(report['operation_counters']['essential_records'],'1')

    def test_broken_terminal_output_is_io_failure_not_silent_success(self):
        reader,writer=os.pipe(); os.close(reader)
        command=[str(self.binary),'version','--json','--startup-observation']
        try:
            process=subprocess.Popen(command,cwd=self.root,env=self.env,stdout=writer,stderr=subprocess.PIPE)
        finally:os.close(writer)
        _,stderr,timed_out=collect(process,5)
        self.observations.append({'role':'NATIVE_BROKEN_OUTPUT_NEGATIVE_CONTROL','argv':command,
            'pid':process.pid,'exit_code':process.returncode,'stderr':stderr.decode(),'stdout_unavailable':True,
            'timed_out':timed_out,'direct_child_reaped':process.poll() is not None})
        self.assertFalse(timed_out)
        self.assertEqual(process.returncode,10)
