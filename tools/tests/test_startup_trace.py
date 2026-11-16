"""Independent own-child Linux startup syscall controls, never latency samples."""
import json
import importlib.util
import os
import signal
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class StartupTraceBoundary(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/flow'
        spec=importlib.util.spec_from_file_location('rustflow_linux_startup_observer',ROOT/'benchmarks/startup/linux_trace.py')
        module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
        cls.observe=staticmethod(module.observe)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_STARTUP_TRACE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep trace packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'OWN_CHILD_LINUX_X86_64_SYSCALL_ENTRY_OBSERVATIONS',
                    'traces':cls.observations},stream,indent=2); stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='startup-trace-',dir=ROOT/'target'); self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)
        (self.root/'.localflow').symlink_to('.localflow')
        os.mkfifo(self.root/'cloud.fifo')
        self.env={'PATH':'/nonexistent','HOME':str(self.root),'AWS_CONFIG_FILE':str(self.root/'cloud.fifo'),
            'GOOGLE_APPLICATION_CREDENTIALS':str(self.root/'cloud.fifo')}

    def trace(self, args, **limits):
        protected=limits.pop('protected_root',self.root)
        report=self.observe(args,cwd=self.root,env=self.env,protected_root=protected,**limits)
        self.observations.append({'test':self.id(),**report})
        self.assertTrue(report['cleanup']['all_known_pids_reaped'],report)
        self.assertTrue(report['cleanup']['root_pidfd_dead'],report)
        self.assertTrue(report['cleanup']['output_eof'],report)
        return report

    def test_own_child_trace_observes_the_real_native_exec_and_exit(self):
        report=self.trace([str(self.binary),'version','--json'])
        self.assertEqual(report['status'],'OBSERVED',report)
        self.assertEqual(report['exit_code'],0,report)
        self.assertEqual(report['target_exec_events'],1)
        self.assertGreater(report['syscall_entries'],0)
        self.assertEqual(report['network_attempts'],0)
        self.assertEqual(report['task_creation_attempts'],0)
        self.assertEqual(report['protected_path_attempts'],0)
        self.assertIn('Rustflow',report['stdout'])

    def test_all_help_version_modes_have_no_heavy_syscall_entries(self):
        for operation in ('help','--help','version','--version'):
            for options in ([],['--json'],['--json','--startup-observation'],
                            ['--json','--startup-observation','--no-startup-timing']):
                with self.subTest(operation=operation,options=options):
                    report=self.trace([str(self.binary),operation,*options])
                    self.assertEqual(report['status'],'OBSERVED',report)
                    self.assertEqual(report['exit_code'],0,report)
                    for count in ('network_attempts','task_creation_attempts','secondary_exec_attempts','protected_path_attempts'):
                        self.assertEqual(report[count],0,report)
                    self.assertEqual(len(report['cleanup']['known_pids']),1)
                    self.assertEqual(report['stderr'],'')

    def test_network_negative_control_is_seen_before_network_effect(self):
        report=self.trace([sys.executable,'-B','-I','-S','-c','import socket; socket.socket()'])
        self.assertEqual(report['error'],'NETWORK_ENTRY',report)
        self.assertEqual(report['network_attempts'],1)
        self.assertEqual(report['intervention'],'KILLED_BEFORE_SYSCALL_EXECUTION')
        self.assertEqual(report['exit_code'],-9)

    def test_task_creation_negative_control_cannot_escape_or_create_a_marker(self):
        marker=self.root/'escaped-marker'
        code=f'import os; os.fork(); os.open({str(marker)!r},os.O_WRONLY|os.O_CREAT,0o600)'
        report=self.trace([sys.executable,'-B','-I','-S','-c',code])
        self.assertEqual(report['error'],'TASK_CREATION_ENTRY',report)
        self.assertEqual(report['task_creation_attempts'],1)
        self.assertFalse(marker.exists()); self.assertEqual(len(report['cleanup']['known_pids']),1)

    def test_secondary_exec_negative_control_does_not_replace_the_observed_image(self):
        code=f'import os; os.execv({sys.executable!r},[{sys.executable!r},"-B","-I","-S","-c","pass"])'
        report=self.trace([sys.executable,'-B','-I','-S','-c',code])
        self.assertEqual(report['error'],'SECONDARY_EXEC_ENTRY',report)
        self.assertEqual(report['secondary_exec_attempts'],1); self.assertEqual(report['target_exec_events'],1)

    def test_protected_path_negative_control_includes_proc_and_local_symlink_aliases(self):
        for path in (str(self.root/'cloud.fifo'),'/proc/self/cwd/cloud.fifo'):
            with self.subTest(path=path):
                report=self.trace([sys.executable,'-B','-I','-S','-c',f'import os; os.open({path!r},os.O_RDONLY)'])
                self.assertEqual(report['error'],'PROTECTED_PATH_ENTRY',report)
                self.assertEqual(report['protected_path_attempts'],1)
        protected=self.root/'protected'; protected.mkdir(); os.mkfifo(protected/'secret.fifo')
        alias=self.root/'outside-alias'; alias.symlink_to(protected/'secret.fifo')
        report=self.trace([sys.executable,'-B','-I','-S','-c',f'import os; os.open({str(alias)!r},os.O_RDONLY)'],
            protected_root=protected)
        self.assertEqual(report['error'],'PROTECTED_PATH_ENTRY',report)
        self.assertEqual(report['files'][-1]['resolved_local'],str(protected/'secret.fifo'))

    def test_observer_resource_and_deadline_failures_are_explicit_and_reaped(self):
        report=self.trace([str(self.binary),'version'],max_stops=1)
        self.assertEqual(report['error'],'TRACE_STOP_LIMIT',report)
        report=self.trace([str(self.binary),'version'],output_cap=32)
        self.assertEqual(report['error'],'OUTPUT_LIMIT',report)
        self.assertLessEqual(len(bytes.fromhex(report['stdout_hex'])),32)
        self.assertGreater(report['stdout_discarded_bytes'],0)
        report=self.trace([sys.executable,'-B','-I','-S','-c','import time; time.sleep(5)'],timeout=0.05)
        self.assertEqual(report['error'],'TRACE_DEADLINE',report)

    def test_path_read_at_an_unmapped_page_boundary_does_not_overread(self):
        code='''import ctypes, mmap, os
page=os.sysconf("SC_PAGE_SIZE")
region=mmap.mmap(-1,2*page)
address=ctypes.addressof((ctypes.c_char*1).from_buffer(region))
region[page-10:page]=b"/dev/null\\0"
libc=ctypes.CDLL(None,use_errno=True)
libc.munmap.argtypes=[ctypes.c_void_p,ctypes.c_size_t]
assert libc.munmap(address+page,page)==0
libc.open.argtypes=[ctypes.c_char_p,ctypes.c_int]
fd=libc.open(ctypes.cast(address+page-10,ctypes.c_char_p),os.O_RDONLY)
assert fd>=0
os.close(fd)
region.close()
'''
        report=self.trace([sys.executable,'-B','-I','-S','-c',code])
        self.assertEqual(report['status'],'OBSERVED',report)
        self.assertEqual(report['exit_code'],0,report)
        self.assertTrue(any(row['path']=='/dev/null' for row in report['files']))

    def test_observer_parent_loss_kills_and_reaps_the_traced_child(self):
        command=[sys.executable,'-B','-I','-S',str(ROOT/'tests/fixtures/process_tree/startup_trace_parent_loss.py'),str(self.root)]
        result=subprocess.run(command,cwd=self.root,env=self.env,capture_output=True,text=True,timeout=15)
        self.observations.append({'test':self.id(),'role':'OBSERVER_PARENT_LOSS_WITNESS',
            'argv':command,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        self.assertEqual(report['observer_exit_code'],-9)
        self.assertEqual(report['target_exit_code'],-9)
        self.assertTrue(report['target_pidfd_dead']); self.assertTrue(report['target_reaped_by_subreaper'])

    def test_auto_reaping_sigchld_mode_is_refused_before_fork(self):
        previous=signal.signal(signal.SIGCHLD,signal.SIG_IGN)
        try:report=self.observe([str(self.binary),'version'],cwd=self.root,env=self.env,protected_root=self.root)
        finally:signal.signal(signal.SIGCHLD,previous)
        self.observations.append({'test':self.id(),**report})
        self.assertEqual(report['status'],'BLOCKED')
        self.assertEqual(report['error'],'TRACER_SIGCHLD_NOT_DEFAULT')
        self.assertNotIn('pid',report)
        self.assertEqual(report['cleanup']['known_pids'],[])
