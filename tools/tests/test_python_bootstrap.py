"""Real isolated bootstrap peers; synthetic bindings confer no task authority."""
import hashlib
import array
import ast
import fcntl
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
from worker_source import worker_source
from process_waits import wait_for_pidfds
CAPABILITY = 'bootstrap.shutdown.v1'
BINDING = dict(channel_id='channel:r128:'+'1'*32, incarnation='incarnation:r128:'+'2'*32,
               owner_generation='1', run_id='run:r128:'+'3'*32, attempt_id='attempt:r128:'+'4'*32,
               segment_id='segment:r128:'+'5'*32, task_path='group/task')
PROFILE = 'profile:sha256:'+'6'*64


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()


def envelope(kind, fields, sequence=0):
    body = canonical([BINDING['channel_id'],'PARENT_TO_WORKER',str(sequence)])
    preimage = b'localflow\0'+struct.pack('>HH',1,7)+b'message'+struct.pack('>Q',len(body))+body
    return dict(BINDING,major=1,minor=0,type=kind,sequence=str(sequence),
                message_id='message:sha256:'+hashlib.sha256(preimage).hexdigest(),
                payload={'tag':'map','entries':fields})


def accept(capability=CAPABILITY):
    return envelope('ACCEPT',dict(selected_minor={'tag':'int','decimal':'0'},
        capabilities={'tag':'list','items':[{'tag':'text','value':capability}]},
        profile_id={'tag':'text','value':PROFILE}))


class BootstrapPeer(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = worker_source('sdk_handle.py', 'framing.py', 'bootstrap.py')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='bootstrap-',dir=ROOT/'target')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.marker = self.root/'unexpected-import'
        for module in ['json','socket','sitecustomize','usercustomize']:
            (self.root/f'{module}.py').write_text(f'open({str(self.marker)!r},"w").write("imported")\nraise RuntimeError("untrusted module")\n')

    def start(self, task=None, executor_fd=None):
        parent,child = socket.socketpair()
        self.addCleanup(parent.close)
        process = subprocess.Popen([sys.executable,'-I','-S','-c',self.source],stdin=child,
            stdout=subprocess.PIPE,stderr=subprocess.PIPE,cwd=self.root,
            env=dict(os.environ,PYTHONPATH=str(self.root),RF_BOOTSTRAP_CANARY='not-protocol-data'))
        child.close()
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        initial={'binding':BINDING,'challenge':'abcdefghijklmnopqrstuvwxABCDEFGH','profile_id':PROFILE}
        if task is not None: initial['task']=task
        self.send(parent,initial)
        if executor_fd is not None:
            parent.sendmsg([b'S'],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,array.array('i',[executor_fd]))])
        hello = self.receive(parent)
        self.assertEqual(hello['type'],'HELLO')
        self.assertEqual(hello['payload']['entries']['challenge_response'],
                         {'tag':'bytes','base64url':'abcdefghijklmnopqrstuvwxABCDEFGH'})
        self.assertEqual(hello['payload']['entries']['worker_build_id']['value'],
                         'sha256:'+hashlib.sha256(self.source.encode()).hexdigest())
        self.assertNotIn('not-protocol-data',json.dumps(hello))
        self.assertFalse(self.marker.exists())
        return process,parent

    def send(self, peer, value):
        raw = canonical(value)
        peer.sendall(struct.pack('>I',len(raw))+raw)

    def receive(self, peer):
        def exact(length):
            data = b''
            while len(data) < length:
                part = peer.recv(length-len(data))
                self.assertTrue(part,'unexpected bootstrap EOF')
                data += part
            return data
        length, = struct.unpack('>I',exact(4))
        self.assertLessEqual(length,16384)
        return json.loads(exact(length))


class IsolatedBootstrap(BootstrapPeer):
    def test_real_isolation_then_accept_and_shutdown_without_task_import(self):
        negative = subprocess.run([sys.executable,'-c','import socket'],cwd=self.root,
            capture_output=True,text=True)
        self.assertNotEqual(negative.returncode,0)
        self.assertTrue(self.marker.exists(),'shadow-module negative control must execute')
        self.marker.unlink()
        process,peer = self.start()
        self.send(peer,accept())
        self.send(peer,envelope('SHUTDOWN',{'reason':{'tag':'text','value':'probe complete'}},1))
        stdout,stderr = process.communicate()
        self.assertEqual(process.returncode,0,stderr)
        self.assertEqual(stdout,b'')
        self.assertFalse(self.marker.exists())

    def test_parent_loss_while_waiting_for_accept_ends_worker(self):
        # No worker timer bounds the wait; parent loss arrives as end of file.
        process,peer = self.start()
        peer.close()
        stdout,stderr = process.communicate()
        self.assertEqual(process.returncode,125,stderr)
        self.assertEqual(stdout,b'')
        self.assertFalse(self.marker.exists())

    def test_wrong_binding_version_sequence_and_unknown_capability_reject(self):
        variants = [dict(accept(),owner_generation='2'),dict(accept(),channel_id='channel:r128:'+'9'*32),
                    dict(accept(),minor=1),dict(accept(),major=True),dict(accept(),sequence='1'),
                    dict(accept(),sequence=str(2**64)),dict(accept(),extra=True),
                    accept('unknown.capability'),dict(accept(),type='EXECUTE_PERMISSION')]
        for frame in variants:
            with self.subTest(frame=frame):
                process,peer = self.start()
                self.send(peer,frame)
                stdout,stderr = process.communicate()
                self.assertEqual(process.returncode,125,stderr)
                self.assertEqual(stdout,b'')
                self.assertFalse(self.marker.exists())
                peer.close()

    def test_oversize_truncated_and_duplicate_frames_reject(self):
        duplicate = b'{"major":1,"major":1}'
        for raw in [struct.pack('>I',16385),struct.pack('>I',10)+b'{',struct.pack('>I',len(duplicate))+duplicate]:
            with self.subTest(raw=raw):
                process,peer = self.start()
                peer.sendall(raw)
                peer.shutdown(socket.SHUT_WR)
                stdout,stderr = process.communicate()
                self.assertEqual(process.returncode,125,stderr)
                self.assertEqual(stdout,b'')
                self.assertFalse(self.marker.exists())

    def test_mismatched_ast_is_rejected_after_permission_but_before_source_import(self):
        # Synthetic parent fixture tests the worker predicate, not store authority.
        text=lambda value:{'tag':'text','value':value}
        inputs={'tag':'map','entries':{}}
        fields={'committed_permit_id':text('command:r128:'+'7'*32),'plan_id':text('plan:sha256:'+'8'*64),
            'definition_id':text('definition:sha256:'+'9'*64),'environment_id':text('environment:sha256:'+'a'*64),'input_bindings':inputs}
        source=f'open({str(self.marker)!r},"w").write("must not import")\ndef run(context): pass\n'
        digest='sha256:'+hashlib.sha256(source.encode()).hexdigest()
        task={'source_record':{'schema_version':1,'record_type':'source_snapshot','record_id':'source_snapshot:sha256:'+'b'*64,
            'payload':{'language':'python','encoding':'UTF-8','original_digest':digest,'source_blob':digest,
                'byte_count':str(len(source.encode())),'capture_policy_id':'policy:sha256:'+'c'*64}},'source_utf8':source,
            'implementation_identity':'fingerprint:sha256:'+'d'*64,
            'implementation_descriptor':{'kind':'PYTHON_AST_V1','interpreter_identity':'fingerprint:sha256:'+'e'*64,'ast_digest':'sha256:'+'0'*64},
            'callable':{'module':'rustflow_captured','qualname':'run'},'input_bindings':inputs,'configuration':inputs,
            'permission':{'tag':'map','entries':fields}}
        raw=canonical(task['source_record']['payload']); domain=b'source_snapshot'
        preimage=b'localflow\0'+struct.pack('>HH',1,len(domain))+domain+struct.pack('>Q',len(raw))+raw
        task['source_record']['record_id']='source_snapshot:sha256:'+hashlib.sha256(preimage).hexdigest()
        executor=(ROOT/'python/rflow/_worker/values.py').read_bytes()+b'\n'+(ROOT/'python/rflow/_worker/task.py').read_bytes()
        fd=os.memfd_create('ast-boundary-executor',os.MFD_CLOEXEC|os.MFD_ALLOW_SEALING)
        self.addCleanup(os.close,fd);os.write(fd,executor);fcntl.fcntl(fd,1033,0x0f)
        digest='sha256:'+hashlib.sha256(executor).hexdigest()
        task['executor']={'source_handle':{'sha256':digest,'size_bytes':len(executor)},'source_digest':digest}
        for matched in (False,True):
            with self.subTest(matched=matched):
                descriptor=task['implementation_descriptor']
                descriptor['ast_digest']='sha256:'+hashlib.sha256(ast.dump(ast.parse(source),annotate_fields=True,include_attributes=False).encode()).hexdigest() if matched else 'sha256:'+'0'*64
                raw=canonical(descriptor);domain=b'fingerprint'
                preimage=b'localflow\0'+struct.pack('>HH',1,len(domain))+domain+struct.pack('>Q',len(raw))+raw
                task['implementation_identity']='fingerprint:sha256:'+hashlib.sha256(preimage).hexdigest()
                process,peer=self.start(task,executor_fd=fd)
                self.send(peer,accept('task.literal.v1'))
                self.assertFalse(self.marker.exists())
                self.send(peer,envelope('EXECUTE_PERMISSION',fields,1))
                if matched:self.assertEqual(self.receive(peer)['type'],'COMPLETION_PROPOSED')
                stdout,stderr=process.communicate()
                self.assertEqual(process.returncode,0 if matched else 125,stderr)
                self.assertEqual(stdout,b'');self.assertEqual(self.marker.exists(),matched)


NATIVE_TASK = {'native_resolve': {}, 'executor': {'source_utf8': '', 'source_digest': ''}}
# A stand-in named host: it spawns the worker on its main thread, reports the
# worker's pid, and blocks without ever reading or closing the control socket.
HOST = '''import os, subprocess, sys
control = int(sys.argv[2])
worker = subprocess.Popen([sys.executable, "-I", "-S", "-c", sys.argv[1]], stdin=control,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
os.close(control)
print(worker.pid, flush=True)
os.read(0, 1)
'''


class NamedParentDeath(BootstrapPeer):
    def initial(self, **fields):
        return dict(binding=BINDING, challenge='abcdefghijklmnopqrstuvwxABCDEFGH', profile_id=PROFILE, **fields)

    def launch(self, initial):
        parent, child = socket.socketpair()
        self.addCleanup(parent.close)
        process = subprocess.Popen([sys.executable, '-I', '-S', '-c', self.source], stdin=child,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=self.root)
        child.close()
        self.send(parent, initial)
        return process, parent

    def test_parent_pid_is_required_exactly_for_the_ungated_named_launch(self):
        wrong = os.getppid()
        for name, initial in [
            ('named-missing', self.initial(task=NATIVE_TASK)),
            ('named-not-parent', self.initial(task=NATIVE_TASK, parent_pid=wrong)),
            ('named-not-int', self.initial(task=NATIVE_TASK, parent_pid=str(os.getpid()))),
            ('named-init', self.initial(task=NATIVE_TASK, parent_pid=1)),
            ('startup', self.initial(parent_pid=os.getpid())),
            ('literal', self.initial(task={'executor': {}}, parent_pid=os.getpid())),
        ]:
            with self.subTest(name):
                process, peer = self.launch(initial)
                # Refused before HELLO and before any descriptor or task code.
                self.assertEqual(peer.recv(1), b'')
                stdout, stderr = process.communicate()
                self.assertEqual(process.returncode, 125, stderr)
                self.assertIn(b'BOOTSTRAP_PROTOCOL_REJECTED', stderr)
                self.assertEqual(stdout, b'')
                self.assertFalse(self.marker.exists())

    def test_named_worker_dies_with_its_spawning_host_while_the_channel_stays_open(self):
        parent, child = socket.socketpair()
        self.addCleanup(parent.close)
        host = subprocess.Popen([sys.executable, '-I', '-S', '-c', HOST, self.source, str(child.fileno())],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, pass_fds=(child.fileno(),),
                                cwd=self.root)
        child.close()
        def cleanup():
            if host.poll() is None:
                host.kill()
            host.communicate()
        self.addCleanup(cleanup)
        worker = int(host.stdout.readline())
        handle = os.pidfd_open(worker)
        self.addCleanup(os.close, handle)
        self.send(parent, self.initial(task=NATIVE_TASK, parent_pid=host.pid))
        # HELLO follows the prctl and the parent check.
        hello = self.receive(parent)
        self.assertEqual(hello['payload']['entries']['capabilities']['items'],
                         [{'tag': 'text', 'value': 'task.native-resolve.v1'}])
        # The worker now waits for ACCEPT on a socket this test keeps open, so
        # no end of file reaches it: only the parent-death signal can end it.
        host.kill()
        host.wait()
        wait_for_pidfds([handle])
        self.assertFalse(self.marker.exists())
