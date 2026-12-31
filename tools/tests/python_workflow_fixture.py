"""Construction, execution and process-boundary support for native Python DAGs."""
import hashlib
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys

from current_cli import build_current_example
from store_fixtures import database
from trusted_builder_fixture import TrustedBuilderFixture

ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / 'profiles/candidates/builder-linux.json'


class PythonWorkflowFixture(TrustedBuilderFixture):

    def argv(self,mode,trust=True):
        return getattr(self,'network_prefix',[])+super().argv(mode,trust)

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.workflow_driver = build_current_example(ROOT, 'flow-runtime', 'python_workflow', release=True)

    def construct(self,failed=False,control=False,source=None):
        self.authoring_source(source if source is not None else '''from pathlib import Path
from rflow import DAG,task
@task
def produce():
    Path(TASK_MARKER).open('a').write('produce\\n')
    return '''+('object()' if failed else '7')+'''
@task
def consume(value):
    Path(TASK_MARKER).open('a').write('consume:'+str(value)+'\\n')
    return value+1
with DAG('native') as workflow:
    consume(produce())
''')
        if control:
            text=self.source.read_text().replace('def consume(value):','def consume():').replace("'consume:'+str(value)+'\\n'","'consume:control\\n'").replace('return value+1','return 8').replace('consume(produce())','first=produce()\n    second=consume()\n    first >> second')
            self.source.write_text(text)
        result=self.call(hold_owner_clock=True);self.assertEqual(result.returncode,0,result.stderr);receipt=json.loads(result.stdout)['receipt']
        with database(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True) as connection:
            workspace,incarnation=connection.execute('SELECT workspace_id,incarnation FROM workspace_header').fetchone()
        self.command={'schema_version':1,'command_id':'command:r128:'+'9'*32,'workspace':workspace,'operation':'run_workflow',
            'arguments':{'construction_id':receipt['intent_id'],'construction_request_digest':receipt['request_digest']},
            'profile_id':json.loads(self.profile.read_text())['profile_id'],'trust_grants':[],'expected_incarnation':incarnation}
        self.source.unlink();self.workflow_input=self.root/'workflow.json'
        self.workflow_input.write_text(json.dumps({'command':self.command,'interpreter':sys.executable}))

    def run_workflow(self,mode='run',interpreter=None):
        if interpreter:self.workflow_input.write_text(json.dumps({'command':self.command,'interpreter':interpreter}))
        env={'PATH':'/nonexistent','HOME':str(self.root)} if mode=='inspect' else None
        # A budget-expiry proof moves the driver's bound invocation clock by
        # the milliseconds this file holds instead of sleeping past a budget.
        if getattr(self,'clock_advance',None) is not None:
            env=dict(os.environ if env is None else env,PYTHON_WORKFLOW_CLOCK_ADVANCE=str(self.clock_advance))
        result=subprocess.run(getattr(self,'network_prefix',[])+[str(self.workflow_driver),mode,str(self.workspace),str(self.profile),str(self.workflow_input)],
            env=env,capture_output=True,text=True)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def paused(self,mode):
        process=subprocess.Popen([str(self.workflow_driver),mode,str(self.workspace),str(self.profile),str(self.workflow_input)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None:process.kill()
            process.communicate()
        self.addCleanup(cleanup);self.assertTrue(select.select([process.stdout],[],[])[0])
        line=process.stdout.readline();self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing boundary')
        return process,json.loads(line)

    def offline_source(self):
        listener=socket.socket();self.addCleanup(listener.close)
        listener.bind(('127.0.0.1',0));listener.listen(4)
        port=listener.getsockname()[1]
        self.host_port=port;self.host_listener=listener
        with socket.create_connection(('127.0.0.1',port)):pass
        connection,_=listener.accept();connection.close()
        self.network_log=self.root/'network-observations.jsonl'
        self.host_network=os.readlink('/proc/self/ns/net')
        self.observations.append({'case':self.id(),'host_loopback_positive_control':'CONNECTED','port':port,'host_namespace':self.host_network})
        return f'''import errno,json,os,socket
from pathlib import Path
from rflow import DAG,task
def probe(phase):
    namespace=os.readlink('/proc/self/ns/net')
    with socket.socket() as channel:
        channel.settimeout(1)
        code=channel.connect_ex(('127.0.0.1',{port}))
    observation=dict(phase=phase,namespace=namespace,loopback_errno=code,interfaces=sorted(name for _,name in socket.if_nameindex()))
    with Path({str(self.network_log)!r}).open('a') as stream:stream.write(json.dumps(observation)+'\\n')
    if code==0 or namespace=={self.host_network!r}:raise RuntimeError('NETWORK_DENIAL_NOT_ESTABLISHED')
    if code not in (errno.ENETUNREACH,errno.ECONNREFUSED,errno.EHOSTUNREACH):raise RuntimeError('UNEXPECTED_NETWORK_FAILURE')
    with socket.socket() as channel:
        channel.settimeout(1)
        external=channel.connect_ex(('192.0.2.1',9))
    if external!=errno.ENETUNREACH:raise RuntimeError('EXTERNAL_ROUTE_NOT_DENIED')
    with Path({str(self.network_log)!r}).open('a') as stream:stream.write(json.dumps(dict(phase=phase,external_errno=external))+'\\n')
probe('import')
@task
def produce():
    probe('produce')
    return 7
@task
def consume(value):
    probe('consume')
    return value+1
with DAG('offline') as workflow:
    consume(produce())
'''

    def isolate_network(self):
        helper=json.loads((ROOT/'contracts/namespace-helper.json').read_text())
        self.assertEqual(hashlib.sha256(Path(helper['path']).read_bytes()).hexdigest(),helper['sha256'])
        self.network_prefix=[helper['path'],'--user','--map-root-user','--net','--']
        self.observations.append({'case':self.id(),'network_prefix':self.network_prefix,'helper_sha256':helper['sha256']})
