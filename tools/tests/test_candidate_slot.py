"""Native-owned candidate slots preserve control budgets and native authority."""

import json
from pathlib import Path
import subprocess
import sys
import unittest

import test_builder_candidate_preflight as preflight
import test_source_cli as source_fixture
import test_asset_authoring as asset_fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = Path(__file__).resolve().parents[2]


class CandidateSlotCodec(unittest.TestCase):
    def probe(self, body):
        program = (
            "__name__='slot_probe'\n"
            + (ROOT / "python/rustflow_worker/sdk_handle.py").read_text()
            + "\n"
            + preflight.SOURCE
            + "\n"
            + preflight.COMMON
            + "\n"
            + body
        )
        result = subprocess.run(
            # Isolated mode ignores PYTHONDONTWRITEBYTECODE. Keep a relocated
            # interpreter's pinned standard-library tree unchanged.
            [sys.executable, "-I", "-B", "-S", "-c", program],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_budget_decode_payload_limits_and_pure_bulk_preparation(self):
        self.probe("""
limits=dict(bytes=65536,depth=32,nodes=4096,integer_digits=20)
description=dict(format=1,**{key:str(value) for key,value in limits.items()})
assert candidate_budget(description)==limits
for bad in (None,{},dict(description,format=True),dict(description,extra='1'),dict(description,bytes='0'),dict(description,bytes='01'),dict(description,depth='33'),dict(description,nodes=True)):
    expect(lambda:candidate_budget(bad),ValueError)
value={'definition':{},'source_map':{}}
raw=json.dumps(value,separators=(',',':')).encode()
exact=dict(bytes=len(raw),depth=1,nodes=5,integer_digits=20)
assert payload_bytes(value,exact)==raw
for field,value_limit in (('bytes',len(raw)-1),('depth',0),('nodes',4)):
    expect(lambda:payload_bytes(value,dict(exact,**{field:value_limit})),_ResourceLimit)
expect(lambda:payload_bytes({'definition':{'n':123},'source_map':{}},dict(limits,integer_digits=2)),_ResourceLimit)
expect(lambda:payload_bytes({'definition':{'n':2**53},'source_map':{}},limits),ValueError)
candidate=dict(major=1,kind='CANDIDATE',binding={},source_id='source',environment_id='environment',definition={'padding':'é'*10000},source_map={})
fd=os.memfd_create('slot',os.MFD_CLOEXEC|os.MFD_ALLOW_SEALING)
try:
    channel=session();remaining=channel.remaining
    frame,raw=prepare_candidate(channel,candidate,(fd,limits))
    assert isinstance(raw,memoryview) and raw.readonly
    assert os.fstat(fd).st_size==0 and channel.remaining==remaining and channel.socket.frames==[]
    response=json.loads(frame[4:]);assert response['kind']=='CANDIDATE_PAYLOAD_V1'
    assert response['payload']==dict(sha256='sha256:'+hashlib.sha256(raw).hexdigest(),size_bytes=len(raw))
    exhausted=session(1)
    expect(lambda:prepare_candidate(exhausted,candidate,(fd,limits)),_ResourceLimit)
    assert exhausted.remaining==1 and exhausted.socket.frames==[] and os.fstat(fd).st_size==0
    expect(lambda:prepare_candidate(channel,candidate,(fd,dict(limits,bytes=128))),_ResourceLimit)
    assert os.fstat(fd).st_size==0 and channel.socket.frames==[]
    write_candidate(fd,raw);assert fcntl.fcntl(fd,1034)&15==15
    os.lseek(fd,999999,os.SEEK_SET);assert os.pread(fd,len(raw),0)==raw
    channel.send_prepared(frame);assert channel.remaining==remaining-len(frame)
finally:os.close(fd)
""")

    def test_real_slot_descriptor_validation_and_cleanup(self):
        self.probe("""
import array,socket
def fds():return set(os.listdir('/proc/self/fd'))
for mode in ('valid','nonempty','partial_seals','readonly','pipe','wrong_marker','extra','credentials','truncated'):
    parent,child=socket.socketpair();fd=os.memfd_create('slot',os.MFD_CLOEXEC|os.MFD_ALLOW_SEALING);owned=[fd]
    try:
        if mode=='nonempty':os.write(fd,b'x')
        if mode=='partial_seals':fcntl.fcntl(fd,1033,4)
        if mode=='readonly':fd=os.open('/proc/self/fd/'+str(fd),os.O_RDONLY);owned.append(fd)
        if mode=='pipe':
            fd,writer=os.pipe();owned.extend((fd,writer))
        if mode=='credentials':child.setsockopt(socket.SOL_SOCKET,socket.SO_PASSCRED,1)
        rights=[fd]*32 if mode=='truncated' else [fd,fd] if mode=='extra' else [fd]
        before=fds()
        parent.sendmsg([b'X' if mode=='wrong_marker' else b'S'],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,array.array('i',rights))])
        if mode=='valid':
            received=receive_candidate_slot(child);assert not os.get_inheritable(received);os.close(received)
        else:
            try:receive_candidate_slot(child)
            except (ValueError,OSError):pass
            else:raise AssertionError(mode)
        assert fds()==before,mode
    finally:
        for descriptor in owned:os.close(descriptor)
        parent.close();child.close()
""")

    def test_slot_lifetime_short_writes_and_unused_inline_cleanup(self):
        self.probe("""
import array,socket
limits=dict(format=1,bytes='65536',depth='32',nodes='4096',integer_digits='20')
for fail in (False,True):
    parent,child=socket.socketpair();fd=os.memfd_create('owned-slot',os.MFD_CLOEXEC|os.MFD_ALLOW_SEALING)
    channel=session();channel.socket=child
    parent.sendmsg([b'S'],[(socket.SOL_SOCKET,socket.SCM_RIGHTS,array.array('i',[fd]))])
    received=None
    try:
        try:
            with candidate_output(channel,limits) as slot:
                received=slot[0];assert channel.remaining==TOTAL-1
                if fail:raise RuntimeError('ordinary construction failed')
        except RuntimeError:assert fail
        expect(lambda:os.fstat(received),OSError)
        assert os.fstat(fd).st_size==0
    finally:os.close(fd);parent.close();child.close()
channel=session(0)
with candidate_output(channel,None) as slot:assert slot is None
assert channel.remaining==0 and channel.socket.frames==[]
fd=os.memfd_create('short-write',os.MFD_CLOEXEC|os.MFD_ALLOW_SEALING);original=os.pwrite;calls=[0]
def short_write(target,raw,offset):
    assert isinstance(raw,memoryview) and raw.readonly
    calls[0]+=1
    if calls[0]==1:raise InterruptedError()
    return original(target,raw[:2],offset)
try:
    os.pwrite=short_write;write_candidate(fd,b'complete');assert os.pread(fd,8,0)==b'complete'
    assert calls[0]==5 and fcntl.fcntl(fd,1034)&15==15
finally:os.pwrite=original;os.close(fd)
""")


# These tests prove slot transport, refusal classification and native admission, not elapsed time, so each workspace binds the
# candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class NativeCandidateSlot(unittest.TestCase):
    argv = asset_fixture.AssetAuthoring.argv
    call = source_fixture.SourceCli.call
    prepare = asset_fixture.AssetAuthoring.prepare

    @classmethod
    def setUpClass(cls):
        source_fixture.SourceCli.setUpClass.__func__(cls)

    def setUp(self):
        source_fixture.SourceCli.setUp(self)

    def compile_graph(self, count, cycle=False, prefix=""):
        self.source.write_text(
            prefix
            + "from flow_sdk import DAG,task\n@task\ndef unit():raise RuntimeError('no body')\nwith DAG('bulk') as workflow:\n    first=unit()\n    for _ in range("
            + str(count - 1)
            + "):unit()\n"
            + ("    first >> first\n" if cycle else "")
        )
        result = self.call("compile")
        return result, json.loads(result.stdout)

    def state(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            launches = [
                json.loads(row[0])
                for row in connection.execute("SELECT body FROM launches")
            ]
            rejections = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                )
            ]
            definitions = connection.execute(
                "SELECT count(*) FROM records WHERE domain='definition'"
            ).fetchone()[0]
            admissions = connection.execute(
                "SELECT count(*) FROM runtime_admissions"
            ).fetchone()[0]
        self.observations.append(
            dict(
                case=self.id(),
                launches=launches,
                rejections=rejections,
                definitions=definitions,
                admissions=admissions,
            )
        )
        return launches, rejections, definitions, admissions

    def assert_native_reached(self, count, committed=False):
        result, envelope = self.compile_graph(count)
        if committed:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        else:
            self.assertEqual(
                envelope["error"]["code"],
                "RESOURCE_LIMIT",
                result.stdout + result.stderr,
            )
        launches, rejections, definitions, admissions = self.state()
        self.assertEqual(definitions, 1 if committed else 0)
        self.assertEqual(admissions, 0)
        self.assertEqual(launches[0]["state"], "QUIESCENT")
        self.assertEqual(launches[0]["observed_exit"]["exit_code"], 0)
        self.assertEqual(rejections, [])
        self.assertFalse(self.marker.exists())

    def test_twelve_task_complete_candidate_reaches_native(self):
        self.assert_native_reached(12, committed=True)

    def test_six_task_inline_compile_and_source_free_replay_still_commit(self):
        result, envelope = self.compile_graph(6)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len(envelope["data"]["task_contracts"]), 6)
        launches, rejections, definitions, admissions = self.state()
        self.assertEqual(
            (len(launches), rejections, definitions, admissions), (1, [], 1, 0)
        )
        self.source.unlink()
        replay = self.call("compile")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], envelope["data"])

    def test_seven_task_candidate_commits_after_member_compaction(self):
        self.assert_native_reached(7, committed=True)

    def test_eight_task_candidate_commits_after_member_compaction(self):
        self.assert_native_reached(8, committed=True)

    def test_dense_inline_output_commits_after_member_compaction(self):
        self.source.write_text(
            "from flow_sdk import DAG,task,Output\n@task(outputs={f'port_{i}':Output() for i in range(128)})\ndef unit():raise RuntimeError('no body')\nwith DAG('dense') as workflow:unit()\n"
        )
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        launches, rejections, definitions, admissions = self.state()
        self.assertEqual(launches[0]["state"], "QUIESCENT")
        self.assertEqual((rejections, definitions, admissions), ([], 1, 0))

    def test_sixteen_task_complete_candidate_reaches_native(self):
        self.assert_native_reached(16, committed=True)

    def test_hundred_task_complete_candidate_reaches_native(self):
        self.assert_native_reached(100)

    def test_bulk_candidate_cycle_is_a_native_definition_rejection(self):
        result, envelope = self.compile_graph(12, True)
        self.assertEqual(
            envelope["error"]["code"], "GRAPH_CYCLE", result.stdout + result.stderr
        )
        launches, rejections, definitions, admissions = self.state()
        self.assertEqual(rejections[0]["rejection_origin"], "NATIVE_DEFINITION")
        self.assertEqual(launches[0]["observed_exit"]["exit_code"], 0)
        self.assertEqual((definitions, admissions), (0, 0))

    def test_prepared_bulk_candidate_preserves_source_archive_slot_order(self):
        self.prepare(
            "from tasks import workflow\n",
            {
                "tasks": "from flow_sdk import DAG,task\n@task\ndef unit():raise RuntimeError('no body')\nwith DAG('prepared') as workflow:\n    for _ in range(16):unit()\n"
            },
        )
        result = self.call("compile")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        launches, rejections, definitions, admissions = self.state()
        self.assertEqual(launches[0]["state"], "QUIESCENT")
        self.assertEqual(launches[0]["observed_exit"]["exit_code"], 0)
        self.assertEqual((rejections, definitions, admissions), ([], 1, 0))

    def test_payload_subject_binding_precedes_invalid_slot_description(self):
        prefix = "import sys,os\nframe=sys._getframe().f_back.f_locals\nchannel=frame['channel'];grant=frame['grant'];initial=frame['initial']\nchannel.send({'major':1,'kind':'CANDIDATE_PAYLOAD_V1','binding':initial['binding'],'source_id':'wrong','environment_id':grant['environment_id'],'payload':{'size_bytes':0,'sha256':'bad'}})\nchannel.socket.close()\nos._exit(0)\n"
        result, envelope = self.compile_graph(12, prefix=prefix)
        self.assertEqual(
            envelope["error"]["code"],
            "BUILDER_BINDING_MISMATCH",
            result.stdout + result.stderr,
        )
        _, rejections, definitions, admissions = self.state()
        self.assertEqual((rejections, definitions, admissions), ([], 0, 0))

    def test_slot_seal_failure_cannot_become_authoring_refusal(self):
        prefix = "import __main__ as worker,fcntl\noriginal=fcntl.fcntl\ndef fail_seal(fd,command,*args):\n    if command==1033:raise OSError('injected seal failure')\n    return original(fd,command,*args)\nfcntl.fcntl=fail_seal\n"
        result, envelope = self.compile_graph(12, prefix=prefix)
        self.assertEqual(
            envelope["error"]["code"], "IPC_TRUNCATED", result.stdout + result.stderr
        )
        _, rejections, definitions, admissions = self.state()
        self.assertEqual((rejections, definitions, admissions), ([], 0, 0))

    def test_slot_write_failure_cannot_become_authoring_refusal(self):
        prefix = "import os\ndef fail_write(*args):raise OSError('injected slot write failure')\nos.pwrite=fail_write\n"
        result, envelope = self.compile_graph(12, prefix=prefix)
        self.assertEqual(
            envelope["error"]["code"], "IPC_TRUNCATED", result.stdout + result.stderr
        )
        _, rejections, definitions, admissions = self.state()
        self.assertEqual((rejections, definitions, admissions), ([], 0, 0))

    def integrity_refusal(self, body, code):
        prefix = (
            "import __main__ as worker,os,fcntl\ndef replace_slot(fd,raw):\n"
            + "".join("    " + line + "\n" for line in body.splitlines())
            + "worker.write_candidate=replace_slot\n"
        )
        result, envelope = self.compile_graph(12, prefix=prefix)
        self.assertEqual(envelope["error"]["code"], code, result.stdout + result.stderr)
        _, rejections, definitions, admissions = self.state()
        self.assertEqual((rejections, definitions, admissions), ([], 0, 0))

    def test_changed_payload_digest_cannot_reach_native_definition(self):
        self.integrity_refusal(
            "os.pwrite(fd,b' '+raw[1:],0)\nfcntl.fcntl(fd,1033,15)",
            "CANDIDATE_DIGEST_MISMATCH",
        )

    def test_unsealed_completed_slot_is_not_a_candidate(self):
        self.integrity_refusal("os.pwrite(fd,raw,0)", "INVALID_CANDIDATE_SLOT")

    def test_completed_slot_size_must_match_bound_description(self):
        self.integrity_refusal(
            "assert os.pwrite(fd,raw,0)==len(raw)\n"
            "assert os.pwrite(fd,b' ',len(raw))==1\nfcntl.fcntl(fd,1033,15)",
            "INVALID_CANDIDATE_SLOT",
        )

    def test_bulk_payload_nonzero_exit_is_not_terminal_recovery(self):
        result, envelope = self.compile_graph(
            12, prefix="import atexit,os\natexit.register(lambda:os._exit(17))\n"
        )
        self.assertEqual(
            envelope["error"]["code"],
            "BUILDER_EXIT_FAILED",
            result.stdout + result.stderr,
        )
        _, rejections, definitions, admissions = self.state()
        self.assertEqual((rejections, definitions, admissions), ([], 0, 0))

    def test_native_bulk_read_ignores_sender_shared_file_offset(self):
        prefix = "import __main__ as worker,os\noriginal=worker.write_candidate\ndef move_offset(fd,raw):\n    original(fd,raw)\n    os.lseek(fd,999999,os.SEEK_SET)\nworker.write_candidate=move_offset\n"
        result, envelope = self.compile_graph(12, prefix=prefix)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        launches, rejections, definitions, admissions = self.state()
        self.assertEqual(launches[0]["state"], "QUIESCENT")
        self.assertEqual(launches[0]["observed_exit"]["exit_code"], 0)
        self.assertEqual((rejections, definitions, admissions), ([], 1, 0))

    @classmethod
    def tearDownClass(cls):
        import os

        destination = os.environ.get("RUSTFLOW_CANDIDATE_SLOT_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_OWNED_CANDIDATE_SLOT",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")


if __name__ == "__main__":
    unittest.main()
