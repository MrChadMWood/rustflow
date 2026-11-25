"""Exact existing bootstrap limits and pre-I/O-only candidate refusal."""

import json
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
from worker_source import worker_source

SOURCE = worker_source("framing.py", "builder.py")
COMMON = """
def expect(function, kind):
    try: function()
    except Exception as error: assert type(error) is kind, (type(error),kind)
    else: raise AssertionError('Expected refusal')
class Socket:
    def __init__(self, fail=False):self.frames=[];self.fail=fail;self.closed=False
    def settimeout(self, value):assert value==3
    def sendall(self, frame):
        self.frames.append(frame)
        if self.fail:raise OSError('partial transport failure')
    def close(self):self.closed=True
def session(remaining=TOTAL):
    value=Channel.__new__(Channel);value.remaining=remaining;value.socket=Socket();return value
"""


class BuilderCandidatePreflight(unittest.TestCase):
    def run_probe(self, body):
        program = "__name__='preflight_probe'\n" + SOURCE + "\n" + COMMON + "\n" + body
        result = subprocess.run(
            [sys.executable, "-I", "-S", "-c", program],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_existing_decoded_limits_exact_and_one_over_are_typed(self):
        result = self.run_probe("""
value=None
for _ in range(32):value=[value]
bounded(value);expect(lambda:bounded([value]),_ResourceLimit)
bounded([None]*4095);expect(lambda:bounded([None]*4096),_ResourceLimit)
bounded('a'*FRAME);expect(lambda:bounded('a'*(FRAME+1)),_ResourceLimit)
bounded('é'*8192);expect(lambda:bounded('é'*8193),_ResourceLimit)
bounded({'é'*8192:None});expect(lambda:bounded({'é'*8193:None}),_ResourceLimit)
bounded(10**19);expect(lambda:bounded(10**20),_ResourceLimit)
expect(lambda:bounded(object()),ValueError)
assert sys.get_int_max_str_digits()>0
expect(lambda:bounded(10**5000),ValueError)
print(json.dumps(dict(depth=32,nodes=4096,string_bytes=FRAME,integer_digits=20,malformed_not_reclassified=True)))
""")
        self.assertTrue(result["malformed_not_reclassified"])

    def test_frame_and_shared_remaining_exactness_do_not_mutate_during_prepare(self):
        result = self.run_probe("""
channel=session();initial=channel.remaining
frame=channel.prepare('a'*(FRAME-2));assert len(frame)==FRAME+4
assert channel.remaining==initial and channel.socket.frames==[]
expect(lambda:channel.prepare('a'*(FRAME-1)),_ResourceLimit)
assert channel.remaining==initial and channel.socket.frames==[]
for value in ('\\n'*8191,'é'*8191):
    assert len(channel.prepare(value))==FRAME+4
    expect(lambda:channel.prepare(value+value[0]),_ResourceLimit)
channel.remaining=len(frame);assert channel.prepare('a'*(FRAME-2))==frame
channel.remaining=len(frame)-1;expect(lambda:channel.prepare('a'*(FRAME-2)),_ResourceLimit)
assert channel.remaining==len(frame)-1 and channel.socket.frames==[]
expect(lambda:channel.send_prepared(frame),_ResourceLimit)
assert channel.remaining==len(frame)-1 and channel.socket.frames==[]
channel.remaining=len(frame);channel.send_prepared(frame)
assert channel.remaining==0 and channel.socket.frames==[frame]
print(json.dumps(dict(frame_payload=FRAME,header_bytes=4,exact_remaining_charged_once=True)))
""")
        self.assertTrue(result["exact_remaining_charged_once"])

    def test_rejection_fallback_only_handles_preflight_capacity_not_actual_send(self):
        result = self.run_probe("""
initial={'binding':{}};grant={'source_id':'source','environment_id':'environment'}
channel=session();before=channel.remaining
reject_authoring(channel,initial,grant,'AUTHORING_RESOURCE_LIMIT','a'*FRAME)
assert len(channel.socket.frames)==1 and channel.socket.closed
frame=channel.socket.frames[0];value=json.loads(frame[4:])
assert value['diagnostic'] is None and value['diagnostic_omitted'] is True
assert channel.remaining==before-len(frame)
channel=session();expect(lambda:reject_authoring(channel,initial,grant,'AUTHORING_RESOURCE_LIMIT',object()),ValueError)
assert channel.socket.frames==[] and channel.remaining==TOTAL
channel=session();channel.socket=Socket(fail=True)
expect(lambda:reject_authoring(channel,initial,grant,'AUTHORING_RESOURCE_LIMIT',None),OSError)
assert len(channel.socket.frames)==1 and not channel.socket.closed
assert channel.remaining==TOTAL-len(channel.socket.frames[0])
channel=session(1);expect(lambda:reject_authoring(channel,initial,grant,'AUTHORING_RESOURCE_LIMIT',None),_ResourceLimit)
assert channel.socket.frames==[] and channel.remaining==1
print(json.dumps(dict(partial_send_attempts=1,no_replacement_on_transport_failure=True,no_budget_reservation=True)))
""")
        self.assertTrue(result["no_replacement_on_transport_failure"])


if __name__ == "__main__":
    unittest.main()
