"""Public MONTH authoring, independent Gregorian vectors and atomic rejection."""
import json
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]


class MonthlyAuthoring(unittest.TestCase):
    def test_public_months_reference_vectors_and_transactional_refusals(self):
        script = r'''
import json,sys
sys.path.insert(0,sys.argv[1])
from flow_sdk import RequiredInputWindow,DAG,task
from flow_sdk.authoring import _local_window_bounds
vectors=json.load(open(sys.argv[2]))['vectors']
binding='partition_time_axis:sha256:'+'a'*64
for vector in vectors:
    actual=_local_window_bounds('MONTH',vector['anchor'],vector['preceding'])
    assert actual==(vector['start'],vector['end']), (vector,actual)
    item=RequiredInputWindow(input_names=('first',),axis_binding_id=binding,grain='MONTH',
        anchor_local_seconds=str(vector['anchor']),preceding_grains=str(vector['preceding']))
    assert item.as_dict()['window']['grain']=='MONTH'
valid=dict(input_names=('first',),axis_binding_id=binding,grain='MONTH',anchor_local_seconds='0',preceding_grains='0')
bad=[]
for field in ('axis_binding_id','grain','anchor_local_seconds','preceding_grains'):
    for value in (None,True,False,0,1,{},[], '', '00'):
        candidate=dict(valid);candidate[field]=value;bad.append(candidate)
for field,value in [('grain','WEEK'),('grain','month'),('preceding_grains','-1'),
                    ('preceding_grains',str(2**63-1)),('anchor_local_seconds',str(2**63-1)),
                    ('anchor_local_seconds',str(-2**63)),('axis_binding_id','partition_time_axis:sha256:'+'z'*64)]:
    candidate=dict(valid);candidate[field]=value;bad.append(candidate)
for candidate in bad:
    before=repr(candidate)
    try: RequiredInputWindow(**candidate)
    except (ValueError,TypeError): pass
    else: raise AssertionError(candidate)
    assert repr(candidate)==before
for grain in ('HOUR','DAY'):
    assert RequiredInputWindow(**dict(valid,grain=grain)).as_dict()['window']['grain']==grain
print(json.dumps(dict(vectors=len(vectors),invalid=len(bad),public_constructor=True,unchanged_candidates=True)))
'''
        result = subprocess.run([sys.executable, "-I", "-S", "-c", script, str(ROOT / "python"),
            str(ROOT / "tests/fixtures/calendar/monthly/gregorian-vectors.json")], capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        observed = json.loads(result.stdout)
        self.assertGreater(observed["vectors"], 1000)
        self.assertTrue(observed["unchanged_candidates"])


if __name__ == "__main__":
    unittest.main()
