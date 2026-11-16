"""Real inherited hard-limit denial must block before parser/helper creation."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class YamlEnforcement(unittest.TestCase):
    def test_inherited_lower_hard_limit_refuses_before_fork_or_parser_body(self):
        with tempfile.TemporaryDirectory(prefix='yaml-enforcement-',dir=ROOT/'target') as temporary:
            marker=Path(temporary)/'parser-body';marker.write_text('positive');self.assertEqual(marker.read_text(),'positive');marker.unlink()
            code='''import json,os,resource,sys
sys.path.insert(0,sys.argv[1])
import qualify_yaml_candidates as runner
resource.setrlimit(resource.RLIMIT_AS,(32*1024*1024,32*1024*1024))
try:
    runner.observed_process([sys.executable,'-c',"from pathlib import Path; Path("+repr(sys.argv[2])+").write_text('escaped')"],b'',{'PATH':'/nonexistent'},sys.argv[3],None)
except runner.ParserEnforcementUnavailable as failure:
    try: os.waitpid(-1,os.WNOHANG)
    except ChildProcessError: no_child=True
    else: no_child=False
    print(json.dumps({'code':str(failure),'no_child':no_child,'hard_limit':resource.getrlimit(resource.RLIMIT_AS)[1]}))
else: raise SystemExit('ENFORCEMENT_WAS_SILENTLY_LOWERED')
'''
            result=subprocess.run([sys.executable,'-B','-I','-S','-c',code,str(ROOT/'tools'),str(marker),temporary],capture_output=True,text=True,timeout=5)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr);report=json.loads(result.stdout)
            self.assertEqual(report['code'],'PARSER_ENFORCEMENT_UNAVAILABLE');self.assertTrue(report['no_child']);self.assertEqual(report['hard_limit'],32*1024*1024);self.assertFalse(marker.exists())
