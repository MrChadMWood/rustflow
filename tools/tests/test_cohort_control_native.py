"""Genuine V1 neighbors and adversarial V2 read denial; no V2 publication."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

import test_declared_expansion as declared
import test_collection_data as collection
from store_fixtures import database
from current_cli import build_current_example
from wall_clock_profile import wall_clock_incidental

ROOT=Path(__file__).resolve().parents[2]
BUILD=ROOT/os.environ.get('CARGO_TARGET_DIR', 'target')
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


def setUpModule():
    # The examples the cases invoke by path.
    build_current_example(ROOT, 'flow-store', 'cohort_control_api')
    build_current_example(ROOT, 'flow-runtime', 'cohort_control_declared')


def encoded(v):return json.dumps(v,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
def digest(b):return 'sha256:'+hashlib.sha256(b).hexdigest()


# Deny, corruption and registration oracles, not elapsed time: each workspace
# and example binds the candidate with only its wall-clock lifetimes raised
# (wall_clock_profile.py).
@wall_clock_incidental
class NativeDeny(declared.DeclaredExpansion):
    def setUp(self):
        super().setUp()
        self.calls=[]
        def preserve():
            out=ROOT/'target'/'native-cases'/(self._testMethodName+'-'+self.root.name)
            out.parent.mkdir(exist_ok=True)
            shutil.copytree(self.root,out)
            (out/'calls.json').write_text(json.dumps(self.calls,indent=2)+'\n')
        self.addCleanup(preserve)

    def invoke(self,argv):
        inputs={str(Path(arg)):digest(Path(arg).read_bytes()) for arg in map(str,argv[1:]) if Path(arg).is_file()}
        result=subprocess.run(list(map(str,argv)),capture_output=True,text=True)
        after={name:digest(Path(name).read_bytes()) for name in inputs}
        self.assertEqual(after,inputs)
        self.calls.append(dict(argv=list(map(str,argv)),exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr,
            consumed_inputs_pre=inputs,consumed_inputs_post=after))
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        return json.loads(result.stdout)

    def snapshot(self,label,workspace=None):
        workspace=workspace or self.workspace
        with database(workspace/'metadata.sqlite') as c:sql='\n'.join(c.iterdump())+'\n'
        header=(workspace/'format.json').read_bytes()
        marker=self.task_marker.read_bytes() if self.task_marker.exists() else b''
        (self.root/(label+'.sql')).write_text(sql)
        (self.root/(label+'.header')).write_bytes(header)
        (self.root/(label+'.marker')).write_bytes(marker)
        return sql,header,marker

    def baseline(self,is_declared):
        if is_declared:
            self.construct_declared()
            self.invoke([BUILD/'debug/examples/cohort_control_declared',self.workspace,self.profile,self.workflow_input])
            with database(self.workspace/'metadata.sqlite') as c:
                intent=c.execute("SELECT entity_id FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'").fetchone()[0]
            data=json.loads(self.workflow_input.read_text());data['seal_intent']=intent;self.workflow_input.write_text(json.dumps(data))
        else:
            collection.CollectionData.construct_collection(self)
            result=self.run_workflow('retain-expansion-seal')
            self.assertEqual(result.returncode,0,result.stdout+result.stderr)
            intent=json.loads(self.workflow_input.read_text())['seal_intent']
        header=json.loads((self.workspace/'format.json').read_bytes()[5:])
        required=header['record_contracts']['required_contracts']
        self.assertNotIn('workflow-declared-expansion-generations',required)
        # Baseline history is actual native V1 authority, not SQL-made positive.
        before=self.snapshot('baseline-before')
        read=self.read(intent)
        self.assertEqual(len(read['reads']),4)
        native=[x['value'] for x in read['reads']]
        self.assertTrue(all(value==native[0] for value in native))
        self.assertEqual(before,self.snapshot('baseline-after'))
        self.assertEqual(native[0]['record']['payload']['format_version'],1)
        with database(self.workspace/'metadata.sqlite') as c:
            definition=json.loads(c.execute("SELECT canonical_body FROM records WHERE domain='definition'").fetchone()[0])
            self.assertEqual('keyed_expansions' in definition,is_declared)
            self.assertEqual(c.execute("SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'").fetchone()[0],0)
        return native[0],intent

    def read(self,intent):
        return self.invoke([BUILD/'debug/examples/cohort_control_api','read',self.workspace,self.profile,intent,'unused'])

    def convert(self,native,malformed=False):
        source=self.root/'native-v1.json';source.write_bytes(encoded(native['record']))
        target=self.root/'candidate.json'
        result=self.invoke([BUILD/'debug/examples/cohort_control_api','malform' if malformed else 'convert',self.workspace,self.profile,source,target])
        self.assertEqual(json.loads(target.read_text()),result)
        if malformed:self.assertEqual(result['model_error'],'INVALID_EXPANSION_CONTRACT')
        else:self.assertTrue(result['portable_only'])
        return result

    def substitute(self,native,candidate,intent):
        record=candidate['record']
        old=native['record']['record_id'];new=record['record_id']
        old_contract=native['receipt']['contract_id'];new_contract=candidate['contract_id']
        with database(self.workspace/'metadata.sqlite') as c:
            old_request=c.execute('SELECT request_digest FROM intents WHERE intent_id=?',(intent,)).fetchone()[0]
            profile=json.loads(self.profile.read_text())['profile_id']
            new_request=digest(encoded(dict(operation='seal_workflow_keyed_expansions',record_id=new,profile_id=profile)))
            replacements={old:new,old_contract:new_contract,old_request:new_request}
            def rewrite(value):
                if isinstance(value,str):return replacements.get(value,value)
                if isinstance(value,list):return [rewrite(v) for v in value]
                if isinstance(value,dict):return {k:rewrite(v) for k,v in value.items()}
                return value
            c.execute('PRAGMA defer_foreign_keys=ON')
            payload=encoded(record['payload'])
            self.assertEqual(c.execute('UPDATE records SET record_id=?,canonical_body=?,body_digest=? WHERE record_id=?',(new,payload,digest(payload),old)).rowcount,1)
            for table,key,body,hashed in [('facts','sequence','canonical_body','body_digest'),('intents','intent_id','receipt_body','receipt_digest'),('read_projection_versions','rowid','body','body_digest')]:
                for ident,raw in c.execute(f'SELECT {key},{body} FROM {table}').fetchall():
                    value=json.loads(raw);changed=rewrite(value)
                    if value!=changed:
                        b=encoded(changed);c.execute(f'UPDATE {table} SET {body}=?,{hashed}=? WHERE {key}=?',(b,digest(b),ident))
            c.execute('UPDATE intents SET request_digest=? WHERE intent_id=?',(new_request,intent))
        (self.root/'substitution.json').write_text(json.dumps(dict(old=old,new=new,old_contract=old_contract,new_contract=new_contract,
            old_request=old_request,new_request=new_request,kind='ADVERSARIAL_READ_INPUT_NOT_NATIVE_PUBLICATION'),indent=2)+'\n')

    def check_deny(self,declared=False,malformed=False):
        native,intent=self.baseline(declared)
        candidate=self.convert(native,malformed)
        self.substitute(native,candidate,intent)
        before=self.snapshot('denied-before')
        responses=self.read(intent)['reads']
        expected='CORRUPT_STORE' if malformed else 'UNSUPPORTED_STORE_CONTRACT'
        self.assertEqual(responses,[{'error':expected}]*4)
        self.assertEqual(before,self.snapshot('denied-after'))
        self.assertEqual(before[2],b'rows\n' if declared else b'produce\n')
        self.passed=True

    def test_undeclared_v1_neighbor_and_model_valid_v2_cold_repeated_deny(self):self.check_deny()
    def test_declared_v1_neighbor_and_model_valid_v2_cold_repeated_deny(self):self.check_deny(declared=True)
    def test_consistent_content_invalid_model_is_corruption_not_semantic_deny(self):self.check_deny(malformed=True)

    def test_idle_public_asset_registration_rejects_same_model_valid_v2_record(self):
        native,intent=self.baseline(False);candidate=self.convert(native)
        idle=self.root/'idle'
        self.invoke([self.flow,'init','--workspace',idle,'--profile',self.profile,'--candidate-profile','--intent','command:r128:'+'a'*32,'--json'])
        before=self.snapshot('registration-before',idle)
        result=self.invoke([BUILD/'debug/examples/cohort_control_api','asset',idle,self.profile,self.root/'candidate.json','unused'])
        self.assertEqual(result,{'model_valid':True,'error':'UNSUPPORTED_ASSET_RECORD'})
        after=self.snapshot('registration-after',idle)
        self.assertEqual(before[1:],after[1:])
        with database(idle/'metadata.sqlite') as c:
            self.assertEqual(c.execute('SELECT count(*) FROM records WHERE record_id=?',(candidate['record']['record_id'],)).fetchone()[0],0)
            self.assertEqual(c.execute('SELECT count(*) FROM runtime_admissions').fetchone()[0],0)
            self.assertEqual(c.execute('SELECT count(*) FROM workflows').fetchone()[0],0)
        # Opening a writer may acquire ownership: retain full dumps, don't assert
        # or report whole-SQL equality across that setup transition.
        self.passed=True


if __name__=='__main__':
    (ROOT/'target').mkdir(exist_ok=True)
    names=[name for name in NativeDeny.__dict__ if name.startswith('test_')]
    suite=unittest.TestSuite(NativeDeny(name) for name in names)
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
