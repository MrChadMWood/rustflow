"""Public local-reference semantics compared with an independent offline engine."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from jsonschema import Draft202012Validator
from current_cli import build_current_cli
ROOT=Path(__file__).resolve().parents[2]
from wall_clock_profile import bound_profile, wall_clock_incidental
PROFILE=ROOT/'profiles/candidates/builder-linux.json'


# Reference validation oracles, not elapsed time: bind the candidate with only
# its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class FrontendRefs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary=build_current_cli(ROOT);cls.observations=[]

    def setUp(self):
        temporary=tempfile.TemporaryDirectory(prefix='frontend-refs-');self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name);self.source=self.root/'input.yaml'
        profiles=tempfile.TemporaryDirectory(prefix='frontend-refs-profile-');self.addCleanup(profiles.cleanup)
        self.profile=self.candidate=bound_profile(self,PROFILE,profiles.name)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_FRONTEND_REFS_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:json.dump(dict(scope='PUBLIC_LOCAL_REF_INDEPENDENT_ORACLE',observations=cls.observations),stream,indent=2);stream.write('\n')

    def call(self,schema,instance):
        self.source.write_text(json.dumps(dict(schema=schema,instance=instance),ensure_ascii=False))
        argv=[str(self.binary),'validate-schema',str(self.source),'--profile',str(self.candidate),'--candidate-profile','--json']
        result=subprocess.run(argv,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},capture_output=True,text=True)
        self.observations.append(dict(case=self.id(),schema=schema,instance=instance,argv=argv,exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr))
        return result,json.loads(result.stdout)

    def test_percent_encoded_local_fragment_agrees_with_independent_engine(self):
        schema={'$defs':{'a b':{'type':'integer'}},'$ref':'#/$defs/a%20b'}
        self.compare(schema,7,True)

    def compare(self,schema,instance,expected):
        Draft202012Validator.check_schema(schema);independent=Draft202012Validator(schema).is_valid(instance)
        self.assertEqual(independent,expected)
        result,envelope=self.call(schema,instance);self.observations[-1]['independent_valid']=independent
        self.assertEqual(result.returncode==0,expected,envelope)
        if expected:
            exported=json.loads(envelope['data']['editor_schema_json']);self.assertEqual(exported,schema)
            Draft202012Validator.check_schema(exported);Draft202012Validator(exported).validate(instance)
            self.assertFalse(envelope['data']['apply_authorized']);self.assertFalse(envelope['data']['execution_authorized'])
            self.observations[-1]['exported_schema_independently_valid']=True
        return envelope

    def test_local_utf8_percent_and_pointer_escape_forms_match_independent_oracles(self):
        cases=[('a b','#/$defs/a%20b'),('café','#/$defs/caf%C3%A9'),('😀','#/$defs/%F0%9F%98%80'),('percent%name','#/$defs/percent%25name'),('hash#name','#/$defs/hash%23name'),('a/b','#/$defs/a%7E1b'),('m~n','#/$defs/m%7E0n'),('a~1b','#/$defs/a~01b'),('a%20b','#/$defs/a%2520b'),('x','#/%24defs/x'),('','#/$defs/'),('\x00','#/$defs/%00'),('back\\slash','#/$defs/back%5Cslash')]
        for key,ref in cases:
            with self.subTest(key=key,ref=ref):
                schema={'$defs':{key:{'type':'integer'}},'$ref':ref}
                self.compare(schema,7,True);self.compare(schema,'seven',False)

    def test_plain_name_fragments_are_not_promoted_to_pointer_syntax(self):
        for ref in ('#anchor','#%2F%24defs%2Fx','#%2f$defs/x'):
            with self.subTest(ref=ref):
                result,envelope=self.call({'$defs':{'x':True},'$ref':ref},1)
                self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],'UNSUPPORTED_SCHEMA_REFERENCE')

    def test_concrete_array_targets_under_defs_use_canonical_indices(self):
        schema={'$defs':{'choices':{'enum':[{'type':'integer'},{'type':'string'}]}},'$ref':'#/$defs/choices/enum/1'}
        self.compare(schema,'text',True);self.compare(schema,7,False)
        for index in ('01','-','+1','1844674407370955161600000000000000'):
            with self.subTest(index=index):
                bad=dict(schema,**{'$ref':'#/$defs/choices/enum/'+index});result,envelope=self.call(bad,7)
                self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],'INVALID_SCHEMA_REFERENCE')

    def test_invalid_utf8_percent_escapes_and_double_decoding_are_refused(self):
        for ref in ('#/$defs/a%','#/$defs/a%2','#/$defs/a%GG','#/$defs/%FF','#/$defs/%C0%AF','#/$defs/~2','#/$defs/a%2Fb','#/$defs/cafe%CC%81'):
            with self.subTest(ref=ref):
                result,envelope=self.call({'$defs':{'a/b':True,'café':True},'$ref':ref},1)
                self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],'INVALID_SCHEMA_REFERENCE',envelope)

    def test_encoded_aliases_cannot_hide_cycles_or_enable_remote_retrieval(self):
        for schema in ({'$defs':{'node':{'$ref':'#/%24defs/node'}},'$ref':'#/$defs/node'},{'$defs':{'choices':{'enum':[{'$ref':'#/$defs/choices/enum/%30'}]}},'$ref':'#/$defs/choices/enum/0'}):
            result,envelope=self.call(schema,1);self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],'SCHEMA_REFERENCE_CYCLE')
        for ref in ('file:///canary#/$defs/x','https://schema-canary.invalid/#/$defs/x','%23%2F%24defs%2Fx'):
            with self.subTest(ref=ref):
                result,envelope=self.call({'$defs':{'x':True},'$ref':ref},1)
                self.assertNotEqual(result.returncode,0);self.assertEqual(envelope['error']['code'],'SCHEMA_REMOTE_REFERENCE_FORBIDDEN')

    def test_public_encoded_local_ref_reaches_the_gate_with_complete_no_access_observation(self):
        import sys
        sys.path.insert(0,str(ROOT/'tools'))
        from frontend_faults import observe
        # The URI is schema data charged by the finite reference-work budget.
        # Keep the real canary independent of an arbitrarily long checkout/TMPDIR.
        canary_root=tempfile.TemporaryDirectory(prefix='rf-ref-',dir=Path('/tmp').resolve())
        self.addCleanup(canary_root.cleanup)
        protected=Path(canary_root.name)/'protected';protected.mkdir();canary=protected/'canary';canary.write_text('FAKE_CANARY')
        key=canary.as_uri();escaped=key.replace('~','~0').replace('/','~1')
        # A decoded dictionary key that happens to name an actual file URI is
        # still local data, never a resolver or filesystem access instruction.
        request={'schema':{'$defs':{key:True},'$ref':'#/%24defs/%66'+escaped[1:]},'instance':7}
        self.source.write_text(json.dumps(request));argv=[str(self.binary),'validate-schema',str(self.source),'--profile',str(self.candidate),'--candidate-profile','--json']
        report=observe(argv,cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},protected_root=protected)
        self.observations.append(dict(case=self.id(),reference_access_observation=report))
        self.assertEqual(report['status'],'OBSERVED',report);self.assertTrue(report['access']['complete']);self.assertEqual(report['access']['violations'],[])
        self.assertEqual(report['root_exit_code'],0,report);self.assertEqual(report['helper_input_body_bytes'],self.source.stat().st_size)
        self.assertTrue(report['native_parent_control_eof']);self.assertTrue(report['native_parent_reaps'])
        self.assertTrue(report['cleanup']['output_eof']);self.assertTrue(all(report['cleanup']['pidfd_dead'].values()));self.assertTrue(all(report['cleanup']['processes_absent'].values()))
        self.assertEqual(canary.read_text(),'FAKE_CANARY')
