"""PB-22 definition and reference eligibility controls, not native reuse evidence."""
import json
import hashlib
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class PB22Fixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        result=subprocess.run(['cargo','build','--locked','--offline','-p','xtask'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/xtask'
        result=subprocess.run([str(cls.binary),'performance-fixture','identity'],capture_output=True,text=True,timeout=15)
        if result.returncode:raise AssertionError(result.stderr)
        cls.manifest=json.loads(result.stdout)
        spec=importlib.util.spec_from_file_location('pb22_reference_preparation',ROOT/'tools/prepare_pb22_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);cls.preparation=module

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_PB22_FIXTURE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep oracle packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'PB22_REFERENCE_DEFINITION_REAL_FILES_SYNTHETIC_BASELINE_NOT_NATIVE_REUSE',
                    'commands':cls.observations},stream,indent=2);stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='pb22-reference-',dir=ROOT/'target');self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)/'case'
        self.case=self.preparation.create_case(self.root,self.manifest)

    def call(self, document=True):
        path=self.root/'case.json';path.write_text(json.dumps(self.case))
        args=[str(self.binary),'performance-fixture','check','--input',str(path),'--evidence-root',str(self.root)]
        if document:args.append('--document-fixture')
        result=subprocess.run(args,capture_output=True,text=True,timeout=15,env={'PATH':'/nonexistent'})
        self.observations.append({'test':self.id(),'argv':args,'exit_code':result.returncode,'stdout':result.stdout,
            'stderr':result.stderr,'input_sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
        return result

    def data(self):
        result=self.call();self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        return json.loads(result.stdout)

    def test_reference_definition_freezes_100_units_and_balanced_80_percent_work(self):
        result=subprocess.run([str(self.binary),'performance-fixture','identity'],capture_output=True,text=True,timeout=15)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)
        self.assertEqual(data['definition']['task_count'],100)
        self.assertEqual(data['definition']['total_hash_rounds'],250)
        self.assertEqual(data['definition']['eligible_hash_rounds'],200)
        self.assertEqual(len(data['definition']['units']),100)

    def test_real_file_reference_state_has_exactly_80_reuse_units_and_80_percent_work(self):
        data=self.data();self.assertEqual(data['unit_count'],100)
        self.assertEqual(data['actions'],{'WOULD_REUSE':80,'WOULD_EXECUTE':20})
        self.assertEqual(data['eligible_reuse_hash_rounds'],200)
        self.assertEqual(data['total_hash_rounds'],250)
        self.assertEqual(data['eligible_reuse_declared_hash_bytes'],200*4160)
        for key in ('native_reuse_qualified','performance_qualified','execution_authorized','b01_closed','b02_closed'):
            self.assertFalse(data[key])

    def test_all_miss_and_partial_controls_preserve_every_unit(self):
        original=json.loads(json.dumps(self.case))
        for unit in self.case['units']:unit['cache']=None
        data=self.data();self.assertEqual(data['actions'],{'WOULD_EXECUTE':100})
        self.assertEqual(data['eligible_reuse_hash_rounds'],0)
        self.case=original
        for unit in self.case['units'][:40]:unit['cache']=None
        data=self.data();self.assertEqual(data['actions'],{'WOULD_REUSE':40,'WOULD_EXECUTE':60})
        self.assertEqual(data['eligible_reuse_hash_rounds'],100)

    def test_changed_checks_require_validation_and_current_failure_blocks(self):
        self.case['current']['validator']='0'*64
        data=self.data();self.assertEqual(data['actions'],{'WOULD_VALIDATE':80,'WOULD_EXECUTE':20})
        self.assertEqual(data['eligible_reuse_hash_rounds'],0)
        self.case['current']['validator']=self.case['units'][0]['cache']['check']['validator']
        self.case['units'][0]['cache']['check']['status']='FAIL'
        data=self.data();self.assertEqual(data['unit_results'][0]['action'],'WOULD_BLOCK')
        self.assertEqual(data['unit_results'][0]['reason'],'REQUIRED_CHECK_FAILED')

    def test_missing_and_corrupt_outputs_never_become_cache_hits(self):
        first=self.root/self.case['units'][0]['cache']['output']['path'];first.unlink()
        data=self.data();self.assertEqual(data['unit_results'][0]['reason'],'OUTPUT_UNAVAILABLE')
        second=self.root/self.case['units'][1]['cache']['output']['path'];second.write_bytes(b'x'*64)
        data=self.data();self.assertEqual(data['unit_results'][1]['reason'],'OUTPUT_INTEGRITY_MISMATCH')
        cached=self.case['units'][1]['cache'];cached['output']['sha256']=hashlib.sha256(b'x'*64).hexdigest()
        cached['check']['subject']=cached['output']['sha256']
        data=self.data();self.assertEqual(data['unit_results'][1]['reason'],'REFERENCE_RESULT_MISMATCH')

    def test_environment_context_policy_and_opaque_dependencies_invalidate_reuse(self):
        original=json.loads(json.dumps(self.case['current']))
        for field in ('environment','context','policy','implementation'):
            with self.subTest(field=field):
                self.case['current'][field]='0'*64
                self.assertEqual(self.data()['actions'],{'WOULD_EXECUTE':100})
                self.case['current']=dict(original)
        self.case['current']['dependency_mode']='OPAQUE_NONCACHEABLE'
        self.assertEqual(self.data()['actions'],{'WOULD_EXECUTE':100})

    def test_selected_baseline_and_unknown_effects_block_instead_of_blind_reexecution(self):
        self.case['units'][0]['cache']['effect_state']='UNCERTAIN_EFFECT'
        data=self.data();self.assertEqual(data['unit_results'][0]['reason'],'UNRECONCILED_EFFECT')
        self.case['selected_baseline']='0'*64
        data=self.data();self.assertEqual(data['actions'],{'WOULD_BLOCK':100})
        self.assertEqual(data['unit_results'][1]['reason'],'STALE_SELECTED_BASELINE')

    def test_success_alone_and_mismatched_check_subject_are_not_reuse(self):
        self.case['units'][0]['cache']['acceptance_status']='NOT_ACCEPTED'
        self.case['units'][1]['cache']['check']['subject']='0'*64
        self.case['units'][2]['cache']['check']['status']='NOT_RUN'
        data=self.data()
        self.assertEqual(data['unit_results'][0]['reason'],'BASELINE_NOT_ACCEPTED')
        self.assertEqual(data['unit_results'][1]['action'],'WOULD_VALIDATE')
        self.assertEqual(data['unit_results'][2]['reason'],'CHECK_NOT_RUN')

    def test_mutated_inputs_and_omitted_duplicate_units_are_not_the_prespecified_fixture(self):
        path=self.root/self.case['units'][0]['current_input']['path'];path.write_bytes(b'x'*4096)
        self.case['units'][0]['current_input']['sha256']=hashlib.sha256(b'x'*4096).hexdigest()
        result=self.call();self.assertEqual(json.loads(result.stdout)['error'],'PB22_FIXTURE_INPUT_MUTATED')
        removed=self.case['units'].pop()
        result=self.call();self.assertEqual(json.loads(result.stdout)['error'],'PB22_CARDINALITY_MISMATCH')
        self.case['units'].append(removed)
        original=self.preparation.payload(0,1);path.write_bytes(original)
        self.case['units'][0]['current_input']['sha256']=hashlib.sha256(original).hexdigest()
        self.case['units'][1]['ordinal']=0
        result=self.call();self.assertEqual(json.loads(result.stdout)['error'],'PB22_CARDINALITY_MISMATCH')

    def test_unsafe_output_paths_reject_and_reference_state_cannot_claim_native_reuse(self):
        self.case['units'][0]['cache']['output']['path']='../outside'
        result=self.call();self.assertEqual(result.returncode,1,result.stdout)
        self.assertEqual(json.loads(result.stdout)['error'],'UNSAFE_EVIDENCE_PATH')
        result=self.call(document=False)
        self.assertEqual(json.loads(result.stdout)['error'],'REFERENCE_FIXTURE_NOT_NATIVE_REUSE')

    def test_rehashed_old_output_or_forged_baseline_binding_cannot_create_reuse(self):
        cached=self.case['units'][80]['cache']
        cached['input_digest']=self.case['units'][80]['current_input']['sha256']
        data=self.data()
        self.assertEqual(data['unit_results'][80]['action'],'WOULD_EXECUTE')
        self.assertEqual(data['unit_results'][80]['reason'],'BASELINE_INPUT_BINDING_CHANGED')

    def test_output_links_and_fifo_are_not_silently_missing_content(self):
        cached=self.case['units'][0]['cache'];original=cached['output']['path']
        alias=self.root/'unsafe-output';alias.symlink_to(original)
        cached['output']['path']=alias.name
        result=self.call();self.assertEqual(json.loads(result.stdout)['error'],'UNSAFE_EVIDENCE_PATH')
        alias.unlink();os.mkfifo(alias);result=self.call()
        self.assertEqual(json.loads(result.stdout)['error'],'UNSAFE_EVIDENCE_PATH')
        alias.unlink();os.link(self.root/original,alias);cached['output']['path']=original
        result=self.call();self.assertEqual(json.loads(result.stdout)['error'],'UNSAFE_EVIDENCE_PATH')
