"""Native evidence controls. E0 fixtures and explicitly forged inputs never qualify product claims."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]
REQUIREMENTS=ROOT/'contracts/qualification-requirements-v1.json'
EVIDENCE_SCHEMA=ROOT/'schemas/qualification-record.schema.json'


def sha(raw): return hashlib.sha256(raw).hexdigest()


class EvidenceChecker(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        environment = dict(os.environ)
        if (ROOT/'.cargo-home').is_dir():
            environment.setdefault('CARGO_HOME', str(ROOT/'.cargo-home'))
        build=subprocess.run(['cargo','build','--locked','--offline','-p','xtask'],cwd=ROOT,
            env=environment,capture_output=True,text=True)
        if build.returncode: raise AssertionError(build.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/xtask'
        cls.schema_sha=sha(EVIDENCE_SCHEMA.read_bytes())
        cls.requirement=next(row for row in json.loads(REQUIREMENTS.read_text()) if row['requirement_id']=='LF-VER-011')

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_EVIDENCE_CORE_OBSERVATIONS')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence observation path must stay inside target')
            with Path(destination).open('x') as stream:
                json.dump({'scope':'REAL_NATIVE_CHECKER_SYNTHETIC_INPUT_CONTROLS','commands':cls.observations},stream,indent=2); stream.write('\n')

    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='evidence-native-'); self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name); self.record_path=self.root/'receipt.json'; self.context_path=self.root/'context.json'
        r=self.requirement
        self.context={'schema_version':2,'requirement_id':r['requirement_id'],'verification_case':r['verification_case'],
            'build_identity':'fixture-build-not-a-release','source_sha256':sha(b'fixture source snapshot'),
            'fixture_identity':'synthetic-hostile-receipts','profile':'E0_DOCUMENT_FIXTURE',
            'selected_store':'SQLITE_WAL','target':'SYNTHETIC_CHECKER_INPUT','features':['fresh_workers'],
            'tool_identity':'synthetic-tool-binding','observation_kind':'DOCUMENT_FIXTURE','evidence_schema_sha256':self.schema_sha}
        self.receipt={'schema_version':'1.1-final','requirement_id':r['requirement_id'],'verification_case':r['verification_case'],
            'command':'synthetic checker fixture; not a product invocation','expected':r['pass_criterion'],
            'reviewer':'synthetic fixture author; not independent product review','evidence_level':'E0','synthetic':True,
            'build_identity':self.context['build_identity'],'source_sha256':self.context['source_sha256'],
            'fixture_identity':self.context['fixture_identity'],'profile':self.context['profile'],'method':r['verification_method'],
            'executed_at':'2026-10-17T10:00:00Z','observations':['Synthetic checker-input observation only; no product guarantee.'],
            'verdict':'PASS','raw_evidence':[]}
        self.context.update({key:self.receipt[key] for key in ('command','executed_at','reviewer')})
        self.manifests={
            'build_manifest':{key:self.context[key] for key in ('build_identity','source_sha256','selected_store','target','features','tool_identity','evidence_schema_sha256')},
            'fixture_manifest':{'fixture_identity':self.context['fixture_identity'],'observation_kind':'DOCUMENT_FIXTURE'},
            'profile_manifest':{key:self.context[key] for key in ('profile','selected_store','target','features')},
            'observations':{'verification_case':r['verification_case'],'requirement_id':r['requirement_id'],
                'command':self.receipt['command'],'executed_at':self.receipt['executed_at'],'reviewer':self.receipt['reviewer'],
                'observations':self.receipt['observations'],'observation_kind':'DOCUMENT_FIXTURE',
                'case_results':[{'case_id':r['verification_case'],'verdict':'PASS'}]}}
        for value in self.manifests.values(): value['synthetic']=True

    def write(self):
        self.receipt['raw_evidence']=[]
        for role,body in self.manifests.items():
            raw=json.dumps(body,sort_keys=True,separators=(',',':')).encode()
            name=sha(raw)+'.json'; (self.root/name).write_bytes(raw)
            self.receipt['raw_evidence'].append({'role':role,'path':name,'sha256':sha(raw),'size_bytes':len(raw)})
        self.record_path.write_text(json.dumps(self.receipt)); self.context_path.write_text(json.dumps(self.context))

    def call(self, document=True, write=True):
        if write:self.write()
        args=[str(self.binary),'evidence','check','--record',str(self.record_path),'--evidence-root',str(self.root),'--expectation',str(self.context_path)]
        if document:args.append('--document-fixture')
        result=subprocess.run(args,capture_output=True,text=True,timeout=10,env={'PATH':'/nonexistent'})
        self.observations.append({'case':self.id(),'argv':args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr,
            'input_sha256':sha(self.record_path.read_bytes()),'expectation_sha256':sha(self.context_path.read_bytes())})
        return result

    def rejects(self, code):
        result=self.call(); self.assertNotEqual(result.returncode,0,result.stdout)
        self.assertIn(code,result.stdout+result.stderr)

    def test_valid_explicit_e0_slice_joins_but_never_qualifies_product(self):
        result=self.call(); self.assertEqual(result.returncode,0,result.stderr+result.stdout)
        data=json.loads(result.stdout)
        self.assertTrue(data['structurally_valid']); self.assertTrue(data['joins_valid'])
        self.assertFalse(data['product_qualification_proven']); self.assertEqual(data['evidence_level'],'E0')

    def coverage(self, entries, document=True, **changes):
        index={'schema_version':1,'scope':'ALL_ACTIVE_MANDATORY',
            'selection':{key:self.context[key] for key in ('build_identity','source_sha256','profile',
                'selected_store','target','features','tool_identity','evidence_schema_sha256')},'receipts':entries}
        index.update(changes)
        path=self.root/'coverage-index.json'; path.write_text(json.dumps(index))
        args=[str(self.binary),'evidence','coverage','--index',str(path),'--evidence-root',str(self.root)]
        if document:args.append('--document-fixture')
        result=subprocess.run(args,capture_output=True,text=True,timeout=60,env={'PATH':'/nonexistent'})
        self.observations.append({'case':self.id(),'argv':args,'exit_code':result.returncode,'stdout':result.stdout,
            'stderr':result.stderr,'index_sha256':sha(path.read_bytes())})
        return result

    def test_empty_coverage_reports_every_active_requirement_missing(self):
        result=self.coverage([])
        self.assertEqual(result.returncode,1,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        rows=json.loads(REQUIREMENTS.read_text())
        required={row['requirement_id'] for row in rows if row['priority']=='MANDATORY'}
        self.assertEqual({item['requirement_id'] for item in report['missing']},required)
        self.assertEqual(report['required_count'],228)
        self.assertFalse(report['coverage_complete'])
        self.assertFalse(report['product_qualification_proven'])

    def claim_document(self):
        return {'schema_version':1,'release_qualified':False,'claims':[{
            'claim_id':'native-checker-fixture','status':'IMPLEMENTED_NOT_QUALIFIED',
            'description':'Synthetic claims-input control; not a qualified product claim.',
            'requirement_ids':['LF-VER-011'],'verification_cases':['VT-VER-011'],
            'selected_profiles':[self.context['profile']],'qualification_receipts':[],
            'limitations':['Synthetic input only; independent qualification not established.']}]}

    def claims_check(self, claims=None, selection=None):
        claims=claims if claims is not None else self.claim_document()
        selection=selection if selection is not None else {key:self.context[key] for key in (
            'build_identity','source_sha256','profile','selected_store','target','features','tool_identity','evidence_schema_sha256')}
        path=self.root/'claims.json'; path.write_text(json.dumps(claims))
        selected=self.root/'current-selection.json'; selected.write_text(json.dumps(selection))
        args=[str(self.binary),'evidence','claims','--claims',str(path),'--selection',str(selected),'--evidence-root',str(self.root)]
        result=subprocess.run(args,capture_output=True,text=True,timeout=10,env={'PATH':'/nonexistent'})
        self.observations.append({'case':self.id(),'argv':args,'exit_code':result.returncode,'stdout':result.stdout,
            'stderr':result.stderr,'claims_sha256':sha(path.read_bytes()),'selection_sha256':sha(selected.read_bytes())})
        return result

    def test_fixture_receipt_cannot_qualify_a_public_claim(self):
        self.write(); claims=self.claim_document()
        claims['claims'][0]['status']='QUALIFIED'
        claims['claims'][0]['qualification_receipts']=[{'record':'receipt.json','expectation':'context.json'}]
        result=self.claims_check(claims)
        self.assertEqual(result.returncode,1,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['error'],'SYNTHETIC_PRODUCT_EVIDENCE')

    def test_actual_public_claims_preserve_implemented_not_qualified(self):
        claims=json.loads((ROOT/'docs/claims.json').read_text())
        self.context['profile']='NATIVE_EVIDENCE_CHECKER_LOCAL_SNAPSHOT'
        result=self.claims_check(claims); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        self.assertEqual(report['claims'][0]['status'],'IMPLEMENTED_NOT_QUALIFIED')
        for key in ('product_qualification_proven','source_authenticity_proven','release_accepted'):
            self.assertFalse(report[key])

    def test_unqualified_claim_still_requires_a_well_formed_selected_source_digest(self):
        for digest in ('not-a-sha256','a'*63,'g'*64,'A'*64):
            with self.subTest(digest=digest):
                selection={key:self.context[key] for key in ('build_identity','source_sha256','profile',
                    'selected_store','target','features','tool_identity','evidence_schema_sha256')}
                selection['source_sha256']=digest
                result=self.claims_check(selection=selection)
                self.assertEqual(result.returncode,1,result.stdout+result.stderr)
                self.assertEqual(json.loads(result.stdout)['error'],'INVALID_SELECTION')

    def test_claims_reject_unknown_duplicate_or_wrong_requirement_case_mappings(self):
        for field,value in [('requirement_ids',['LF-UNKNOWN-001']),('requirement_ids',['LF-VER-011']*2),
                            ('verification_cases',['VT-GOV-001']),('verification_cases',['VT-VER-011']*2),
                            ('selected_profiles',['other-profile']),('status','PASSED'),('limitations',[])]:
            with self.subTest(field=field,value=value):
                claims=self.claim_document(); claims['claims'][0][field]=value
                result=self.claims_check(claims)
                self.assertEqual(result.returncode,1,result.stdout+result.stderr)
                self.assertFalse(json.loads(result.stdout)['joins_valid'])
        claims=self.claim_document(); claims['claims'].append(dict(claims['claims'][0]))
        self.assertEqual(json.loads(self.claims_check(claims).stdout)['error'],'INVALID_CLAIMS')
        claims=self.claim_document(); claims['release_qualified']=True
        self.assertEqual(json.loads(self.claims_check(claims).stdout)['error'],'RELEASE_GATE_REQUIRED')

    def forged_nonfixture_input(self, verdict='PASS'):
        # Deliberately false input labels exercise fail-closed claim approval;
        # these are hostile test data, never retained as product observations.
        self.receipt['evidence_level']='E1'; self.receipt['synthetic']=False
        self.receipt['verdict']=verdict
        if verdict!='PASS':self.receipt['reason']='Forged negative-control verdict, not product evidence.'
        self.context['observation_kind']='FORGED_NONFIXTURE_NEGATIVE_CONTROL'
        for manifest in self.manifests.values():
            manifest['synthetic']=False
            if 'observation_kind' in manifest:manifest['observation_kind']=self.context['observation_kind']
        self.manifests['observations']['case_results'][0]['verdict']=verdict
        self.write()

    def test_forged_nonfixture_pass_set_cannot_self_approve_a_public_claim(self):
        claims=self.claim_document(); claims['claims'][0]['status']='QUALIFIED'
        result=self.claims_check(claims)
        self.assertEqual(json.loads(result.stdout)['error'],'CLAIM_EVIDENCE_INCOMPLETE')
        self.forged_nonfixture_input()
        claims['claims'][0]['qualification_receipts']=[{'record':'receipt.json','expectation':'context.json'}]
        result=self.claims_check(claims)
        self.assertEqual(result.returncode,1,result.stdout)
        self.assertEqual(json.loads(result.stdout)['error'],'CLAIM_APPROVAL_NOT_IMPLEMENTED')

    def test_claims_keep_nonpass_without_promoting_it(self):
        for verdict in ('FAIL','BLOCKED','NOT_RUN','INCONCLUSIVE'):
            with self.subTest(verdict=verdict):
                self.forged_nonfixture_input(verdict)
                claims=self.claim_document()
                claims['claims'][0]['qualification_receipts']=[{'record':'receipt.json','expectation':'context.json'}]
                result=self.claims_check(claims); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                report=json.loads(result.stdout)
                self.assertEqual(report['claims'][0]['evidence_verdicts'],[{'requirement_id':'LF-VER-011','verdict':verdict}])
                self.assertFalse(report['claims'][0]['qualification_approved'])
                claims['claims'][0]['status']='QUALIFIED'
                self.assertEqual(json.loads(self.claims_check(claims).stdout)['error'],'CLAIM_EVIDENCE_INCOMPLETE')

    def test_claim_receipts_must_match_independently_selected_source_and_build(self):
        self.forged_nonfixture_input()
        claims=self.claim_document()
        claims['claims'][0]['qualification_receipts']=[{'record':'receipt.json','expectation':'context.json'}]
        for field,value in [('source_sha256','0'*64),('build_identity','stale-build'),('target','other-platform'),
                            ('selected_store','REDB_SNAPSHOT'),('features',['other-feature']),('tool_identity','other-tool')]:
            with self.subTest(field=field):
                selection={key:self.context[key] for key in ('build_identity','source_sha256','profile',
                    'selected_store','target','features','tool_identity','evidence_schema_sha256')}
                selection[field]=value
                result=self.claims_check(claims,selection)
                self.assertEqual(json.loads(result.stdout)['error'],'CLAIM_SELECTION_MISMATCH')

    def test_claims_refuse_duplicate_unmapped_missing_and_unsafe_evidence(self):
        self.forged_nonfixture_input()
        reference={'record':'receipt.json','expectation':'context.json'}
        claims=self.claim_document(); claims['claims'][0]['qualification_receipts']=[reference,reference]
        self.assertEqual(json.loads(self.claims_check(claims).stdout)['error'],'INVALID_CLAIM_MAPPING')
        claims['claims'][0]['requirement_ids']=['LF-GOV-001']; claims['claims'][0]['verification_cases']=['VT-GOV-001']
        claims['claims'][0]['qualification_receipts']=[reference]
        self.assertEqual(json.loads(self.claims_check(claims).stdout)['error'],'INVALID_CLAIM_MAPPING')
        for path in ('missing-receipt.json','../receipt.json'):
            claims=self.claim_document(); claims['claims'][0]['qualification_receipts']=[dict(reference,record=path)]
            self.assertEqual(json.loads(self.claims_check(claims).stdout)['error'],'UNSAFE_EVIDENCE_PATH')
        claims=self.claim_document(); claims['claims'][0]['qualification_receipts']=[reference]*513
        self.assertEqual(json.loads(self.claims_check(claims).stdout)['error'],'RESOURCE_LIMIT')

    def applicability(self, **changes):
        selection={key:self.context[key] for key in ('build_identity','source_sha256','profile',
            'selected_store','target','features','tool_identity','evidence_schema_sha256')}
        declaration={'schema_version':1,'declaration_kind':'CANDIDATE_SELECTION_ONLY',
            'registry_sha256':sha(REQUIREMENTS.read_bytes()),
            'selection':selection,'declared_by':'synthetic selection author; not an approver',
            'declared_at':'2026-10-17T10:00:00Z','shipped_extensions':{
                name:name in selection['features'] for name in ('reusable_workers','legacy_blueprint_importer')}}
        declaration.update(changes)
        raw=json.dumps(declaration).encode(); path=self.root/'candidate-selection.json'; path.write_bytes(raw)
        return {'schema_version':2,'scope':'SELECTED_ACTIVE_MANDATORY',
            'applicability':{'path':path.name,'sha256':sha(raw),'size_bytes':len(raw)}}

    def test_declared_applicability_excludes_only_source_conditional_rows(self):
        result=self.coverage([],**self.applicability())
        self.assertEqual(result.returncode,1,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        self.assertEqual(report['required_count'],226)
        self.assertEqual({row['requirement_id'] for row in report['excluded']},{'LF-BPT-008','LF-RUN-008'})
        self.assertIn('LF-SEC-015',{row['requirement_id'] for row in report['missing']})
        self.assertFalse(report['selection_approval_proven'])
        self.assertEqual(report['applicability_provenance']['sha256'],self.applicability()['applicability']['sha256'])

    def test_applicability_matrix_never_excludes_unconditional_requirements(self):
        r1={row['requirement_id'] for row in json.loads(REQUIREMENTS.read_text())
            if row['priority']=='MANDATORY' and row['scope']=='R1'}
        self.assertEqual(len(r1),225)
        for store in ('SQLITE_WAL','SQLITE_ROLLBACK','REDB_SNAPSHOT'):
            for reusable in (False,True):
                for legacy in (False,True):
                    with self.subTest(store=store,reusable=reusable,legacy=legacy):
                        self.context['selected_store']=store
                        self.context['features']=['fresh_workers']+(['reusable_workers'] if reusable else [])+(
                            ['legacy_blueprint_importer'] if legacy else [])
                        result=self.coverage([],**self.applicability()); report=json.loads(result.stdout)
                        self.assertEqual(result.returncode,1,result.stdout)
                        expected=r1|({'LF-SEC-015'} if store=='SQLITE_WAL' else set())|(
                            {'LF-RUN-008'} if reusable else set())|({'LF-BPT-008'} if legacy else set())
                        self.assertEqual({row['requirement_id'] for row in report['missing']},expected)
                        self.assertEqual(report['required_count'],len(expected))
                        self.assertFalse(report['selection_approval_proven']); self.assertFalse(report['release_accepted'])

    def test_rehashed_wrong_selection_provenance_and_unconditional_exclusions_reject(self):
        for change in ({'registry_sha256':'0'*64},{'declared_by':' '},{'declared_at':'2026-02-30T10:00:00Z'},
                       {'declaration_kind':'APPROVED_PROFILE'},{'schema_version':2},
                       {'excluded_requirements':['LF-GOV-001']},
                       {'shipped_extensions':{'reusable_workers':True,'legacy_blueprint_importer':False}},
                       {'selection':dict(self.context,selected_store='REDB_SNAPSHOT')}):
            with self.subTest(change=change):
                result=self.coverage([],**self.applicability(**change))
                self.assertEqual(result.returncode,1,result.stdout)
                self.assertEqual(json.loads(result.stdout)['error'],'INVALID_APPLICABILITY')

    def test_applicability_requires_exact_digest_safe_path_and_declaration(self):
        options=self.applicability(); options['applicability']['sha256']='0'*64
        result=self.coverage([],**options)
        self.assertEqual(json.loads(result.stdout)['error'],'INVALID_APPLICABILITY')
        options=self.applicability(); options['applicability']['size_bytes']+=1
        result=self.coverage([],**options)
        self.assertEqual(json.loads(result.stdout)['error'],'INVALID_APPLICABILITY')
        for path in ('../candidate-selection.json','selection-link.json'):
            options=self.applicability(); options['applicability']['path']=path
            if path=='selection-link.json':(self.root/path).symlink_to('candidate-selection.json')
            result=self.coverage([],**options)
            self.assertEqual(json.loads(result.stdout)['error'],'UNSAFE_EVIDENCE_PATH')
        result=self.coverage([],schema_version=2,scope='SELECTED_ACTIVE_MANDATORY')
        self.assertEqual(json.loads(result.stdout)['error'],'INVALID_COVERAGE')

    def test_complete_selected_fixture_requires_every_active_case_and_refuses_excluded_receipts(self):
        all_entries=self.full_fixture_coverage()
        excluded={'LF-RUN-008.receipt.json','LF-BPT-008.receipt.json'}
        entries=[entry for entry in all_entries if entry['record'] not in excluded]
        result=self.coverage(entries,**self.applicability()); report=json.loads(result.stdout)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(report['required_count'],226); self.assertTrue(report['coverage_complete'])
        self.assertFalse(report['product_qualification_proven']); self.assertFalse(report['selection_approval_proven'])
        result=self.coverage([entry for entry in entries if entry['record']!='LF-SEC-015.receipt.json'],**self.applicability())
        self.assertEqual(json.loads(result.stdout)['missing'],[{'requirement_id':'LF-SEC-015','verification_case':'VT-SEC-015'}])
        result=self.coverage(all_entries,**self.applicability())
        self.assertEqual(result.returncode,1,result.stdout)
        self.assertEqual([row['error'] for row in json.loads(result.stdout)['invalid']],['INACTIVE_REQUIREMENT']*2)

    def full_fixture_coverage(self):
        entries=[]
        for row in json.loads(REQUIREMENTS.read_text()):
            if row['priority']!='MANDATORY':continue
            for key in ('requirement_id','verification_case'):
                self.receipt[key]=row[key]; self.context[key]=row[key]; self.manifests['observations'][key]=row[key]
            self.manifests['observations']['case_results'][0]['case_id']=row['verification_case']
            self.receipt['expected']=row['pass_criterion']; self.receipt['method']=row['verification_method']
            self.write()
            record=row['requirement_id']+'.receipt.json'; expectation=row['requirement_id']+'.expectation.json'
            (self.root/record).write_bytes(self.record_path.read_bytes())
            (self.root/expectation).write_bytes(self.context_path.read_bytes())
            entries.append({'record':record,'expectation':expectation})
        return entries

    def test_complete_e0_coverage_is_only_fixture_coverage_and_rejects_product_mode(self):
        entries=self.full_fixture_coverage()
        result=self.coverage(entries)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        self.assertTrue(report['coverage_complete']); self.assertEqual(report['validated_count'],228)
        self.assertEqual(report['missing'],[]); self.assertEqual(report['invalid'],[])
        self.assertEqual(report['mode'],'DOCUMENT_FIXTURE_ONLY')
        self.assertFalse(report['product_qualification_proven']); self.assertFalse(report['release_accepted'])
        result=self.coverage(entries,document=False)
        self.assertEqual(result.returncode,1,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        self.assertEqual(report['validated_count'],0); self.assertEqual(len(report['missing']),228)
        self.assertEqual(len(report['invalid']),228)
        self.assertTrue(all(item['error']=='SYNTHETIC_PRODUCT_EVIDENCE' for item in report['invalid']))

    def test_duplicate_coverage_record_never_hides_missing_requirements(self):
        self.write()
        alias=self.root/'alias-receipt.json'; alias.write_bytes(self.record_path.read_bytes())
        entries=[{'record':name,'expectation':'context.json'} for name in ('receipt.json',alias.name)]
        result=self.coverage(entries); self.assertEqual(result.returncode,1,result.stdout)
        report=json.loads(result.stdout)
        self.assertEqual(report['duplicates'],[{'requirement_id':'LF-VER-011','count':2}])
        self.assertEqual(len(report['missing']),227)

    def test_coverage_preserves_nonpass_and_refuses_na(self):
        for verdict in ('FAIL','BLOCKED','NOT_RUN','INCONCLUSIVE','NOT_APPLICABLE'):
            with self.subTest(verdict=verdict):
                self.receipt['verdict']=verdict; self.receipt['reason']='Synthetic coverage outcome control.'
                self.manifests['observations']['case_results'][0]['verdict']=verdict
                self.write(); result=self.coverage([{'record':'receipt.json','expectation':'context.json'}])
                self.assertEqual(result.returncode,1,result.stdout)
                report=json.loads(result.stdout)
                if verdict=='NOT_APPLICABLE':
                    self.assertEqual(report['invalid'][0]['error'],'INVALID_EVIDENCE')
                else:
                    self.assertEqual(report['non_pass'],[{'requirement_id':'LF-VER-011',
                        'verification_case':'VT-VER-011','verdict':verdict}])
                    self.assertEqual(len(report['missing']),227)

    def test_coverage_requires_one_common_selected_build_profile_and_tool(self):
        self.write()
        for key,value in [('build_identity','other-build'),('source_sha256','0'*64),('profile','other-profile'),
                          ('selected_store','REDB_SNAPSHOT'),('target','other-target'),('features',[]),
                          ('tool_identity','other-tool')]:
            with self.subTest(key=key):
                selection={field:self.context[field] for field in ('build_identity','source_sha256','profile',
                    'selected_store','target','features','tool_identity','evidence_schema_sha256')}
                selection[key]=value
                result=self.coverage([{'record':'receipt.json','expectation':'context.json'}],selection=selection)
                report=json.loads(result.stdout)
                self.assertEqual(result.returncode,1,result.stdout)
                self.assertEqual(report['invalid'][0]['error'],'COVERAGE_SELECTION_MISMATCH')

    def test_coverage_refuses_exclusions_unsafe_paths_and_unbounded_indices(self):
        result=self.coverage([],exclusions=['LF-VER-011'])
        self.assertEqual(json.loads(result.stdout)['error'],'INVALID_COVERAGE')
        self.write()
        link=self.root/'receipt-link.json'; link.symlink_to('receipt.json')
        for path in ('../receipt.json',link.name,'missing.json'):
            result=self.coverage([{'record':path,'expectation':'context.json'}])
            self.assertEqual(result.returncode,1,result.stdout)
            self.assertEqual(json.loads(result.stdout)['invalid'][0]['error'],'UNSAFE_EVIDENCE_PATH')
        result=self.coverage([{'record':'receipt.json','expectation':'context.json'}]*513)
        self.assertEqual(json.loads(result.stdout)['error'],'RESOURCE_LIMIT')

    def test_coverage_shares_raw_byte_budget_across_receipts(self):
        self.write()
        raw=b'x'*(8*1024*1024); path=self.root/'shared-supplement.raw'; path.write_bytes(raw)
        self.receipt['raw_evidence'].append({'path':path.name,'role':'supplement','sha256':sha(raw),'size_bytes':len(raw)})
        self.record_path.write_text(json.dumps(self.receipt))
        result=self.coverage([{'record':'receipt.json','expectation':'context.json'}]*4)
        self.assertEqual(result.returncode,1,result.stdout)
        self.assertIn('RESOURCE_LIMIT',[item['error'] for item in json.loads(result.stdout)['invalid']])

    def test_e0_fixture_cannot_be_presented_as_product_evidence(self):
        result=self.call(document=False)
        self.assertNotEqual(result.returncode,0)
        self.assertIn('SYNTHETIC_PRODUCT_EVIDENCE',result.stdout)

    def test_empty_pass_unknown_case_and_wrong_requirement_join_reject(self):
        for variant in ('observations','case','requirement','expected','method'):
            with self.subTest(variant=variant):
                original=json.loads(json.dumps(self.receipt))
                if variant=='observations':self.receipt['observations']=[]
                elif variant=='case':self.receipt['verification_case']='VT-GOV-001'
                elif variant=='requirement':self.receipt['requirement_id']='LF-BOG-999'
                elif variant=='expected':self.receipt['expected']='self-confirming desired answer'
                else:self.receipt['method']='ANALYSIS'
                self.rejects('INVALID_EVIDENCE')
                self.receipt=original

    def test_null_or_mismatched_identity_and_stale_schema_reject(self):
        for field,value in [('build_identity',None),('source_sha256','0'*64),('fixture_identity','wrong-fixture'),
            ('profile','wrong-profile'),('schema_version','1.0'),('executed_at','2026-02-30T10:00:00Z'),('reviewer','   ')]:
            with self.subTest(field=field):
                original=self.receipt[field]; self.receipt[field]=value
                self.rejects('INVALID_EVIDENCE'); self.receipt[field]=original

    def test_rehashed_wrong_engine_target_features_and_tool_manifest_reject(self):
        for field,value in [('selected_store','REDB_SNAPSHOT'),('target','OTHER_PLATFORM'),
                            ('features',['reusable_workers']),('tool_identity','other-tool'),('evidence_schema_sha256','0'*64)]:
            with self.subTest(field=field):
                original=self.manifests['build_manifest'][field]; self.manifests['build_manifest'][field]=value
                self.rejects('INVALID_EVIDENCE'); self.manifests['build_manifest'][field]=original

    def test_rehashed_substituted_invocation_and_reviewer_reject(self):
        for field,value in [('command','a different invocation'),
                            ('executed_at','2026-10-18T10:00:00Z'),
                            ('reviewer','a substituted reviewer declaration')]:
            with self.subTest(field=field):
                original=self.receipt[field]
                self.receipt[field]=value
                self.manifests['observations'][field]=value
                self.rejects('INVALID_EVIDENCE')
                self.receipt[field]=original
                self.manifests['observations'][field]=original

    def test_missing_invocation_selection_and_legacy_expectation_reject(self):
        for field in ('command','executed_at','reviewer'):
            with self.subTest(field=field):
                original=self.context.pop(field)
                self.rejects('INVALID_EVIDENCE')
                self.context[field]=original
        self.context['schema_version']=1
        self.rejects('INVALID_EVIDENCE')

    def test_rehashed_raw_reviewer_substitution_and_writer_quarantine(self):
        self.manifests['observations']['reviewer']='a different declared reviewer'
        self.rejects('INVALID_EVIDENCE')
        result,output=self.write_receipt()
        self.assertNotEqual(result.returncode,0,result.stdout)
        report=json.loads(result.stdout)
        self.assertTrue(report['quarantined'])
        self.assertEqual((output/report['quarantine_path']).read_bytes(),self.record_path.read_bytes())
        self.assertFalse(list(output.glob('*.receipt.json')))

    def test_skipped_or_failed_required_case_cannot_hide_under_pass(self):
        for verdict in ('NOT_RUN','FAIL','BLOCKED','INCONCLUSIVE','NOT_APPLICABLE'):
            with self.subTest(verdict=verdict):
                self.manifests['observations']['case_results'][0]['verdict']=verdict
                self.rejects('INVALID_EVIDENCE')

    def test_unconditional_na_and_duplicate_json_keys_reject(self):
        self.receipt['verdict']='NOT_APPLICABLE'; self.receipt['reason']='unapproved waiver'
        self.rejects('INVALID_EVIDENCE')
        self.receipt['verdict']='PASS'; self.write()
        raw=self.record_path.read_text(); self.record_path.write_text(raw[:-1]+',"verdict":"PASS"}')
        result=self.call(write=False); self.assertNotEqual(result.returncode,0)

    def test_missing_tampered_traversal_and_symlink_raw_artifacts_reject(self):
        for variant in ('missing','tampered','traversal','symlink','parent-symlink','hardlink','fifo'):
            with self.subTest(variant=variant):
                self.write(); entry=self.receipt['raw_evidence'][0]; original=self.root/entry['path']
                if variant=='missing':original.unlink()
                elif variant=='tampered':original.write_bytes(b'x'*entry['size_bytes'])
                elif variant=='traversal':entry['path']='../outside.json'
                elif variant=='symlink':
                    link=self.root/'alias.json'; link.unlink(missing_ok=True); link.symlink_to(original.name); entry['path']=link.name
                elif variant=='parent-symlink':
                    directory=self.root/'raw-dir'; directory.mkdir(exist_ok=True); (directory/'object.json').write_bytes(original.read_bytes())
                    link=self.root/'dir-link'; link.symlink_to(directory.name,target_is_directory=True); entry['path']='dir-link/object.json'
                elif variant=='hardlink':
                    os.link(original,self.root/'linked-copy.json')
                else:
                    original.unlink(); os.mkfifo(original)
                self.record_path.write_text(json.dumps(self.receipt))
                result=self.call(write=False); self.assertNotEqual(result.returncode,0,result.stdout)

    def write_receipt(self):
        self.write()
        output=self.root/'retained'; output.mkdir(mode=0o700,exist_ok=True)
        result=subprocess.run([str(self.binary),'evidence','write','--record',str(self.record_path),
            '--evidence-root',str(self.root),'--expectation',str(self.context_path),'--out-dir',str(output),'--document-fixture'],
            capture_output=True,text=True,timeout=10,env={'PATH':'/nonexistent'})
        self.observations.append({'case':self.id(),'argv':result.args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result,output

    def test_writer_retains_four_content_addressed_roles_and_reuses_identical_receipt(self):
        first,output=self.write_receipt(); self.assertEqual(first.returncode,0,first.stderr+first.stdout)
        report=json.loads(first.stdout)
        self.assertFalse(report['product_qualification_proven'])
        receipt=output/report['receipt_path']; retained=json.loads(receipt.read_text())
        self.assertEqual(retained['evidence_level'],'E0'); self.assertTrue(retained['synthetic'])
        for entry in retained['raw_evidence']:
            path=output/entry['path']
            self.assertTrue(path.name.startswith(entry['sha256']))
            self.assertEqual(sha(path.read_bytes()),entry['sha256'])
        repeated,_=self.write_receipt(); self.assertEqual(repeated.returncode,0,repeated.stdout)
        self.assertEqual(json.loads(repeated.stdout)['receipt_path'],report['receipt_path'])
        check=subprocess.run([str(self.binary),'evidence','check','--record',str(receipt),'--evidence-root',str(output),
            '--expectation',str(self.context_path),'--document-fixture'],capture_output=True,text=True,timeout=10)
        self.assertEqual(check.returncode,0,check.stdout+check.stderr)

    def test_writer_quarantines_invalid_input_without_creating_a_valid_receipt(self):
        self.receipt['observations']=[]
        result,output=self.write_receipt(); self.assertNotEqual(result.returncode,0)
        report=json.loads(result.stdout)
        self.assertTrue(report['quarantined'])
        self.assertFalse(report['input_valid']); self.assertEqual(report['failure_phase'],'INPUT_VALIDATION')
        self.assertFalse(report['product_qualification_proven'])
        self.assertEqual((output/report['quarantine_path']).read_bytes(),self.record_path.read_bytes())
        self.assertFalse(list(output.glob('*.receipt.json')))

    def test_unreadable_oversized_writer_input_is_not_claimed_as_quarantined(self):
        self.write(); self.record_path.write_bytes(b' '*(1024*1024+1))
        output=self.root/'oversized-output'; output.mkdir(mode=0o700)
        result=subprocess.run([str(self.binary),'evidence','write','--record',str(self.record_path),
            '--evidence-root',str(self.root),'--expectation',str(self.context_path),'--out-dir',str(output),'--document-fixture'],
            capture_output=True,text=True,timeout=10,env={'PATH':'/nonexistent'})
        self.observations.append({'case':self.id(),'argv':result.args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        report=json.loads(result.stdout)
        self.assertNotEqual(result.returncode,0,result.stdout)
        self.assertEqual(report['error'],'RESOURCE_LIMIT')
        self.assertFalse(report['quarantined']); self.assertFalse(report['input_valid'])
        self.assertEqual(report['failure_phase'],'INPUT_VALIDATION')
        self.assertEqual(list(output.iterdir()),[])

    def test_nonpass_classes_are_retained_without_becoming_acceptance(self):
        for verdict in ('FAIL','BLOCKED','NOT_RUN','INCONCLUSIVE'):
            with self.subTest(verdict=verdict):
                self.receipt['verdict']=verdict; self.receipt['reason']='Synthetic retained non-success control.'
                self.manifests['observations']['case_results'][0]['verdict']=verdict
                result=self.call(); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                report=json.loads(result.stdout)
                self.assertEqual(report['verdict'],verdict); self.assertFalse(report['product_qualification_proven'])

    def test_supplied_reference_checker_accepts_same_explicit_e0_fixture(self):
        import importlib.util
        spec=importlib.util.spec_from_file_location('frozen_evidence_reference',Path(__file__).with_name('evidence_reference.py'))
        reference=importlib.util.module_from_spec(spec); spec.loader.exec_module(reference)
        self.write()
        errors=reference.validate_record(self.receipt,[self.requirement],self.root,qualification=False)
        self.assertEqual(errors,[])
        result=self.call(write=False); self.assertEqual(result.returncode,0,result.stdout+result.stderr)

    def test_native_schema_matches_reference_on_canonical_json_boundary_corpus(self):
        import importlib.util
        spec=importlib.util.spec_from_file_location('frozen_schema_oracle',Path(__file__).with_name('evidence_reference.py'))
        reference=importlib.util.module_from_spec(spec); spec.loader.exec_module(reference)
        self.write(); original=json.loads(json.dumps(self.receipt)); corpus=[('valid',original)]
        for key in reference.SCHEMA['required']:
            value=dict(original); del value[key]; corpus.append(('missing-'+key,value))
        for key,value in [('unknown',True),('command','\u001c\u0085\u00a0\u2028'),('reviewer','\u200b'),
                          ('source_sha256','0'*63),('evidence_level','E9'),('synthetic','false'),
                          ('method','UNKNOWN'),('build_identity',None),
                          ('observations',[]),('observations',[' ']),('observations',['x']*1025),
                          ('raw_evidence',original['raw_evidence']*33)]:
            item=dict(original); item[key]=value; corpus.append((key+'-'+str(type(value)),item))
        for verdict in ('FAIL','BLOCKED','NOT_RUN','NOT_APPLICABLE','INCONCLUSIVE'):
            item=dict(original,verdict=verdict,build_identity=None,source_sha256=None)
            corpus.append((verdict+'-no-reason',item))
            corpus.append((verdict+'-reason',dict(item,reason='Schema-only canonical JSON control.')))
        for name,item in corpus:
            with self.subTest(name=name):
                self.record_path.write_text(json.dumps(item))
                result=self.call(write=False)
                self.assertEqual(json.loads(result.stdout)['structurally_valid'],reference.VALIDATOR.is_valid(item),result.stdout)
        # jsonschema silently omits date-time assertion without its optional
        # rfc3339-validator. Native validation must remain strict either way.
        item=dict(original,executed_at='2026-02-30T10:00:00Z')
        self.record_path.write_text(json.dumps(item)); result=self.call(write=False)
        registered='date-time' in reference.FormatChecker.checkers
        self.observations[-1]['reference_date_time_checker_registered']=registered
        self.assertFalse(json.loads(result.stdout)['structurally_valid'])
        self.assertEqual(reference.VALIDATOR.is_valid(item),not registered)

    def test_fixture_kind_cannot_be_laundered_by_changing_level_and_synthetic_flags(self):
        self.receipt['evidence_level']='E2'; self.receipt['synthetic']=False
        for manifest in self.manifests.values():manifest['synthetic']=False
        result=self.call(document=False)
        self.assertNotEqual(result.returncode,0)
        self.assertIn('SYNTHETIC_PRODUCT_EVIDENCE',result.stdout)
        self.assertFalse(json.loads(result.stdout)['product_qualification_proven'])

    def test_duplicate_paths_and_ambiguous_identity_roles_reject(self):
        self.write()
        self.receipt['raw_evidence'].append(dict(self.receipt['raw_evidence'][0]))
        self.record_path.write_text(json.dumps(self.receipt))
        result=self.call(write=False); self.assertNotEqual(result.returncode,0)
        self.write()
        data=dict(self.manifests['build_manifest'],extra_trace='ambiguous second identity')
        raw=json.dumps(data).encode(); path=sha(raw)+'.json'; (self.root/path).write_bytes(raw)
        self.receipt['raw_evidence'].append({'role':'build_manifest','path':path,'sha256':sha(raw),'size_bytes':len(raw)})
        self.record_path.write_text(json.dumps(self.receipt))
        result=self.call(write=False); self.assertNotEqual(result.returncode,0)

    def test_writer_never_repairs_a_conflicting_content_address_silently(self):
        first,output=self.write_receipt(); self.assertEqual(first.returncode,0,first.stdout)
        receipt=json.loads((output/json.loads(first.stdout)['receipt_path']).read_text())
        target=output/receipt['raw_evidence'][0]['path']; bad=b'x'*target.stat().st_size; target.write_bytes(bad)
        repeated,_=self.write_receipt()
        self.assertNotEqual(repeated.returncode,0)
        self.assertIn('EVIDENCE_OBJECT_COLLISION',repeated.stdout)
        self.assertEqual(target.read_bytes(),bad)

    def test_valid_input_with_output_collision_is_not_quarantined_as_invalid_evidence(self):
        first,output=self.write_receipt(); self.assertEqual(first.returncode,0,first.stdout)
        record=json.loads((output/json.loads(first.stdout)['receipt_path']).read_text())
        target=output/record['raw_evidence'][0]['path']; bad=b'x'*target.stat().st_size; target.write_bytes(bad)
        repeated,_=self.write_receipt(); report=json.loads(repeated.stdout)
        self.assertNotEqual(repeated.returncode,0,repeated.stdout)
        self.assertFalse(report['quarantined'])
        self.assertEqual(report['error'],'EVIDENCE_OBJECT_COLLISION')
        self.assertEqual(report['failure_phase'],'RETENTION')
        self.assertTrue(report['input_valid'])
        self.assertFalse((output/'quarantine').exists())
        self.assertEqual(target.read_bytes(),bad)

    def test_calendar_fraction_and_timezone_binding_is_validated(self):
        for timestamp in ('2024-02-29T23:59:59.123+02:30','2026-10-17t10:00:00z','2026-10-17T10:00:00-00:00'):
            with self.subTest(timestamp=timestamp):
                self.receipt['executed_at']=timestamp; self.manifests['observations']['executed_at']=timestamp
                self.context['executed_at']=timestamp
                result=self.call(); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        for timestamp in ('2026-02-29T10:00:00Z','2026-10-17T24:00:00Z','2026-10-17T10:00:00+24:00','2026-10-17T10:00:00'):
            self.receipt['executed_at']=timestamp
            self.rejects('INVALID_EVIDENCE')

    def test_writer_preserves_distinct_roles_even_when_raw_bytes_are_identical(self):
        union={}
        for body in self.manifests.values():union.update(body)
        self.manifests={role:dict(union) for role in self.manifests}
        # Distinct source paths, same bytes and digest, are valid source-schema input.
        self.write()
        for index,entry in enumerate(self.receipt['raw_evidence']):
            raw=(self.root/entry['path']).read_bytes(); entry['path']=f'union-{index}.json'; (self.root/entry['path']).write_bytes(raw)
        self.record_path.write_text(json.dumps(self.receipt))
        output=self.root/'shared-output'; output.mkdir(mode=0o700)
        result=subprocess.run([str(self.binary),'evidence','write','--record',str(self.record_path),'--evidence-root',str(self.root),
            '--expectation',str(self.context_path),'--out-dir',str(output),'--document-fixture'],capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        record=json.loads((output/json.loads(result.stdout)['receipt_path']).read_text())
        self.assertEqual({entry['role'] for entry in record['raw_evidence']},set(self.manifests))
        self.assertEqual(len({entry['path'] for entry in record['raw_evidence']}),4)

    def test_oversized_record_and_declared_raw_size_reject_before_consumption(self):
        self.write(); self.record_path.write_bytes(b' '*(1024*1024+1))
        result=self.call(write=False); self.assertNotEqual(result.returncode,0)
        self.assertIn('RESOURCE_LIMIT',result.stdout)
        self.write(); self.receipt['raw_evidence'][0]['size_bytes']=9*1024*1024
        self.record_path.write_text(json.dumps(self.receipt))
        result=self.call(write=False); self.assertNotEqual(result.returncode,0)
        self.assertIn('RESOURCE_LIMIT',result.stdout)
