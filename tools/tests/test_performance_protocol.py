"""Native prospective-governance controls. Synthetic E0 inputs never prove performance."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class PerformanceProtocol(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        environment = dict(os.environ)
        if (ROOT/'.cargo-home').is_dir():
            environment.setdefault('CARGO_HOME', str(ROOT/'.cargo-home'))
        result=subprocess.run(['cargo','build','--locked','--offline','-p','xtask'],cwd=ROOT,
            env=environment,capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/xtask'
        identity=subprocess.run([str(cls.binary),'performance','analysis-identity'],capture_output=True,text=True,timeout=15)
        if identity.returncode:raise AssertionError(identity.stderr)
        cls.analysis_manifest=json.loads(identity.stdout)
        fixture=subprocess.run([str(cls.binary),'performance-fixture','identity'],capture_output=True,text=True,timeout=15)
        if fixture.returncode:raise AssertionError(fixture.stderr)
        cls.pb22_manifest=json.loads(fixture.stdout)
        fixture=subprocess.run([str(cls.binary),'performance-fixture','startup-identity'],capture_output=True,text=True,timeout=15)
        if fixture.returncode:raise AssertionError(fixture.stderr)
        cls.startup_manifest=json.loads(fixture.stdout)
        fixture=subprocess.run([str(cls.binary),'performance-fixture','planning-identity'],capture_output=True,text=True,timeout=15)
        if fixture.returncode:raise AssertionError(fixture.stderr)
        cls.planning_manifest=json.loads(fixture.stdout)
        fixture=subprocess.run([str(cls.binary),'performance-fixture','coordinator-identity'],capture_output=True,text=True,timeout=15)
        if fixture.returncode:raise AssertionError(fixture.stderr)
        cls.coordinator_manifest=json.loads(fixture.stdout)
        fixture=subprocess.run([str(cls.binary),'performance-fixture','handoff-identity'],capture_output=True,text=True,timeout=15)
        if fixture.returncode:raise AssertionError(fixture.stderr)
        cls.handoff_manifest=json.loads(fixture.stdout)
        fixture=subprocess.run([str(cls.binary),'performance-fixture','mapping-identity'],capture_output=True,text=True,timeout=15)
        if fixture.returncode:raise AssertionError(fixture.stderr)
        cls.mapping_manifest=json.loads(fixture.stdout)
        cls.distribution_manifests={}
        for variant in ('native','web'):
            fixture=subprocess.run([str(cls.binary),'performance-fixture',f'distribution-{variant}-identity'],capture_output=True,text=True,timeout=15)
            if fixture.returncode:raise AssertionError(fixture.stderr)
            cls.distribution_manifests[variant]=json.loads(fixture.stdout)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_PERFORMANCE_GOVERNANCE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep governance packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'REAL_NATIVE_GOVERNANCE_CHECKER_E0_INPUTS','commands':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='performance-governance-')
        self.addCleanup(self.temporary.cleanup); self.root=Path(self.temporary.name)
        self.decision=json.loads((ROOT/'docs/decisions/B01.json').read_text())
        self.protocol=json.loads((ROOT/self.decision['protocol']['path']).read_text())
        self.decision.update(status='APPROVAL_DECLARED',synthetic=True)
        self.decision['direction_source']=self.reference('direction.txt',b'SYNTHETIC E0 GOVERNANCE DIRECTION INPUT')
        self.protocol.update(synthetic=True,registered_at='2026-10-17T00:00:00Z',reference_machine='E0-machine',
            target_profile='E0-target-not-approved',random_seed='1'*64)
        for reference in self.analysis_manifest['source_files']:
            path=self.root/reference['path']; path.parent.mkdir(parents=True,exist_ok=True)
            path.write_bytes((ROOT/reference['path']).read_bytes())
        self.protocol['analysis']=self.reference('analysis.json',json.dumps(self.analysis_manifest).encode())
        self.protocol['baseline']=self.reference('baseline.raw',b'E0 MATCHED BASELINE DECLARATION ONLY')
        self.protocol['excluded_pilots']=[self.reference('pilot.raw',b'E0 PILOT MUST NEVER CONFIRM')]
        for workload in self.protocol['workloads']:
            workload.update(fixture_identity='synthetic-'+workload['metric'],warmup_trials=1,measured_trials=2)
            if workload['metric']=='reuse_100_80':workload['fixture_identity']=self.pb22_manifest['fixture_identity']
            if workload['metric']=='startup':workload['fixture_identity']=self.startup_manifest['fixture_identity']
            if workload['metric']=='planning':workload['fixture_identity']=self.planning_manifest['fixture_identity']
            if workload['metric']=='coordinator':workload['fixture_identity']=self.coordinator_manifest['fixture_identity']
            if workload['metric']=='handoff':workload['fixture_identity']=self.handoff_manifest['fixture_identity']
            if workload['metric']=='mapping':workload['fixture_identity']=self.mapping_manifest['fixture_identity']
            if workload['metric'].startswith('distribution_'):
                workload['fixture_identity']=self.distribution_manifests[workload['metric'].removeprefix('distribution_')]['fixture_identity']
        for reference in self.pb22_manifest['source_files']:
            path=self.root/reference['path'];path.parent.mkdir(parents=True,exist_ok=True)
            path.write_bytes((ROOT/reference['path']).read_bytes())
        fixture_path=self.root/self.pb22_manifest['artifact_path'];fixture_path.parent.mkdir(parents=True,exist_ok=True)
        fixture_path.write_text(json.dumps(self.pb22_manifest))
        for reference in self.startup_manifest['source_files']:
            path=self.root/reference['path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes((ROOT/reference['path']).read_bytes())
        path=self.root/self.startup_manifest['artifact_path'];path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(self.startup_manifest))
        for reference in self.planning_manifest['source_files']:
            path=self.root/reference['path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes((ROOT/reference['path']).read_bytes())
        path=self.root/self.planning_manifest['artifact_path'];path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(self.planning_manifest))
        for reference in self.coordinator_manifest['source_files']:
            path=self.root/reference['path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes((ROOT/reference['path']).read_bytes())
        path=self.root/self.coordinator_manifest['artifact_path'];path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(self.coordinator_manifest))
        for reference in self.handoff_manifest['source_files']:
            path=self.root/reference['path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes((ROOT/reference['path']).read_bytes())
        path=self.root/self.handoff_manifest['artifact_path'];path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(self.handoff_manifest))
        for reference in self.mapping_manifest['source_files']:
            path=self.root/reference['path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes((ROOT/reference['path']).read_bytes())
        path=self.root/self.mapping_manifest['artifact_path'];path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(self.mapping_manifest))
        for manifest in self.distribution_manifests.values():
            for reference in manifest['source_files']:
                path=self.root/reference['path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes((ROOT/reference['path']).read_bytes())
            path=self.root/manifest['artifact_path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(manifest))
        self.approval={'schema_version':1,'synthetic':True,'kind':'PROSPECTIVE_PROTOCOL_APPROVAL',
            'scope':'B01_ONLY_NOT_B02','protocol_sha256':'0'*64,
            'direction_sha256':self.decision['direction_source']['sha256'],
            'approved_by':'synthetic fixture operator; not an actual approval','approved_at':'2026-10-17T01:00:00Z'}
        self.context={'schema_version':2,'synthetic':True,'protocol_sha256':'0'*64,'approval_sha256':'0'*64,
            'direction_sha256':self.decision['direction_source']['sha256'],'campaign_id':'E0-campaign',
            'source_sha256':hashlib.sha256(b'E0 SOURCE IDENTITY').hexdigest(),'build_identity':'E0-not-a-product-build',
            'reference_machine':self.protocol['reference_machine'],'target_profile':self.protocol['target_profile'],
            'selected_store':'SQLITE_WAL','features':list(self.protocol['features'])}
        sample_raw=self.reference('sample.raw',b'SYNTHETIC E0 GOVERNANCE INPUT, NO PERFORMANCE OBSERVED')
        self.campaign={key:self.context[key] for key in ('schema_version','synthetic','campaign_id','protocol_sha256',
            'source_sha256','build_identity','reference_machine','target_profile','selected_store','features')}
        self.campaign.update(purpose='CONFIRMATION',sampling_started_at='2026-10-18T00:00:00Z',
            planned_workloads=[row['metric'] for row in self.protocol['workloads']],samples=[])
        for row in self.protocol['workloads']:
            for phase,count in [('WARMUP',1),('MEASUREMENT',2)]:
                for ordinal in range(count):
                    self.campaign['samples'].append({'workload':row['metric'],'phase':phase,'ordinal':ordinal,
                        'executed_at':'2026-10-18T00:00:00Z','outcome':'SUCCEEDED','invalidity_reason':None,'raw':dict(sample_raw)})
        self.write_bundle()

    def reference(self,name,raw):
        (self.root/name).write_bytes(raw)
        return {'path':name,'sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)}

    def write_bundle(self, rebind_approval=True):
        self.decision['protocol']=self.reference('protocol.json',json.dumps(self.protocol).encode())
        if rebind_approval:self.approval['protocol_sha256']=self.decision['protocol']['sha256']
        self.decision['approval']=self.reference('approval.json',json.dumps(self.approval).encode())
        self.context['protocol_sha256']=self.decision['protocol']['sha256']
        self.context['approval_sha256']=self.decision['approval']['sha256']
        self.campaign['protocol_sha256']=self.decision['protocol']['sha256']
        for name,value in [('decision',self.decision),('campaign',self.campaign),('expectation',self.context)]:
            (self.root/(name+'.json')).write_text(json.dumps(value))

    def call(self, *options, actual=False, document=True, write=True):
        if actual:
            args=[str(self.binary),'performance','check','--decision',str(ROOT/'docs/decisions/B01.json'),
                '--evidence-root',str(ROOT),*options]
        else:
            if write:self.write_bundle()
            args=[str(self.binary),'performance','check','--decision',str(self.root/'decision.json'),
                '--evidence-root',str(self.root),'--campaign',str(self.root/'campaign.json'),
                '--expectation',str(self.root/'expectation.json'),*options]
            if document:args.append('--document-fixture')
        result=subprocess.run(args,capture_output=True,text=True,timeout=15,env={'PATH':'/nonexistent'})
        self.observations.append({'test':self.id(),'argv':args,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def test_unapproved_registration_is_blocked_instead_of_becoming_performance_acceptance(self):
        result=self.call('--draft',actual=True)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        self.assertEqual(report['scope'],'DRAFT_STRUCTURE_ONLY')
        self.assertFalse(report['performance_qualified']); self.assertFalse(report['b01_closed'])
        self.assertIn('reference_machine',report['unresolved_bindings'])
        blocked=self.call(actual=True)
        self.assertEqual(blocked.returncode,4,blocked.stdout+blocked.stderr)
        self.assertEqual(json.loads(blocked.stdout)['error'],'PROTOCOL_APPROVAL_REQUIRED')

    def rejects(self, code, **options):
        result=self.call(**options)
        self.assertEqual(result.returncode,1,result.stdout+result.stderr)
        self.assertEqual(json.loads(result.stdout)['error'],code)
        self.assertFalse(json.loads(result.stdout)['performance_qualified'])

    def test_valid_e0_prospective_joins_never_close_a_product_gate(self):
        result=self.call(); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        report=json.loads(result.stdout)
        self.assertTrue(report['joins_valid']); self.assertEqual(report['sample_slots_retained'],24)
        self.assertEqual(report['scope'],'DOCUMENT_FIXTURE_ONLY')
        for key in ('b01_closed','b02_closed','performance_qualified','confirmation_accepted','approval_authenticity_proven'):
            self.assertFalse(report[key])

    def test_after_sampling_or_equal_time_approval_rejects_even_with_rehashed_bindings(self):
        for time in ('2026-10-18T00:00:00Z','2026-10-19T00:00:00Z'):
            with self.subTest(time=time):
                self.approval['approved_at']=time
                self.rejects('APPROVAL_NOT_PROSPECTIVE')

    def test_missing_or_posthoc_margin_rejects_after_full_rehash(self):
        original=self.protocol['workloads'][0].pop('practical_margin')
        self.rejects('INVALID_PERFORMANCE_PROTOCOL')
        self.protocol['workloads'][0]['practical_margin']=dict(original,value=51)
        self.rejects('MISSING_OR_CHANGED_PRACTICAL_MARGIN')

    def test_failed_workload_cannot_be_retroactively_removed(self):
        self.campaign['samples'][0]['outcome']='FAILED'
        omitted=self.campaign['planned_workloads'].pop(0)
        self.campaign['samples']=[row for row in self.campaign['samples'] if row['workload']!=omitted]
        self.rejects('WORKLOAD_SET_MISMATCH')

    def test_failed_timeout_and_invalid_harness_outcomes_are_retained_without_acceptance(self):
        self.campaign['samples'][0]['outcome']='FAILED'
        self.campaign['samples'][1]['outcome']='TIMED_OUT'
        self.campaign['samples'][2].update(outcome='HARNESS_INVALID',invalidity_reason='OBSERVER_FAULT')
        result=self.call(); self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        data=json.loads(result.stdout)
        self.assertEqual(data['declared_outcomes']['FAILED'],1)
        self.assertEqual(data['declared_outcomes']['TIMED_OUT'],1)
        self.assertEqual(data['declared_outcomes']['HARNESS_INVALID'],1)
        self.assertFalse(data['confirmation_accepted'])

    def test_product_failure_or_slow_tail_cannot_be_called_harness_invalidity(self):
        self.campaign['samples'][0]['outcome']='HARNESS_INVALID'
        for reason in ('PRODUCT_CRASH','SLOW_TAIL'):
            self.campaign['samples'][0]['invalidity_reason']=reason
            self.rejects('INVALID_HARNESS_EXCLUSION')

    def test_pilot_cohort_and_pinned_pilot_bytes_cannot_be_relabeled(self):
        self.campaign['purpose']='PILOT'; self.rejects('PILOT_CANNOT_BECOME_CONFIRMATION')
        self.campaign['purpose']='CONFIRMATION'
        self.campaign['samples'][0]['phase']='PILOT'; self.rejects('PILOT_CANNOT_BECOME_CONFIRMATION')
        self.campaign['samples'][0]['phase']='WARMUP'
        self.campaign['samples'][0]['raw']=dict(self.protocol['excluded_pilots'][0])
        self.rejects('PILOT_CANNOT_BECOME_CONFIRMATION')

    def test_warmup_removal_duplicate_slots_and_missing_raw_evidence_reject(self):
        removed=self.campaign['samples'].pop(0); self.rejects('INCOMPLETE_SAMPLE_LEDGER')
        self.campaign['samples'].insert(0,removed)
        original=dict(self.campaign['samples'][1]); self.campaign['samples'][1]=dict(removed)
        self.rejects('DUPLICATE_SAMPLE_SLOT'); self.campaign['samples'][1]=original
        self.campaign['samples'][0]['raw']['path']='missing.raw'
        self.rejects('UNSAFE_EVIDENCE_PATH')

    def test_source_build_machine_store_and_approval_pins_reject_substitutions(self):
        for field,value in [('source_sha256','0'*64),('build_identity','other-build'),
                            ('reference_machine','other-machine'),('selected_store','REDB_SNAPSHOT')]:
            with self.subTest(field=field):
                original=self.campaign[field]; self.campaign[field]=value
                self.rejects('SELECTED_CAMPAIGN_MISMATCH'); self.campaign[field]=original
        self.protocol['author']='changed after selected approval'
        self.write_bundle(rebind_approval=False)
        self.rejects('APPROVAL_BINDING_MISMATCH',write=False)

    def test_direction_values_essential_evidence_and_scope_cannot_be_weakened(self):
        self.decision['budgets'][0]['release']=51; self.rejects('DIRECTION_VALUES_MISMATCH')
        self.decision['budgets'][0]['release']=50
        self.protocol['rules']['essential_evidence']='DISABLED'; self.rejects('INVALID_PERFORMANCE_RULES')
        self.protocol['rules']['essential_evidence']='ALWAYS_ON'
        self.approval['scope']='B01_AND_B02_APPROVED'; self.rejects('INVALID_PERFORMANCE_APPROVAL')

    def test_synthetic_input_and_invalid_time_never_satisfy_normal_qualification(self):
        self.rejects('SYNTHETIC_PERFORMANCE_QUALIFICATION',document=False)
        self.approval['approved_at']='2026-02-30T01:00:00Z'; self.rejects('INVALID_PERFORMANCE_TIME')

    def test_engine_cannot_change_with_the_campaign_and_context_after_protocol_approval(self):
        self.campaign['selected_store']='REDB_SNAPSHOT'
        self.context['selected_store']='REDB_SNAPSHOT'
        self.rejects('SELECTED_PERFORMANCE_BINDING_MISMATCH')

    def test_features_and_required_browser_cannot_be_removed_from_selected_scope(self):
        self.context['features']=['fresh_workers','prepared_offline_python_required']
        self.campaign['features']=list(self.context['features'])
        self.rejects('SELECTED_PERFORMANCE_BINDING_MISMATCH')
        self.protocol['features']=list(self.context['features'])
        self.rejects('INVALID_PERFORMANCE_PROTOCOL')

    def test_unsafe_and_oversized_raw_inputs_are_not_governance_evidence(self):
        original=dict(self.campaign['samples'][0]['raw'])
        self.campaign['samples'][0]['raw']['path']='../outside.raw'; self.rejects('UNSAFE_EVIDENCE_PATH')
        self.campaign['samples'][0]['raw']=dict(original)
        link=self.root/'sample-link.raw'; link.symlink_to(original['path'])
        self.campaign['samples'][0]['raw']['path']=link.name; self.rejects('UNSAFE_EVIDENCE_PATH')
        self.campaign['samples'][0]['raw']=dict(original,size_bytes=8*1024*1024+1)
        self.rejects('RESOURCE_LIMIT')

    def test_previous_unapproved_proposal_is_retained_as_an_unsupported_revision(self):
        previous=ROOT/'benchmarks/protocols/performance-v1.json'
        self.assertTrue(previous.is_file())
        old=json.loads(previous.read_text()); self.assertEqual(old['schema_version'],1)
        histories=list((ROOT/'docs/decisions/history').glob('B01-*.json'))
        self.assertTrue(histories)
        for path in histories:
            self.assertEqual(path.name,'B01-'+hashlib.sha256(path.read_bytes()).hexdigest()+'.json')
            retained=json.loads(path.read_text())
            if retained['protocol']['path']!='benchmarks/protocols/performance-v1.json':continue
            self.assertIsNone(retained['approval'])
            self.assertEqual(retained['protocol']['sha256'],hashlib.sha256(previous.read_bytes()).hexdigest())
            args=[str(self.binary),'performance','check','--decision',str(path),'--evidence-root',str(ROOT),'--draft']
            result=subprocess.run(args,capture_output=True,text=True,timeout=15,env={'PATH':'/nonexistent'})
            self.observations.append({'test':self.id(),'role':'REJECTED_RETAINED_PROPOSAL','argv':args,
                'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
            self.assertEqual(result.returncode,1,result.stdout+result.stderr)
            self.assertEqual(json.loads(result.stdout)['error'],'INVALID_PERFORMANCE_PROTOCOL')
            break
        else:self.fail('The first draft decision and its exact protocol binding were not retained')

    def test_json_reference_cannot_claim_the_larger_raw_supplement_budget(self):
        self.write_bundle()
        self.decision['protocol']['size_bytes']=1024*1024+1
        (self.root/'decision.json').write_text(json.dumps(self.decision))
        self.rejects('RESOURCE_LIMIT',write=False)
        self.write_bundle()
        (self.root/'protocol.json').write_bytes(b' '*(1024*1024+1))
        self.rejects('RESOURCE_LIMIT',write=False)

    def test_analysis_source_identity_cannot_be_rehashed_into_a_different_method(self):
        changed=json.loads(json.dumps(self.analysis_manifest)); changed['local_risk_divisor']=20
        self.protocol['analysis']=self.reference('changed-analysis.json',json.dumps(changed).encode())
        self.rejects('STALE_ANALYSIS_ARTIFACT')

    def test_pb22_identity_and_cost_definition_cannot_change_after_binding(self):
        selected=next(row for row in self.protocol['workloads'] if row['metric']=='reuse_100_80')
        original=selected['fixture_identity'];selected['fixture_identity']='fixture:sha256:'+'0'*64
        self.rejects('STALE_PB22_FIXTURE_ARTIFACT')
        selected['fixture_identity']=original
        path=self.root/self.pb22_manifest['artifact_path'];changed=json.loads(path.read_text())
        changed['definition']['total_hash_rounds']=251;path.write_text(json.dumps(changed))
        self.rejects('STALE_PB22_FIXTURE_ARTIFACT')

    def test_startup_primary_boundary_cannot_be_replaced_by_profiled_json(self):
        definition=self.startup_manifest['definition']
        self.assertEqual(definition['primary_commands'],[['--help'],['--version']])
        self.assertEqual(definition['primary_format'],'HUMAN_UNINSTRUMENTED')
        path=self.root/self.startup_manifest['artifact_path'];changed=json.loads(path.read_text())
        changed['definition']['primary_format']='JSON_OPTIONAL_PROFILING_ON'
        path.write_text(json.dumps(changed))
        self.rejects('STALE_STARTUP_FIXTURE_ARTIFACT')

    def test_planning_graph_dimensions_cannot_be_relaxed_after_binding(self):
        path=self.root/self.planning_manifest['artifact_path'];changed=json.loads(path.read_text())
        changed['definition']['edge_count']=19999;path.write_text(json.dumps(changed))
        self.rejects('STALE_PLANNING_FIXTURE_ARTIFACT')

    def test_coordinator_topology_cannot_change_after_binding(self):
        path=self.root/self.coordinator_manifest['artifact_path'];changed=json.loads(path.read_text())
        changed['definition']['edges'][0]=[0,99];self.rehash_coordinator(changed)
        self.rejects('STALE_COORDINATOR_FIXTURE_ARTIFACT')

    def test_coordinator_required_checks_cannot_be_omitted_after_binding(self):
        path=self.root/self.coordinator_manifest['artifact_path'];changed=json.loads(path.read_text())
        changed['definition']['required_checks']=0;self.rehash_coordinator(changed)
        self.rejects('STALE_COORDINATOR_FIXTURE_ARTIFACT')

    def rehash_coordinator(self,changed):
        changed.pop('fixture_identity')
        changed['fixture_identity']='fixture:sha256:'+hashlib.sha256(json.dumps(changed,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        (self.root/self.coordinator_manifest['artifact_path']).write_text(json.dumps(changed))
        for workload in self.protocol['workloads']:
            if workload['metric']=='coordinator':workload['fixture_identity']=changed['fixture_identity']

    def test_coordinator_sequential_samples_cannot_be_redeclared_as_budget_eligible(self):
        changed=json.loads((self.root/self.coordinator_manifest['artifact_path']).read_text())
        changed['measurement_boundary'].update(snapshot_budget_eligible=True,process_tree_complete=True,simultaneous_tree_peak='QUALIFIED')
        self.rehash_coordinator(changed)
        self.rejects('STALE_COORDINATOR_FIXTURE_ARTIFACT')

    def test_coordinator_observer_sources_and_identity_cannot_be_substituted(self):
        path=self.root/'benchmarks/memory/linux_memory.py';path.write_bytes(path.read_bytes()+b'\n# substituted observer\n')
        self.rejects('INVALID_PERFORMANCE_BINDING')
        path.write_bytes((ROOT/'benchmarks/memory/linux_memory.py').read_bytes())
        for workload in self.protocol['workloads']:
            if workload['metric']=='coordinator':workload['fixture_identity']='fixture:sha256:'+'0'*64
        self.rejects('STALE_COORDINATOR_FIXTURE_ARTIFACT')

    def test_native_coordinator_definition_agrees_with_independent_python_reference(self):
        spec=importlib.util.spec_from_file_location('independent_coordinator_reference',ROOT/'tools/prepare_coordinator_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        self.assertEqual(self.coordinator_manifest['definition'],module.definition())
        self.assertEqual(self.coordinator_manifest['measurement_boundary']['simultaneous_tree_peak'],'NOT_ESTABLISHED')
        self.assertFalse(self.coordinator_manifest['performance_qualified'])
        self.assertFalse(self.coordinator_manifest['native_execution_qualified'])

    def rehash_handoff(self,changed):
        changed.pop('fixture_identity')
        changed['fixture_identity']='fixture:sha256:'+hashlib.sha256(json.dumps(changed,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        (self.root/self.handoff_manifest['artifact_path']).write_text(json.dumps(changed))
        for workload in self.protocol['workloads']:
            if workload['metric']=='handoff':workload['fixture_identity']=changed['fixture_identity']

    def test_handoff_gibibytes_cannot_be_replaced_by_decimal_gigabytes_after_binding(self):
        changed=json.loads((self.root/self.handoff_manifest['artifact_path']).read_text())
        changed['definition']['sizes_bytes'][1]=5000000000;self.rehash_handoff(changed)
        self.rejects('STALE_HANDOFF_FIXTURE_ARTIFACT')

    def test_handoff_full_file_digest_cannot_be_substituted_after_rehash(self):
        changed=json.loads((self.root/self.handoff_manifest['artifact_path']).read_text())
        changed['reference_payloads'][1]['sha256']='0'*64;self.rehash_handoff(changed)
        self.rejects('STALE_HANDOFF_FIXTURE_ARTIFACT')

    def test_handoff_reference_io_cannot_be_promoted_to_native_durability_or_rss_qualification(self):
        changed=json.loads((self.root/self.handoff_manifest['artifact_path']).read_text())
        changed['native_handoff_qualified']=True;changed['measurement_boundary']['rss_delta_qualified']=True
        changed['definition']['native_durable_reference']='PASS';self.rehash_handoff(changed)
        self.rejects('STALE_HANDOFF_FIXTURE_ARTIFACT')

    def test_handoff_reference_source_and_fixture_identity_are_pinned(self):
        path=self.root/'benchmarks/artifacts/reference.py';path.write_bytes(path.read_bytes()+b'\n# replaced reader\n')
        self.rejects('INVALID_PERFORMANCE_BINDING')
        path.write_bytes((ROOT/'benchmarks/artifacts/reference.py').read_bytes())
        for workload in self.protocol['workloads']:
            if workload['metric']=='handoff':workload['fixture_identity']='fixture:sha256:'+'0'*64
        self.rejects('STALE_HANDOFF_FIXTURE_ARTIFACT')

    def test_handoff_recorded_full_volume_provenance_cannot_be_replaced_after_rehash(self):
        changed=json.loads((self.root/self.handoff_manifest['artifact_path']).read_text())
        relative=changed['reference_pair_source'];path=self.root/relative;recorded=json.loads(path.read_text())
        recorded['cases'][1]['generation']['bytes_written']=0
        raw=json.dumps(recorded).encode();path.write_bytes(raw)
        for reference in changed['source_files']:
            if reference['path']==relative:reference.update(sha256=hashlib.sha256(raw).hexdigest(),size_bytes=len(raw))
        self.rehash_handoff(changed)
        self.rejects('STALE_HANDOFF_FIXTURE_ARTIFACT')

    def test_native_handoff_definition_agrees_with_reference_method_and_actual_recorded_bytes(self):
        spec=importlib.util.spec_from_file_location('independent_handoff_reference',ROOT/'tools/prepare_handoff_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        self.assertEqual(self.handoff_manifest['definition'],module.manifest()['definition'])
        recorded=json.loads((ROOT/self.handoff_manifest['reference_pair_source']).read_text())
        for expected,case in zip(self.handoff_manifest['reference_payloads'],recorded['cases'],strict=True):
            self.assertEqual(expected['size_bytes'],case['size_bytes'])
            for role in ('generation','verification','independent_digest'):self.assertEqual(expected['sha256'],case[role]['sha256'])
            self.assertTrue(case['cleanup']['absence_observed'])
        self.assertFalse(self.handoff_manifest['native_handoff_qualified'])
        self.assertFalse(self.handoff_manifest['performance_qualified'])

    def rehash_mapping(self,changed):
        changed.pop('fixture_identity')
        changed['fixture_identity']='fixture:sha256:'+hashlib.sha256(json.dumps(changed,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        (self.root/self.mapping_manifest['artifact_path']).write_text(json.dumps(changed))
        for workload in self.protocol['workloads']:
            if workload['metric']=='mapping':workload['fixture_identity']=changed['fixture_identity']

    def test_mapping_cardinality_and_index_bounds_cannot_be_weakened_after_rehash(self):
        changed=json.loads((self.root/self.mapping_manifest['artifact_path']).read_text())
        changed['definition'].update(maximum_rows='100000',index_bytes=1);self.rehash_mapping(changed)
        self.rejects('STALE_MAPPING_FIXTURE_ARTIFACT')

    def test_mapping_final_row_duplicate_cannot_be_declared_a_valid_reference(self):
        changed=json.loads((self.root/self.mapping_manifest['artifact_path']).read_text())
        changed['reference_spools'][1]['expected_status']='VALIDATED_REFERENCE_KEYS';self.rehash_mapping(changed)
        self.rejects('STALE_MAPPING_FIXTURE_ARTIFACT')

    def test_mapping_finite_ascii_reference_cannot_qualify_native_lifecycle_or_arbitrary_keys(self):
        changed=json.loads((self.root/self.mapping_manifest['artifact_path']).read_text())
        changed['native_mapping_qualified']=True;changed['definition'].update(native_lifecycle='PASS',arbitrary_typed_keys='QUALIFIED')
        self.rehash_mapping(changed);self.rejects('STALE_MAPPING_FIXTURE_ARTIFACT')

    def test_mapping_physical_spool_digest_cannot_be_substituted_after_rehash(self):
        changed=json.loads((self.root/self.mapping_manifest['artifact_path']).read_text())
        changed['reference_spools'][0]['sha256']='0'*64;self.rehash_mapping(changed)
        self.rejects('STALE_MAPPING_FIXTURE_ARTIFACT')

    def test_mapping_physical_provenance_cannot_hide_unread_rows_or_a_failed_control(self):
        changed=json.loads((self.root/self.mapping_manifest['artifact_path']).read_text())
        relative=changed['reference_cases_source'];path=self.root/relative;recorded=json.loads(path.read_text())
        recorded['cases'][0]['verification']['key_rows_checked']=0
        recorded['cases'][1]['verification']['status']='VALIDATED_REFERENCE_KEYS'
        raw=json.dumps(recorded).encode();path.write_bytes(raw)
        for reference in changed['source_files']:
            if reference['path']==relative:reference.update(sha256=hashlib.sha256(raw).hexdigest(),size_bytes=len(raw))
        self.rehash_mapping(changed);self.rejects('STALE_MAPPING_FIXTURE_ARTIFACT')

    def test_mapping_source_and_fixture_identity_substitution_reject(self):
        path=self.root/'benchmarks/mapping/reference.py';path.write_bytes(path.read_bytes()+b'\n# replaced uniqueness oracle\n')
        self.rejects('INVALID_PERFORMANCE_BINDING')
        path.write_bytes((ROOT/'benchmarks/mapping/reference.py').read_bytes())
        for workload in self.protocol['workloads']:
            if workload['metric']=='mapping':workload['fixture_identity']='fixture:sha256:'+'0'*64
        self.rejects('STALE_MAPPING_FIXTURE_ARTIFACT')

    def test_native_mapping_definition_agrees_with_reference_method_and_physical_cases(self):
        spec=importlib.util.spec_from_file_location('independent_mapping_reference',ROOT/'tools/prepare_mapping_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        self.assertEqual(self.mapping_manifest['definition'],module.manifest()['definition'])
        observed=json.loads((ROOT/self.mapping_manifest['reference_cases_source']).read_text())
        for expected,case in zip(self.mapping_manifest['reference_spools'],observed['cases'],strict=True):
            checked=case['verification'];self.assertEqual(expected['label'],case['label'])
            self.assertEqual(expected['sha256'],case['generation']['sha256']);self.assertEqual(expected['sha256'],checked['sha256'])
            self.assertEqual(expected['row_count'],str(checked['key_rows_checked']))
            self.assertEqual(expected['size_bytes'],str(checked['spool_bytes_read']))
            self.assertEqual(expected['expected_status'],checked['status']);self.assertTrue(checked['full_file_digest_verified'])
            self.assertTrue(case['cleanup']['absence_observed']);self.assertFalse(checked['dispatch_authorized'])
        self.assertFalse(self.mapping_manifest['native_mapping_qualified']);self.assertFalse(self.mapping_manifest['performance_qualified'])

    def rehash_distribution(self,variant,changed):
        changed.pop('fixture_identity')
        changed['fixture_identity']='fixture:sha256:'+hashlib.sha256(json.dumps(changed,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        (self.root/self.distribution_manifests[variant]['artifact_path']).write_text(json.dumps(changed))
        for workload in self.protocol['workloads']:
            if workload['metric']=='distribution_'+variant:workload['fixture_identity']=changed['fixture_identity']

    def test_distribution_required_sdk_and_browser_roles_cannot_be_removed_after_rehash(self):
        for variant,role in (('native','SDK'),('web','WEB_SCRIPT')):
            changed=json.loads(json.dumps(self.distribution_manifests[variant]))
            changed['definition']['required_roles'].remove(role);self.rehash_distribution(variant,changed)
            self.rejects('STALE_DISTRIBUTION_FIXTURE_ARTIFACT')
            (self.root/self.distribution_manifests[variant]['artifact_path']).write_text(json.dumps(self.distribution_manifests[variant]))
            for workload in self.protocol['workloads']:
                if workload['metric']=='distribution_'+variant:workload['fixture_identity']=self.distribution_manifests[variant]['fixture_identity']

    def test_distribution_variants_and_browser_delivery_cannot_be_swapped(self):
        for workload in self.protocol['workloads']:
            if workload['metric']=='distribution_native':workload['fixture_identity']=self.distribution_manifests['web']['fixture_identity']
        self.rejects('STALE_DISTRIBUTION_FIXTURE_ARTIFACT')

    def test_distribution_reference_cannot_be_promoted_to_product_install_or_license_qualification(self):
        changed=json.loads(json.dumps(self.distribution_manifests['web']))
        changed.update(product_distribution_qualified=True,license_approved=True)
        changed['definition'].update(product_build='QUALIFIED',install_qualification='PASS')
        self.rehash_distribution('web',changed);self.rejects('STALE_DISTRIBUTION_FIXTURE_ARTIFACT')

    def test_distribution_encoded_size_or_decoded_inventory_cannot_be_rehashed_smaller(self):
        changed=json.loads(json.dumps(self.distribution_manifests['native']))
        changed['reference_archive']['encoded_archive_bytes']=1;changed['member_inventory'].pop(0)
        self.rehash_distribution('native',changed);self.rejects('STALE_DISTRIBUTION_FIXTURE_ARTIFACT')

    def test_distribution_recorded_provenance_cannot_hide_decoded_or_missing_component_work(self):
        changed=json.loads(json.dumps(self.distribution_manifests['native']))
        relative=changed['reference_cases_source'];path=self.root/relative;recorded=json.loads(path.read_text())
        recorded['cases'][0]['verification']['member_bytes_decoded']=0
        raw=json.dumps(recorded).encode();path.write_bytes(raw)
        for reference in changed['source_files']:
            if reference['path']==relative:reference.update(sha256=hashlib.sha256(raw).hexdigest(),size_bytes=len(raw))
        self.rehash_distribution('native',changed);self.rejects('STALE_DISTRIBUTION_FIXTURE_ARTIFACT')

    def test_distribution_codec_source_substitution_is_not_accepted(self):
        path=self.root/'benchmarks/distribution/reference.py';path.write_bytes(path.read_bytes()+b'\n# substituted inflater\n')
        self.rejects('INVALID_PERFORMANCE_BINDING')

    def test_native_distribution_definitions_agree_with_methods_and_actual_synthetic_inventory(self):
        spec=importlib.util.spec_from_file_location('independent_distribution_reference',ROOT/'tools/prepare_distribution_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        for index,(key,variant) in enumerate((('native','NATIVE_SDK'),('web','NATIVE_SDK_WEB'))):
            manifest=self.distribution_manifests[key]
            self.assertEqual(manifest['definition'],module.manifest(variant)['definition'])
            observed=json.loads((ROOT/manifest['reference_cases_source']).read_text())['cases'][index]['verification']
            self.assertEqual(manifest['member_inventory'],observed['members'])
            for field in ('archive_sha256','encoded_archive_bytes','compressed_member_bytes','zip_overhead_bytes','declared_decoded_bytes'):
                self.assertEqual(manifest['reference_archive'][field],observed[field])
            self.assertFalse(manifest['product_distribution_qualified']);self.assertFalse(manifest['license_approved'])
