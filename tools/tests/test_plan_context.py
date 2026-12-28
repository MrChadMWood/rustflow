"""Real cut-bound metadata joins; unresolved fixture references never authorize work."""
import json
from contextlib import closing
import os
from pathlib import Path
import select
import sqlite3
import subprocess
import tempfile
import unittest
from test_environment_store import content_id, PROFILE
from wall_clock_profile import (
    is_wall_clock_incidental, wall_clock_incidental, wall_clock_subject, write_wall_clock_profile)

ROOT = Path(__file__).resolve().parents[2]


# No case here is about elapsed time: each proves plan-context identity,
# selection or refusal, so a loaded host must not end it on a candidate deadline.
@wall_clock_incidental
class PlanContext(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations = []
        build = subprocess.run(['cargo','build','--locked','--offline','-p','flow-store','--example','plan_context',
            '--example','environment_registry','--example','qualification','--example','source_capture','--example','compile_approval','-p','flow-cli','--bin', 'rflow'],
            cwd=ROOT,env=dict(os.environ),capture_output=True,text=True)
        if build.returncode: raise AssertionError('Plan context inspector must build: '+build.stderr)
        target = ROOT/os.environ.get('CARGO_TARGET_DIR','target')
        cls.driver = target/'debug/examples/plan_context'
        cls.environment = target/'debug/examples/environment_registry'
        cls.owner = target/'debug/examples/qualification'
        cls.source_driver = target/'debug/examples/source_capture'
        cls.approval_driver = target/'debug/examples/compile_approval'
        cls.flow = target/'debug/rflow'

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get('RUSTFLOW_PLAN_EVIDENCE')
        if destination:
            if not Path(destination).resolve().is_relative_to(ROOT/'target'): raise AssertionError('Evidence path')
            with Path(destination).open('x') as stream:
                json.dump({'scope':'PASSIVE_PLAN_CONTEXT_ONLY','observations':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='plan-context-',dir=ROOT/'target')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.profile = (write_wall_clock_profile(PROFILE, self.root/'wall-clock-profile.json')
                        if is_wall_clock_incidental(self) else PROFILE)
        self.workspace = self.root/'workspace'; self.input = self.root/'input.json'
        self.marker = self.root/'unexpected-import'
        (self.root/'must_not_import.py').write_text(f'open({str(self.marker)!r},"w").write("imported")\n')
        initialized = subprocess.run([str(self.flow),'init','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--intent','command:r128:'+'a'*32,'--json'],capture_output=True,text=True)
        self.assertEqual(initialized.returncode,0,initialized.stdout+initialized.stderr)
        inspected = subprocess.run([str(self.flow),'inspect','--workspace',str(self.workspace),'--profile',str(self.profile),
            '--candidate-profile','--json'],capture_output=True,text=True)
        self.assertEqual(inspected.returncode,0,inspected.stdout+inspected.stderr)
        self.summary = json.loads(inspected.stdout)['data']
        ref = lambda domain: domain+':sha256:'+'1'*64
        env_payload = {'interpreter_identity':ref('fingerprint'),'interpreter_digest':'sha256:'+'2'*64,'abi':'fixture-abi',
            'platform_profile_id':json.loads(self.profile.read_text())['profile_id'],'dependency_files':[],
            'editable_source_ids':[],'relevant_context_fields':[],'preparation':{'tag':'map','entries':{}},'closure_status':'OPAQUE_NONCACHEABLE'}
        self.env = self.record('environment',env_payload)
        self.register_environment(self.env,'b')
        task = {'path':'group/task','implementation':{'kind':'python','module':'must_not_import','qualname':'must_not_run',
                'source_identity':ref('source_snapshot'),'environment_id':self.env['record_id']},
            'bindings':{},'outputs':[{'name':'result','optional':False,'codec':'json','codec_version':'1','schema_id':None,'managed':True}],
            'control_rule':'all_success','effect_contract':{'kind':'OPAQUE','adapter_id':None,'scope_id':None,'dedup_contract_id':None},
            'dependency_contract':{'mode':'OPAQUE_NONCACHEABLE','code_ids':[],'environment_id':self.env['record_id'],'context_fields':[],'scope_observation_ids':[]},
            'configuration':{'tag':'map','entries':{}},'execution_policy_id':self.summary['genesis_policy_id'],
            'resources':{'workers':'1','cpu_units':'1','memory_bytes':'1000','staging_bytes':'0','log_bytes':'0','external':{}},
            'mapping_id':None,'partition_policy_id':None,'branch_contract_id':None,'continuation_contract_id':None,'required_validator_ids':[]}
        self.definition = self.record('definition',{'dag_id':'passive','tasks':[task],'edges':[],
            'component_lock_ids':[],'construction_observation_ids':[],'parameters':{'tag':'null'},'schedule_id':None,
            'partition_policy_ids':[],'required_outputs':[],'operational_policy_id':self.summary['genesis_policy_id']})
        self.register_definition(self.definition,'d')
        config = {'source_path':str(self.root/'must_not_import.py'),'language':'python','capture_policy_id':ref('policy')}
        self.input.write_text(json.dumps(config))
        captured = subprocess.run([str(self.source_driver),'capture',str(self.workspace),str(self.profile),'command:r128:'+'6'*32,str(self.input)],capture_output=True,text=True)
        self.assertEqual(captured.returncode,0,captured.stderr)
        source = json.loads(captured.stdout)['record']
        self.captured_source = source
        mapping = self.record('source_map',{'source_snapshot_ids':[source['record_id']], 'entries':[{
            'semantic_pointer':'/dag_id','span':{'source_id':source['record_id'],'byte_start':'0',
                'byte_end':source['payload']['byte_count'],'line':'1','column':'1','expansion_sites':[]}}]})
        self.input.write_text(json.dumps({'record':mapping}))
        mapped = subprocess.run([str(self.source_driver),'register-map',str(self.workspace),str(self.profile),'command:r128:'+'7'*32,str(self.input)],capture_output=True,text=True)
        self.assertEqual(mapped.returncode,0,mapped.stderr)
        unit = {'task_path':'group/task','output_name':'result','mapped_key':None,'partition_key':None}
        self.plan = self.record('plan',{'workspace_id':self.summary['workspace_id'],'incarnation':self.summary['incarnation'],
            'definition_id':self.definition['record_id'],'source_map_id':mapping['record_id'],'environment_id':self.env['record_id'],
            'baseline_acceptance_event':self.summary['head_acceptance'],'request_id':'command:r128:'+'c'*32,
            'selected_units':[unit],'units':[{'unit':unit,'action':'EXECUTE','reason_code':'EXPLICIT_REQUEST',
                'reason_arguments':{'tag':'map','entries':{}},'eligibility':'READY','expected_result_id':None,'dependency_units':[]}],
            'observation_ids':[],'approval_ids':[],'profile_id':env_payload['platform_profile_id'],
            'expansion_contract_ids':[],'effect_scope_ids':[],'expires_policy_id':self.summary['genesis_policy_id']})

    def record(self, kind, payload):
        return {'schema_version':1,'record_type':kind,'record_id':content_id(kind,payload),'payload':payload}

    def register_environment(self, record, intent):
        path = self.root/'environment.json'; path.write_text(json.dumps(record))
        result = subprocess.run([str(self.environment),'register',str(self.workspace),str(self.profile),'command:r128:'+intent*32,str(path)],capture_output=True,text=True)
        self.assertEqual(result.returncode,0,result.stderr)

    def register_definition(self, record, intent):
        result = self.call('register-definition',{'record':record,'intent_id':'command:r128:'+intent*32})
        self.assertEqual(result.returncode,0,result.stderr)

    def request(self, plan=None):
        return {'plan':plan or self.plan,'selection':{key:self.env['payload'][key] for key in ('interpreter_identity','interpreter_digest','abi')}}

    def planning_intent(self):
        payload = self.plan['payload']
        return {'schema_version':1,'command_id':payload['request_id'],'workspace':payload['workspace_id'],
            'operation':'plan','arguments':{key:json.loads(json.dumps(payload[key]))
                for key in ('definition_id','source_map_id','environment_id','selected_units')},
            'profile_id':payload['profile_id'],'trust_grants':[],'expected_incarnation':payload['incarnation']}

    def call(self, mode, value):
        self.input.write_text(json.dumps(value)); before = self.input.read_bytes()
        result = subprocess.run([str(self.driver),mode,str(self.workspace),str(self.profile),str(self.input)],
            cwd=self.root,env={'PATH':'/nonexistent'},capture_output=True,text=True)
        self.assertEqual(self.input.read_bytes(),before)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def counters(self):
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            return (connection.execute('SELECT generation,last_sequence,record_count FROM workspace_header').fetchone(),
                connection.execute('SELECT count(*) FROM launches').fetchone()[0],
                connection.execute("SELECT count(*) FROM records WHERE domain='plan'").fetchone()[0])

    def test_registered_context_is_inspected_without_mutation_or_authorization(self):
        before = self.counters()
        result = self.call('inspect',self.request())
        self.assertEqual(result.returncode,0,result.stderr)
        report = json.loads(result.stdout)
        self.assertFalse(report['execution_authorized'])
        self.assertTrue(report['source_provenance']['retained_bytes_verified'])
        self.assertFalse(report['source_provenance']['semantic_mapping_verified'])
        self.assertEqual(report['plan_id'],self.plan['record_id'])
        self.assertEqual(report['profile_id'],self.plan['payload']['profile_id'])
        self.assertEqual(report['environment_closure_status'],'OPAQUE_NONCACHEABLE')
        self.assertTrue(report['unresolved_bindings'])
        self.assertIn('source_map_id',{item['field'] for item in report['unresolved_bindings']})
        self.assertEqual(self.counters(),before)
        self.assertFalse(self.marker.exists())
        reused = json.loads(json.dumps(self.plan['payload']))
        reused['units'][0]['action'] = 'REUSE'
        reused['units'][0]['expected_result_id'] = 'result:sha256:'+'7'*64
        result = self.call('inspect',self.request(self.record('plan',reused)))
        self.assertEqual(result.returncode,0,result.stderr)
        report = json.loads(result.stdout)
        self.assertFalse(report['execution_authorized'])
        self.assertIn('units[0].expected_result_id',{item['field'] for item in report['unresolved_bindings']})
        self.assertEqual(self.counters(),before)

    def test_workspace_incarnation_profile_and_acceptance_event_must_match_cut(self):
        for field,value in [('workspace_id','workspace:r128:'+'9'*32),('incarnation','incarnation:r128:'+'9'*32),
                            ('profile_id','profile:sha256:'+'9'*64),('baseline_acceptance_event','acceptance:r128:'+'9'*32)]:
            with self.subTest(field=field):
                payload = json.loads(json.dumps(self.plan['payload'])); payload[field] = value
                before = self.counters()
                result = self.call('inspect',self.request(self.record('plan',payload)))
                self.assertNotEqual(result.returncode,0)
                self.assertIn('STALE_PLAN' if field=='baseline_acceptance_event' else 'PLAN_CONTEXT_MISMATCH',result.stderr)
                self.assertEqual(self.counters(),before)

    def test_missing_records_wrong_selection_and_unknown_outputs_reject(self):
        for field,domain in [('definition_id','definition'),('environment_id','environment')]:
            payload = json.loads(json.dumps(self.plan['payload'])); payload[field] = domain+':sha256:'+'0'*64
            result = self.call('inspect',self.request(self.record('plan',payload)))
            self.assertIn(domain.upper()+'_NOT_FOUND',result.stderr)
        selected = self.request(); selected['selection']['interpreter_digest'] = 'sha256:'+'0'*64
        self.assertIn('ENVIRONMENT_MISMATCH',self.call('inspect',selected).stderr)
        payload = json.loads(json.dumps(self.plan['payload']))
        payload['units'][0]['unit']['output_name'] = 'undeclared'
        payload['selected_units'][0]['output_name'] = 'undeclared'
        self.assertIn('PLAN_DEFINITION_MISMATCH',self.call('inspect',self.request(self.record('plan',payload))).stderr)

    def test_corrupt_definition_creation_fact_is_rejected(self):
        with closing(sqlite3.connect(self.workspace/'metadata.sqlite')) as connection:
            connection.execute("UPDATE records SET created_sequence=1 WHERE domain='definition'")
            connection.commit()
        result = self.call('inspect',self.request())
        self.assertIn('CORRUPT_STORE',result.stderr)

    def test_ambiguous_registered_outputs_cannot_match_plan(self):
        definition = json.loads(json.dumps(self.definition))
        definition['payload']['tasks'][0]['outputs'].append(dict(definition['payload']['tasks'][0]['outputs'][0]))
        definition = self.record('definition',definition['payload'])
        self.register_definition(definition,'f')
        payload = json.loads(json.dumps(self.plan['payload'])); payload['definition_id'] = definition['record_id']
        result = self.call('inspect',self.request(self.record('plan',payload)))
        self.assertIn('PLAN_DEFINITION_MISMATCH',result.stderr)

    def test_unresolved_binding_report_obeys_query_byte_budget(self):
        payload = json.loads(json.dumps(self.plan['payload']))
        payload['observation_ids'] = [content_id('observation',{'unresolved-fixture':i}) for i in range(500)]
        before = self.counters()
        result = self.call('inspect',self.request(self.record('plan',payload)))
        self.assertIn('RESOURCE_LIMIT',result.stderr)
        self.assertEqual(self.counters(),before)

    def pause(self, command):
        process = subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        def cleanup():
            if process.poll() is None: process.kill()
            process.communicate()
        self.addCleanup(cleanup)
        self.assertTrue(select.select([process.stdout],[],[])[0])
        line = process.stdout.readline()
        self.assertTrue(line,process.stderr.read() if process.poll() is not None else 'missing readiness')
        return process,json.loads(line)

    def test_inspection_works_while_another_process_holds_metadata_ownership(self):
        process,ready = self.pause([str(self.owner),'hold-owner',str(self.workspace),str(self.profile)])
        self.assertIsNone(process.poll())
        before = self.counters()
        result = self.call('inspect',self.request())
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertEqual(self.counters(),before)
        self.assertIsNone(process.poll())
        self.assertEqual(json.loads(result.stdout)['owner_generation_at_cut'],ready['ready']['generation'])
        self.observations.append({'case':self.id(),'event':'inspected_while_owner_alive','owner_pid':process.pid,'owner_ready':ready})
        process.communicate(input='release\n')
        self.assertEqual(process.returncode,0)

    def test_record_committed_after_snapshot_cut_is_not_visible(self):
        newer_env = json.loads(json.dumps(self.env)); newer_env['payload']['preparation'] = {'tag':'text','value':'new declared snapshot'}
        newer_env = self.record('environment',newer_env['payload'])
        newer_def = json.loads(json.dumps(self.definition))
        newer_def['payload']['tasks'][0]['implementation']['environment_id'] = newer_env['record_id']
        newer_def['payload']['tasks'][0]['dependency_contract']['environment_id'] = newer_env['record_id']
        newer_def = self.record('definition',newer_def['payload'])
        payload = json.loads(json.dumps(self.plan['payload'])); payload['environment_id'] = newer_env['record_id']; payload['definition_id'] = newer_def['record_id']
        request = self.request(self.record('plan',payload))
        held = self.root/'held.json'; held.write_text(json.dumps(request))
        process,ready = self.pause([str(self.driver),'hold-snapshot',str(self.workspace),str(self.profile),str(held)])
        self.register_environment(newer_env,'e'); self.register_definition(newer_def,'f')
        _,error = process.communicate(input='release\n')
        self.assertNotEqual(process.returncode,0)
        self.assertIn('CONTEXT_NOT_AT_CUT',error)
        current = self.call('inspect',request)
        self.assertEqual(current.returncode,0,current.stderr)
        self.assertGreater(int(json.loads(current.stdout)['read_cut']),int(ready['read_cut']))
        self.observations.append({'case':self.id(),'held_cut':ready['read_cut'],'old_reader_error':error})

    def test_registered_planning_request_replays_and_matches_exact_selection(self):
        command = self.planning_intent()
        first = self.call('register-request',command)
        self.assertEqual(first.returncode,0,first.stderr)
        repeated = self.call('register-request',command)
        self.assertEqual(repeated.returncode,0,repeated.stderr)
        self.assertEqual(json.loads(first.stdout),json.loads(repeated.stdout))
        before = self.counters()
        report = self.call('inspect',self.request())
        self.assertEqual(report.returncode,0,report.stderr)
        data = json.loads(report.stdout)
        self.assertEqual(data['request_binding']['status'],'MATCHED')
        self.assertFalse(data['execution_authorized'])
        self.assertEqual(self.counters(),before)
        changed = self.planning_intent(); changed['arguments']['selected_units'] = []
        collision = self.call('register-request',changed)
        self.assertIn('INTENT_COLLISION',collision.stderr)

    def test_planner_cannot_drop_or_add_requested_units(self):
        registered = self.call('register-request',self.planning_intent())
        self.assertEqual(registered.returncode,0,registered.stderr)
        for mode in ('drop','add'):
            payload = json.loads(json.dumps(self.plan['payload']))
            if mode == 'drop': payload['selected_units'] = []
            else:
                extra = json.loads(json.dumps(payload['units'][0]))
                extra['unit']['mapped_key'] = {'tag':'text','value':'not-requested'}
                payload['units'].append(extra); payload['selected_units'].append(extra['unit'])
            result = self.call('inspect',self.request(self.record('plan',payload)))
            self.assertIn('PLAN_REQUEST_MISMATCH',result.stderr)
        self.assertEqual(self.counters()[1],0)

    def test_request_rejects_unsupported_operation_trust_and_stale_owner(self):
        for field,value in [('operation','apply'),('trust_grants',['approval:r128:'+'9'*32]),('expected_incarnation','incarnation:r128:'+'9'*32)]:
            command = self.planning_intent(); command[field] = value
            result = self.call('register-request',command)
            self.assertNotEqual(result.returncode,0)
        stale = self.call('register-request-stale',self.planning_intent())
        self.assertIn('STALE_OWNER',stale.stderr)
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            self.assertEqual(connection.execute('SELECT count(*) FROM plan_requests').fetchone()[0],0)

    def test_genesis_and_missing_policy_never_authorize_admission(self):
        self.assertEqual(self.call('register-request',self.planning_intent()).returncode,0)
        result = self.call('owner-review',self.request())
        self.assertEqual(result.returncode,0,result.stderr)
        data = json.loads(result.stdout)
        self.assertFalse(data['execution_authorized'])
        self.assertEqual(data['admission_status'],'BLOCKED')
        self.assertTrue(data['live_owner_rechecked'])
        statuses = {item['status'] for item in data['policy_checks']}
        self.assertIn('POLICY_ROLE_MISMATCH',statuses)
        self.assertIn('POLICY_NOT_FOUND',statuses)
        self.assertTrue(all(not item['authorized'] for item in data['policy_checks']))
        self.assertEqual(self.counters()[1],0); self.assertFalse(self.marker.exists())

    def test_owner_review_rechecks_actual_generation_after_pause(self):
        self.assertEqual(self.call('register-request',self.planning_intent()).returncode,0)
        self.input.write_text(json.dumps(self.request()))
        process,ready = self.pause([str(self.driver),'hold-before-owner-review',str(self.workspace),str(self.profile),str(self.input)])
        with closing(sqlite3.connect(self.workspace/'metadata.sqlite')) as connection:
            connection.execute('UPDATE workspace_header SET generation=generation+1'); connection.commit()
        _,error = process.communicate(input='release\n')
        self.assertNotEqual(process.returncode,0)
        self.assertIn('STALE_OWNER',error)
        self.assertEqual(self.counters()[1],0)
        self.observations.append({'case':self.id(),'ready':ready,'recheck_error':error})

    def test_later_request_binding_does_not_change_an_old_snapshot(self):
        old = self.call('inspect',self.request()); self.assertEqual(old.returncode,0,old.stderr)
        old = json.loads(old.stdout)
        self.assertEqual(old['request_binding']['status'],'NOT_REGISTERED_AT_CUT')
        self.input.write_text(json.dumps(self.request()))
        process,ready = self.pause([str(self.driver),'hold-snapshot',str(self.workspace),str(self.profile),str(self.input)])
        self.assertEqual(self.call('register-request',self.planning_intent()).returncode,0)
        output,error = process.communicate(input='release\n')
        self.assertEqual(process.returncode,0,error)
        held = json.loads(output)
        self.assertEqual(held['read_cut'],ready['read_cut'])
        self.assertEqual(held['request_binding'],old['request_binding'])
        current = self.call('inspect',self.request())
        self.assertEqual(json.loads(current.stdout)['request_binding']['status'],'MATCHED')

    def test_self_asserted_policy_allow_flag_is_not_authority(self):
        self.assertEqual(self.call('register-request',self.planning_intent()).returncode,0)
        payload = {'kind':'ALLOW_ALL','approved':True}
        policy_id = content_id('policy',payload)
        raw = json.dumps(payload,sort_keys=True,separators=(',',':')).encode()
        import hashlib
        with closing(sqlite3.connect(self.workspace/'metadata.sqlite')) as connection:
            connection.execute('INSERT INTO records VALUES(?,?,1,?,?,1)',(policy_id,'policy',raw,'sha256:'+hashlib.sha256(raw).hexdigest()))
            connection.commit()
        plan = json.loads(json.dumps(self.plan['payload'])); plan['expires_policy_id'] = policy_id
        result = self.call('owner-review',self.request(self.record('plan',plan)))
        self.assertEqual(result.returncode,0,result.stderr)
        report = json.loads(result.stdout)
        self.assertFalse(report['execution_authorized'])
        self.assertIn('POLICY_SEMANTICS_UNSUPPORTED',{item['status'] for item in report['policy_checks']})
        self.assertEqual(self.counters()[1],0)

    def test_lost_request_ack_replays_original_binding_once(self):
        command = self.planning_intent(); self.input.write_text(json.dumps(command))
        process,ready = self.pause([str(self.driver),'register-request-drop-ack',str(self.workspace),str(self.profile),str(self.input)])
        self.assertEqual(ready['state'],'REQUEST_BOUND')
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            original = json.loads(connection.execute('SELECT receipt_body FROM intents WHERE intent_id=?',(command['command_id'],)).fetchone()[0])
        process.kill(); process.wait()
        replay = self.call('register-request',command)
        self.assertEqual(replay.returncode,0,replay.stderr)
        self.assertEqual(json.loads(replay.stdout),original)
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='PLAN_REQUEST_BOUND'").fetchone()[0],1)
        self.observations.append({'case':self.id(),'event':'request_owner_reaped_before_reply','pid':process.pid,'returncode':process.returncode,'receipt':original})

    def test_corrupt_or_deleted_request_binding_is_not_treated_as_unregistered(self):
        self.assertEqual(self.call('register-request',self.planning_intent()).returncode,0)
        with closing(sqlite3.connect(self.workspace/'metadata.sqlite')) as connection:
            digest = connection.execute('SELECT body_digest FROM plan_requests').fetchone()[0]
            connection.execute('UPDATE plan_requests SET body_digest=?',('sha256:'+'0'*64,)); connection.commit()
        self.assertIn('CORRUPT_STORE',self.call('inspect',self.request()).stderr)
        with closing(sqlite3.connect(self.workspace/'metadata.sqlite')) as connection:
            connection.execute('UPDATE plan_requests SET body_digest=?',(digest,))
            connection.execute('DELETE FROM plan_requests'); connection.commit()
        self.assertIn('CORRUPT_STORE',self.call('inspect',self.request()).stderr)
        self.assertIn('CORRUPT_STORE',self.call('register-request',self.planning_intent()).stderr)
        self.assertEqual(self.counters()[1],0)

    def compile_scope(self):
        return {'source_snapshot_ids':[self.captured_source['record_id']],'environment_id':self.env['record_id']}

    def approval_call(self, mode, value, intent='5'):
        self.input.write_text(json.dumps(value))
        result = subprocess.run([str(self.approval_driver),mode,str(self.workspace),str(self.profile),
            'command:r128:'+intent*32,str(self.input)],capture_output=True,text=True)
        self.observations.append({'case':self.id(),'mode':mode,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
        return result

    def approval_pause(self, mode):
        self.input.write_text(json.dumps(self.compile_scope()))
        return self.pause([str(self.approval_driver),mode,str(self.workspace),str(self.profile),
            'command:r128:'+'5'*32,str(self.input)])

    def test_compile_approval_is_specific_and_does_not_execute_source(self):
        scope = self.compile_scope()
        result = self.approval_call('approve-check',{'scope':scope,'check_scope':scope})
        self.assertEqual(result.returncode,0,result.stderr)
        result = json.loads(result.stdout)
        self.assertTrue(result['checked_within_owner'])
        self.assertEqual(result['record']['payload']['scope_kind'],'TRUSTED_COMPILE')
        self.assertEqual(result['record']['payload']['operator_identity'],f'local-uid:{os.geteuid()}')
        self.assertFalse(self.marker.exists()); self.assertEqual(self.counters()[1],0)
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='approval'").fetchone()[0],1)

    def test_compile_approval_cannot_cover_a_different_subject(self):
        scope = self.compile_scope(); different = json.loads(json.dumps(scope))
        different['environment_id'] = 'environment:sha256:'+'9'*64
        result = self.approval_call('approve-check',{'scope':scope,'check_scope':different})
        self.assertIn('APPROVAL_SUBJECT_MISMATCH',result.stderr)
        self.assertFalse(self.marker.exists()); self.assertEqual(self.counters()[1],0)

    def test_compile_approval_replays_as_history_but_expires_on_owner_change(self):
        first = self.approval_call('approve',self.compile_scope())
        self.assertEqual(first.returncode,0,first.stderr)
        first = json.loads(first.stdout)
        repeated = self.approval_call('approve',self.compile_scope())
        self.assertEqual(repeated.returncode,0,repeated.stderr)
        self.assertEqual(json.loads(repeated.stdout),first)
        check = self.approval_call('check',{'approval_id':first['record']['record_id'],'scope':self.compile_scope()})
        self.assertIn('STALE_APPROVAL',check.stderr)
        self.assertEqual(self.counters()[1],0)
        fresh = self.approval_call('approve-check',{'scope':self.compile_scope(),'check_scope':self.compile_scope()},'4')
        self.assertEqual(fresh.returncode,0,fresh.stderr)
        self.assertNotEqual(json.loads(fresh.stdout)['record']['record_id'],first['record']['record_id'])

    @wall_clock_subject
    def test_held_compile_authorization_obeys_monotonic_owner_budget(self):
        import time
        process,ready = self.approval_pause('hold-token')
        self.assertEqual(ready['state'],'COMPILE_AUTHORIZATION_HELD')
        time.sleep(10.1)
        _,error = process.communicate(input='release\n')
        self.assertIn('APPROVAL_EXPIRED',error)
        self.assertFalse(self.marker.exists())
        self.observations.append({'case':self.id(),'ready':ready,'deadline_error':error})

    def test_approval_payload_tampering_cannot_create_authority(self):
        process,ready = self.approval_pause('after-approval')
        import hashlib
        with closing(sqlite3.connect(self.workspace/'metadata.sqlite')) as connection:
            body = json.loads(connection.execute('SELECT canonical_body FROM records WHERE record_id=?',(ready['approval_id'],)).fetchone()[0])
            body['operator_identity'] = 'self-asserted-operator'
            raw = json.dumps(body,sort_keys=True,separators=(',',':')).encode()
            connection.execute('UPDATE records SET canonical_body=?,body_digest=? WHERE record_id=?',
                (raw,'sha256:'+hashlib.sha256(raw).hexdigest(),ready['approval_id']))
            connection.commit()
        _,error = process.communicate(input='release\n')
        self.assertIn('CORRUPT_STORE',error)
        self.assertEqual(self.counters()[1],0)

    def test_compile_authorization_rechecks_retained_source_bytes(self):
        process,ready = self.approval_pause('hold-token')
        digest = self.captured_source['payload']['original_digest'].split(':')[1]
        path = self.workspace/f'source-{digest}.utf8'
        raw = path.read_bytes(); path.write_bytes(b'!'+raw[1:])
        _,error = process.communicate(input='release\n')
        self.assertIn('CORRUPT_SOURCE_BYTES',error)
        self.assertFalse(self.marker.exists())

    def test_held_compile_authorization_rechecks_owner_generation(self):
        process,ready = self.approval_pause('hold-token')
        with closing(sqlite3.connect(self.workspace/'metadata.sqlite')) as connection:
            connection.execute('UPDATE workspace_header SET generation=generation+1'); connection.commit()
        _,error = process.communicate(input='release\n')
        self.assertIn('STALE_OWNER',error)
        self.assertFalse(self.marker.exists()); self.assertEqual(self.counters()[1],0)
        self.observations.append({'case':self.id(),'ready':ready,'owner_recheck_error':error})

    def test_compile_approval_lost_reply_does_not_renew_or_duplicate_approval(self):
        process,ready = self.approval_pause('after-approval')
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            receipt = json.loads(connection.execute('SELECT receipt_body FROM intents WHERE intent_id=?',('command:r128:'+'5'*32,)).fetchone()[0])
        process.kill(); process.wait()
        replay = self.approval_call('approve',self.compile_scope())
        self.assertEqual(replay.returncode,0,replay.stderr)
        replay = json.loads(replay.stdout)
        self.assertEqual(replay['receipt'],receipt)
        self.assertEqual(replay['record']['record_id'],ready['approval_id'])
        checked = self.approval_call('check',{'approval_id':ready['approval_id'],'scope':self.compile_scope()})
        self.assertIn('STALE_APPROVAL',checked.stderr)
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM facts WHERE kind='TRUSTED_COMPILE_APPROVED'").fetchone()[0],1)
        self.observations.append({'case':self.id(),'event':'approval_owner_reaped_before_reply','pid':process.pid,'returncode':process.returncode,'receipt':receipt})

    def test_compile_approval_caller_cannot_choose_operator_or_other_role(self):
        for field,value in [('operator_identity','self-asserted'),('scope_kind','DISTRIBUTION')]:
            scope = self.compile_scope(); scope[field] = value
            rejected = self.approval_call('approve',scope)
            self.assertNotEqual(rejected.returncode,0)
        with closing(sqlite3.connect(f'file:{self.workspace}/metadata.sqlite?mode=ro',uri=True)) as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM records WHERE domain='approval'").fetchone()[0],0)
