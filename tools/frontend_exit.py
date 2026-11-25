"""LF-T010 source-bound slice admission; not authenticity or whole Q08/Q09 approval."""
import ast
import hashlib
import json
from pathlib import Path
import re
import sys
import subprocess
import platform
from dependencies import ROOT,sha
from project import local_path
from record_support import suite_passes, tool_command
import frontend_corpus as adapt

PROFILE='profiles/candidates/builder-linux.json'
INVENTORY='qualification/candidates/frontend-product/workspace-inventory-v2.json'
PROFILE_NAME='strict-offline-frontends-linux-candidate'
PREDECESSOR='qualification/tasks/LF-T009/65d832e78f73/cfg1-bindings-linux-candidate/receipt.json'
INPUTS=(INVENTORY,PROFILE,PREDECESSOR,'docs/dependencies/native-policy.json','contracts/namespace-helper.json',
    'third_party/saphyr-parser.provenance.json','third_party/saphyr-parser-range.patch',
    'tests/fixtures/yaml/public-conformance-v1.json','tests/fixtures/yaml/public-scalars-v1.json',
    'docs/formats/passive-yaml-frontend-candidate.md','docs/formats/frontend-helper-lifecycle-controls.md',
    'docs/formats/frontend-public-access-controls.md','docs/formats/frontend-multi-input-candidate.md',
    'docs/formats/portable-schema-local-refs-candidate-2.md','docs/formats/frontend-published-corpus-promotion.md',
    'qualification/reviews/LF-T010/slice-exit-audit.md','qualification/reviews/LF-T010/published-corpus-review.md',
    'docs/runbooks/frontend-slice-exit.md','tools/frontend_exit.py','tools/tests/test_frontend_exit.py')
PACKETS={'native-frontends':'frontend_observations','native-lifecycle':'frontend_lifecycle_observations',
    'native-access':'frontend_io_observations','native-aggregate':'frontend_batch_observations',
    'native-local-refs':'frontend_ref_observations','native-published-corpus':'frontend_corpus_observations'}


def batches(python=sys.executable):
    """Recorded historical batch identities; do not dispatch in current tooling."""
    unit=lambda name:[python,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
    return [('dependency-policy',[python,'-B','tools/dependencies.py','check',INVENTORY,'--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json']),
        ('external-source-controls',unit('test_external_sources.py')),('native-frontends',unit('test_frontend_cli.py')),
        ('native-lifecycle',unit('test_frontend_loss.py')),('native-access',unit('test_frontend_io.py')),
        ('native-aggregate',unit('test_frontend_batch.py')),('rust-frontends',['cargo','test','--locked','--offline','-p','flow-frontends']),
        ('native-local-refs',unit('test_frontend_refs.py')),('native-published-corpus',unit('test_frontend_corpus.py')),
        ('exit-admission-controls',unit('test_frontend_exit.py')),('fmt',['cargo','fmt','--all','--','--check']),
        ('clippy',['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings']),
        ('rust-workspace',['cargo','test','--workspace','--locked','--offline']),
        *[(name,[python,'-B','tools/project.py',command]) for name,command in [('developer-native','test-tools'),('baseline-reference','test-baseline'),('check-progress','check-progress'),('verify','verify')]]]


def current_batches(python=sys.executable):
    result = []
    omitted = {'exit-admission-controls', 'baseline-reference', 'check-progress', 'verify'}
    for name, argv in batches(python):
        if name in omitted:
            continue
        if 'unittest' in argv:
            argv = tool_command('test-tools', '--module', argv[argv.index('-p')+1], python=python)
        result.append((name, argv))
    result.append(('static-contracts', tool_command('check-contracts', python=python)))
    return result


def recipe(revision):
    return dict(task_id='LF-T010',source_revision=revision,profile_name=PROFILE_NAME,profile_path=PROFILE,
        inventory_path=INVENTORY,out_path=f'qualification/tasks/LF-T010/{revision[:12]}/{PROFILE_NAME}',
        scope='TASK_EXIT_READINESS_ONLY',task_exit_recorded=False,product_qualification=False,
        executor='tools/record_frontend_progress.py --task-exit',mandatory_batches=[name for name,_ in batches()],
        required_native_packets=list(PACKETS.values()),required_binaries=['flow'],
        limitations=['Bounded native parser/schema candidate slice, not whole Q08/Q09 or normalized Definition/parity',
            'One exploratory host/profile; no support/performance/license/distribution/release approval',
            'Checks cannot prove authenticity or independent review; source-bound real observations still required'])


def readiness(revision,entries,root=ROOT):
    result=recipe(revision);errors=[];inputs=[]
    if not re.fullmatch('[0-9a-f]{40}',revision):errors.append('INVALID_SOURCE_REVISION')
    for name in INPUTS:
        try:
            path=local_path(root,name)
            if not path.is_file():errors.append('MISSING_INPUT:'+name);continue
            inputs.append(dict(path=name,sha256=sha(path),size_bytes=path.stat().st_size))
        except (OSError,ValueError):errors.append('UNSAFE_INPUT:'+name)
    try:
        prior=json.loads(local_path(root,PREDECESSOR).read_text())
        if (prior.get('task_id'),prior.get('source_revision'),prior.get('checks_passed'),prior.get('slice_complete'),prior.get('evidence_level'))!=('LF-T009','65d832e78f73db7e5983d9b87c026611d99a4c38',True,True,'E2'):errors.append('PREDECESSOR_SLICE_NOT_COMPLETE')
    except (OSError,ValueError):errors.append('PREDECESSOR_UNREADABLE')
    if not (root/'.venv-dev/bin/python').is_file():errors.append('PREPARED_QUALIFICATION_PYTHON_MISSING')
    if local_path(root,result['out_path']).exists():errors.append('EXIT_EVIDENCE_ALREADY_EXISTS')
    unexpected=list(entries)
    result.update(status='BLOCKED' if errors or unexpected else 'READY_TO_EXECUTE_CHECKS',inputs=inputs,input_errors=errors,
        unexpected_tree_entries=unexpected[:32],unexpected_tree_entry_count=len(unexpected),tree_entries_truncated=len(unexpected)>32,
        unexpected_tree_entries_sha256=hashlib.sha256(json.dumps(unexpected,separators=(',',':')).encode()).hexdigest())
    return result


def identify(row, planned=None):
    argv=row.get('argv',[])
    for name,expected in (batches() if planned is None else planned):
        if argv==expected:return name
        if expected[0]!='cargo' and isinstance(argv,list) and len(argv)==len(expected) and argv[1:]==expected[1:]:
            try:
                # A worktree-local venv spelling may differ while selecting the
                # exact same prepared executable. Never accept a mere basename
                # match, missing program or a different interpreter identity.
                if Path(argv[0]).resolve(strict=True)==Path(expected[0]).resolve(strict=True):return name
            except (OSError,ValueError,TypeError):pass
    return None


def envelope_errors(row):
    errors=[]
    if 'stdout' not in row:return errors
    try:
        value=json.loads(row['stdout']);code=row['exit_code']
        if type(code) is not int:raise ValueError()
        if value.get('schema_version')!=1 or value.get('operation') not in {'validate-yaml','validate-schema'} or not re.fullmatch('command:r128:[0-9a-f]{32}',value.get('command_id','')):raise ValueError()
        if code==0:
            data=value['data']
            if value['error'] is not None or value['operation_status']!='OK' or data.get('execution_authorized') is not False or data.get('apply_authorized') is not False:raise ValueError()
        elif type(code) is not int or value['error'] is None or value['operation_status']=='OK' or value['data'] is not None:raise ValueError()
        else:
            categories={'INVALID':2,'UNSUPPORTED':3,'BLOCKED':4,'FAILED':5,'UNCERTAIN':6,'CONFLICT':7,'RESOURCE_LIMIT':8,'CANCELED':9,'IO':10,'CORRUPT':10}
            if value['error'].get('category')!=value['operation_status'] or categories.get(value['operation_status'])!=code:raise ValueError()
    except (ValueError,KeyError,TypeError):errors.append('INVALID_NATIVE_ENVELOPE')
    return errors


def cleanup_ok(report):
    try:
        cleanup=report['cleanup'];known={str(pid) for pid in cleanup['known_pids']}
        return (bool(known) and cleanup['all_known_terminal'] is True and cleanup['output_eof'] is True
            and all(set(cleanup[key])==known and all(value is True for value in cleanup[key].values()) for key in ('pidfd_dead','processes_absent'))
            and set(cleanup['terminal_waits'])==known)
    except (KeyError,TypeError):return False


def _packet_errors(rows,root=ROOT,planned=None):
    """Validate actual retained packet semantics, separately from clean-source exit."""
    errors=[];selected={}
    for row in rows:
        name=identify(row,planned)
        if name in PACKETS:
            if name in selected:errors.append('DUPLICATE_PACKET_BATCH:'+name)
            selected[name]=row
    for name,key in PACKETS.items():
        if name not in selected or not isinstance(selected[name].get(key),dict) or not selected[name][key].get('observations'):
            errors.append('MISSING_NATIVE_PACKET:'+name)
    if errors:return errors
    observations={name:selected[name][key]['observations'] for name,key in PACKETS.items()}
    # Public process results must retain actual envelopes and non-success, not
    # just a test count or a self-declared passed flag.
    for name in ('native-frontends','native-aggregate','native-local-refs'):
        for row in observations[name]:errors+=envelope_errors(row)
        if not any('stdout' in row for row in observations[name]):errors.append('NATIVE_ENVELOPES_MISSING:'+name)
    required={'native-frontends':{'test_public_yaml_validation_is_native_passive_and_creates_no_workspace','test_duplicate_error_preserves_both_original_unicode_key_ranges','test_schema_error_preserves_constraint_and_instance_origins','test_unavailable_inherited_memory_cap_is_refused'},
        'native-aggregate':{'test_individually_legal_inputs_cannot_reset_invocation_schema_work','test_huge_outer_length_refuses_before_withheld_body_or_eof','test_huge_item_count_refuses_without_any_item_header_or_body','test_late_failure_returns_only_error_with_the_correct_input_source'}}
    for name,wanted in required.items():
        available={row.get('case','').rsplit('.',1)[-1] for row in observations[name]}
        errors+=['MISSING_SLICE_ORACLE:'+case for case in sorted(wanted-available)]
    lifecycle=observations['native-lifecycle'];subjects=[row['report'] for row in lifecycle if row.get('report',{}).get('cut')]
    expected_modes={('control','input'),('kill-helper','input'),('hold-helper','input'),('hold-helper','exit'),('kill-parent','input'),('kill-parent','exit'),('kill-parent','exec')}
    if {(row.get('mode'),row.get('boundary')) for row in subjects}!=expected_modes or len(subjects)!=len(expected_modes):errors.append('LIFECYCLE_CUT_COVERAGE')
    for report in subjects:
        if report.get('status')!='OBSERVED' or not cleanup_ok(report):errors.append('LIFECYCLE_CLEANUP_INCOMPLETE');continue
        if any(row.get('reason')=='OBSERVER_FAILURE_CLEANUP' for row in report.get('signals',[])):errors.append('OBSERVER_CLEANUP_IS_NOT_SUBJECT_EVIDENCE')
        parent=report.get('root_pid');helper=report.get('helper_pid');mode=report.get('mode');boundary=report.get('boundary')
        if report['cut'].get('pid')!=helper or report['cut'].get('parent_pid')!=parent:errors.append('HELPER_CHANNEL_BINDING')
        if type(report.get('root_exit_code')) is not int:errors.append('ROOT_EXIT_NOT_OBSERVED')
        if mode=='control':
            if report.get('root_exit_code')!=0 or envelope_errors(dict(stdout=report.get('stdout',''),exit_code=report.get('root_exit_code'))):errors.append('CONTROL_NATIVE_ENVELOPE_INVALID')
        if mode=='kill-parent':
            if report.get('root_exit_code')!=-9 or report.get('stdout')!='' or any(row.get('pid')==helper for row in report.get('signals',[])):errors.append('PARENT_DEATH_NOT_INDEPENDENT')
            expected=125 if boundary=='exec' else -9
            if report['cleanup']['terminal_waits'].get(str(helper))!=expected:errors.append('PARENT_LOSS_HELPER_OUTCOME')
        elif not report.get('native_parent_reaps') or report.get('native_parent_control_eof') is not True or any(row.get('pid')!=helper or row.get('source')!='ACTUAL_NATIVE_PARENT_WAIT4_RETURN' for row in report.get('native_parent_reaps',[])):errors.append('NATIVE_REAP_OR_EOF_MISSING')
        if boundary!='exec' and (report.get('parent_death_get_value')!=9 or report['cut'].get('ready_write_success') is not True):errors.append('HELPER_SETUP_NOT_OBSERVED')
        if boundary=='exit' and not (report['cut'].get('response_body_bytes_written',0)>0 and report['cut']['response_body_bytes_written']==report['cut'].get('response_body_bytes_declared')):errors.append('COMPLETE_RESPONSE_CUT_MISSING')
        if mode!='control' and mode!='kill-parent' and report.get('root_exit_code')==0:errors.append('FORCED_HELPER_RESPONSE_ACCEPTED')
    negative=[row.get('report',{}) for row in lifecycle if not row.get('report',{}).get('cut')]
    if not any(row.get('error')=='OBSERVER_STOP_LIMIT' and row.get('status')=='REJECTED' and cleanup_ok(row) for row in negative):errors.append('OBSERVER_FAILURE_NEGATIVE_MISSING')
    access=observations['native-access'];native=[];positive=[];benign=[]
    for row in access:
        report=row.get('report',{});policy=report.get('access',{})
        if not cleanup_ok(report):errors.append('ACCESS_CLEANUP_INCOMPLETE')
        if report.get('subject_kind')=='NATIVE_FRONTEND':
            native.append(row)
            if report.get('status')!='OBSERVED' or policy.get('complete') is not True or policy.get('violations'):errors.append('NATIVE_ACCESS_OBSERVATION_INCOMPLETE')
            if report.get('helper_input_body_bytes')!=row.get('source_bytes') or report.get('helper_input_bytes_declared')!=row.get('source_bytes'):errors.append('NATIVE_INPUT_NOT_CONSUMED')
            for key in ('unapproved_network_or_ipc_attempts','protected_path_attempts','parser_phase_path_attempts','forbidden_process_attempts','secondary_exec_attempts','indirect_attempts'):
                if type(policy.get(key)) is not int or policy[key]!=0:errors.append('FORBIDDEN_NATIVE_ACCESS:'+key)
        elif report.get('subject_kind')=='REFERENCE_PROBE' and 'NOT_NATIVE_QUALIFICATION' in report.get('scope',''):
            if policy.get('violations'):
                positive.append(row)
                if report.get('root_exit_code')!=-9 or report.get('intervention')!='KILLED_BEFORE_SYSCALL_EXECUTION' or report.get('status')!='REJECTED':errors.append('DETECTOR_POSITIVE_NOT_OBSERVED')
            elif report.get('status')=='OBSERVED' and report.get('helper_pid') is None:benign.append(row)
        else:errors.append('REFERENCE_RELABELLED_NATIVE')
    if (len(native),len(positive),len(benign))!=(26,13,1):errors.append('ACCESS_CORPUS_COVERAGE')
    positive_names={row.get('fixture') for row in positive}
    if not {'http-initiation','dns-initiation','canary-read','marker-write','credential-fifo','fork','secondary-exec','hardlink-read','symlink-read','symlink-dotdot-read','rename-protected-destination','unlink-canary','parser-phase-file'}<=positive_names:errors.append('DETECTOR_POSITIVE_COVERAGE')
    batch=observations['native-aggregate'];held=[row for row in batch if row.get('write_half_kept_open')]
    if len(held)!=2 or any(row.get('pidfd_dead') is not True or row.get('output_eof') is not True for row in held):errors.append('HELD_HEADER_ADMISSION_MISSING')
    batch_traces=[row['batch_access_observation'] for row in batch if 'batch_access_observation' in row]
    if len(batch_traces)!=1 or any(not cleanup_ok(report) or not report.get('native_parent_control_eof') or report.get('access',{}).get('violations') for report in batch_traces):errors.append('BATCH_PROCESS_ACCESS_MISSING')
    refs=observations['native-local-refs']
    if sum('independent_valid' in row for row in refs)!=29 or sum(row.get('exported_schema_independently_valid') is True for row in refs)!=15:errors.append('LOCAL_REF_INDEPENDENT_COVERAGE')
    corpus=json.loads(local_path(root,'tests/fixtures/yaml/public-conformance-v1.json').read_text())
    expected={}
    for family,key in [('scalar','scalars'),('typed-document','typed_documents'),('schema','schemas'),('document','documents'),('lexical','lexical')]:
        for fixture in corpus[key]:expected[(family,fixture['name'])]=fixture
    seen=set()
    for row in observations['native-published-corpus']:
        identity=(row.get('family'),row.get('fixture'));fixture=expected.get(identity)
        if identity in seen or fixture is None:errors.append('CORPUS_DUPLICATE_OR_UNKNOWN');continue
        seen.add(identity);family=identity[0];amendment=corpus['amendments'].get(identity[1]) if family=='schema' else None
        error=amendment['product_error'] if amendment else fixture.get('error')
        try:
            if family=='scalar':payload=adapt.scalar_source(fixture)
            elif family=='schema':payload=json.dumps(fixture['request'],ensure_ascii=False).encode()
            elif family in {'typed-document','lexical'} or family=='document' and fixture['mode']=='tree':payload=adapt.parameters(fixture['source'])[0]
            else:payload=fixture['source'].encode()
            if row.get('source_sha256')!=hashlib.sha256(payload).hexdigest() or row.get('source_bytes')!=len(payload):errors.append('CORPUS_SOURCE_MISMATCH')
            value=json.loads(row['stdout']);errors+=envelope_errors(row)
            if error is None and row.get('exit_code')!=0 or error is not None and (row.get('exit_code')==0 or value['error']['code']!=error):errors.append('CORPUS_EXPECTED_GATE_MISMATCH')
            if row.get('expected_error')!=error:errors.append('CORPUS_ORACLE_RECLASSIFIED')
            if error is None:
                data=value['data']
                if family=='scalar' and data['value']['entries']['parameters']['entries']['v']!=adapt.expected_value(fixture['tag'],fixture['payload']):errors.append('CORPUS_TYPED_VALUE_MISMATCH')
                elif family=='typed-document':
                    expected_values={}
                    for index in range(0,len(fixture['values']),2):
                        key=bytes.fromhex(fixture['values'][index][2]).decode();_,tag,raw=fixture['values'][index+1];expected_values[key]=adapt.expected_value(tag,raw)
                    if data['value']['entries']['parameters']!=dict(tag='map',entries=expected_values):errors.append('CORPUS_TYPED_VALUE_MISMATCH')
                elif family=='document' and fixture['value'] is not None:
                    typed=data['value']['entries']['parameters'] if fixture['mode']=='tree' else data['value']
                    if typed!=adapt.tagged(fixture['value']):errors.append('CORPUS_TYPED_VALUE_MISMATCH')
                elif family=='schema':
                    if data['instance']!=adapt.tagged(fixture['request']['instance']) or adapt.tagged(json.loads(data['editor_schema_json']))!=adapt.tagged(fixture['request']['schema']):errors.append('CORPUS_SCHEMA_MUTATED')
                elif family=='lexical':
                    _,mapping=adapt.parameters(fixture['source']);locations=[item for item in data['scalar_sources'] if item['pointer'].startswith('/parameters/')]
                    if len(locations)!=len(fixture['expected']):errors.append('CORPUS_SOURCE_GEOMETRY_CHANGED')
                    for expectation in fixture['expected']:
                        if expectation['implicit']:matches=[item for item in locations if item['source']['coverage']=='IMPLICIT_NO_TOKEN' and item['source']['start_byte'] is None and item['source']['end_byte'] is None]
                        else:
                            start,end=mapping[expectation['start']],mapping[expectation['end']]
                            matches=[item for item in locations if (item['source']['start_byte'],item['source']['end_byte'])==(start,end) and (item['source']['line'],item['source']['column'])==adapt.position(payload,start)]
                        if len(matches)!=1:errors.append('CORPUS_SOURCE_GEOMETRY_CHANGED');continue
                        item=matches[0];locations.remove(item)
                        actual=dict(tag='text',value=item['pointer'].rsplit('/',1)[-1].replace('~1','/').replace('~0','~')) if item['role']=='KEY' else adapt.at(data['value'],item['pointer'])
                        decoded=bytes.fromhex(expectation['value_hex']).decode()
                        expected_value=dict(tag='null') if expectation['style']=='Plain' and decoded in ('','~','null','Null','NULL') else dict(tag='text',value=decoded)
                        if actual!=expected_value:errors.append('CORPUS_TYPED_VALUE_MISMATCH')
            if family=='schema' and (amendment['compare'] if amendment else fixture['compare']):
                if row.get('independent_valid') is not (error is None):errors.append('CORPUS_INDEPENDENT_ASSERTION_MISSING')
                if error is None and row.get('export_independently_valid') is not True:errors.append('CORPUS_EXPORT_NOT_REVALIDATED')
        except (KeyError,ValueError,TypeError):errors.append('CORPUS_PACKET_MALFORMED')
    if seen!=set(expected):errors.append('CORPUS_COVERAGE_INCOMPLETE')
    return sorted(set(errors))


def packet_errors(rows,root=ROOT,planned=None):
    try:return _packet_errors(rows,root,planned)
    except (KeyError,ValueError,TypeError,AttributeError,IndexError):return ['NATIVE_PACKET_MALFORMED']


def _completion_errors(rows,binary,initial_entries,final_entries,root=ROOT,require_clean=True,planned=None):
    errors=packet_errors(rows,root,planned)
    if require_clean and initial_entries:errors.append('INITIAL_SOURCE_NOT_CLEAN')
    if require_clean and final_entries:errors.append('FINAL_SOURCE_NOT_CLEAN')
    found={}
    for row in rows:
        name=identify(row,planned)
        if name is None:errors.append('UNAPPROVED_COMMAND');continue
        if row.get('batch_id')!=name:errors.append('BATCH_ID_COMMAND_MISMATCH')
        if name in found:errors.append('DUPLICATE_COMMAND_BATCH:'+name)
        found[name]=row
        if row.get('exit_code')!=0 or row.get('timeout'):errors.append('MANDATORY_COMMAND_FAILED:'+name)
        if name in PACKETS:
            binding=row.get('native_binary',{})
            if not binary or binding.get('sha256')!=binary.get('sha256') or binding.get('size_bytes')!=binary.get('size_bytes'):errors.append('PACKET_BINARY_NOT_BOUND:'+name)
            key=PACKETS[name]
            for item in row.get(key,{}).get('observations',[]):
                report=item.get('report') or item.get('batch_access_observation') or item.get('reference_access_observation')
                if isinstance(report,dict) and report.get('subject_kind')=='NATIVE_FRONTEND' and (report.get('cut') is not None or report.get('status')=='OBSERVED'):
                    images=[entry for entry in report.get('execs',[]) if entry.get('role') in {'ROOT','HELPER'}]
                    if not images or any(entry.get('device')!=binding.get('device') or entry.get('inode')!=binding.get('inode') for entry in images):errors.append('RUNTIME_IMAGE_BINDING_CHANGED:'+name)
        argv=row.get('argv',[])
        if planned is not None and '--module' in argv and not suite_passes(row,'CURRENT_DEVELOPER_MODULE'):
            errors.append('NAMED_SUITE_NOT_COMPLETE:'+name)
        if 'unittest' in argv:
            test_name=argv[argv.index('-p')+1]
            names={node.name for node in ast.walk(ast.parse(local_path(root,'tools/tests/'+test_name).read_text())) if isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef)) and node.name.startswith('test_')}
            log=row.get('stderr','')
            if not names or any(not re.search(r'^'+re.escape(case)+r' \([^\n]+\) \.\.\. ok$',log,re.M) for case in names) or not re.search(r'Ran '+str(len(names))+r' tests? in ',log):errors.append('NAMED_SUITE_NOT_COMPLETE:'+name)
    for name,_ in (batches() if planned is None else planned):
        if name not in found:errors.append('MANDATORY_BATCH_MISSING:'+name)
    for name in ('rust-frontends','rust-workspace'):
        text=found.get(name,{}).get('stdout','');matches=re.findall(r'test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;',text)
        if not matches or sum(int(row[0]) for row in matches)<=0 or any(any(int(n) for n in row[1:]) for row in matches):errors.append('RUST_SUITE_NOT_COMPLETE:'+name)
        required={'rust-frontends':('published_raw_scalar_corpus_uses_original_per_scalar_budgets','large_integer_float_dominance_is_exact_bounded_and_sign_correct','local_pointer_buffers_cannot_escape_the_remaining_retained_allowance','hostile_count_is_rejected_before_any_item_exists'),
            'rust-workspace':('cleanup_cannot_refill_the_incoming_byte_allowance','partial_receive_retains_its_byte_charge_when_the_deadline_expires')}
        if any(case+' ... ok' not in text for case in required[name]):errors.append('NAMED_RUST_ORACLE_MISSING:'+name)
    if planned is not None and not suite_passes(found.get('developer-native',{}),'CURRENT_DEVELOPER_AND_NATIVE_BOUNDARY_TESTS'):
        errors.append('SUITE_NOT_COMPLETE:developer-native')
    for name in (() if planned is not None else ('developer-native','baseline-reference')):
        try:
            summary=json.loads(found[name]['stdout'])
            if summary.get('status')!='PASS' or type(summary.get('tests_run')) is not int or summary['tests_run']<=0 or any(type(summary.get(key)) is not int or summary[key]!=0 for key in ('failures','errors','skips')):raise ValueError()
        except (ValueError,KeyError,TypeError):errors.append('SUITE_NOT_COMPLETE:'+name)
    if not binary or not re.fullmatch('[0-9a-f]{64}',binary.get('sha256','')) or type(binary.get('size_bytes')) is not int or binary['size_bytes']<=0:errors.append('NATIVE_BINARY_BINDING_MISSING')
    return sorted(set(errors))


def completion_errors(rows,binary,initial_entries,final_entries,root=ROOT,require_clean=True,planned=None):
    try:return _completion_errors(rows,binary,initial_entries,final_entries,root,require_clean,planned)
    except (OSError,ValueError,KeyError,TypeError,AttributeError,IndexError,SyntaxError):return ['EXIT_BATCH_MALFORMED']


def read_json(path,limit=16*1024*1024):
    with path.open('rb') as stream:raw=stream.read(limit+1)
    if len(raw)>limit:raise ValueError('EVIDENCE_BYTE_LIMIT')
    return json.loads(raw)


def load_rows(root,out):
    rows=read_json(local_path(out,'observations.json'))
    if not isinstance(rows,list) or len(rows)>64:raise ValueError('COMMAND_ROWS_LIMIT')
    for row in rows:
        for stream in ('stdout','stderr'):
            ref=row[stream];path=local_path(out,ref['path'])
            if path.stat().st_size!=ref['size_bytes'] or sha(path)!=ref['sha256']:raise ValueError('RAW_STREAM_BINDING_CHANGED')
            if path.stat().st_size>16*1024*1024:raise ValueError('RAW_STREAM_LIMIT')
            row[stream]=path.read_text()
    return rows


def evidence_errors(root,out,current_sources,revision,require_exit=False,receipt_data=None):
    """Verify retained bytes and current-source joins. Never trusts PASS alone."""
    errors=[]
    try:
        out=local_path(root,str(out.relative_to(root)))
        receipt=read_json(local_path(out,'receipt.json')) if receipt_data is None else receipt_data
        manifest=read_json(local_path(out,'source-manifest.json'))
        digest=hashlib.sha256(json.dumps(manifest,sort_keys=True).encode()).hexdigest()
        if digest!=receipt.get('source_sha256') or len(manifest)!=receipt.get('source_files'):errors.append('SOURCE_MANIFEST_BINDING_CHANGED')
        if manifest!=current_sources:errors.append('CURRENT_SOURCE_CHANGED')
        if not isinstance(manifest,dict) or not manifest or len(manifest)>16000:errors.append('SOURCE_MANIFEST_INVALID')
        if receipt.get('source_revision')!=revision:errors.append('SOURCE_REVISION_CHANGED')
        if receipt.get('task_id')!='LF-T010' or receipt.get('checks_passed') is not True or receipt.get('focused') is not False or receipt.get('errors'):errors.append('RECEIPT_NOT_COMPLETE')
        for name in ('source-manifest.json','observations.json','readiness.json'):
            ref=receipt.get('manifests',{}).get(name)
            path=local_path(out,name)
            if not path.is_file() or not ref or ref.get('sha256')!=sha(path) or ref.get('size_bytes')!=path.stat().st_size:errors.append('MANIFEST_RECEIPT_BINDING_MISSING:'+name)
        plan_path=local_path(out,'readiness.json');plan=read_json(plan_path) if plan_path.is_file() else {}
        if require_exit and (plan.get('status')!='READY_TO_EXECUTE_CHECKS' or plan.get('unexpected_tree_entry_count')!=0 or plan.get('source_revision')!=revision):errors.append('READINESS_NOT_CLEAN')
        bindings={item['path']:item for item in receipt.get('inputs',[])}
        for name in INPUTS:
            path=local_path(root,name);ref=bindings.get(name,{})
            if ref.get('sha256')!=sha(path) or ref.get('size_bytes')!=path.stat().st_size or manifest.get(name)!=ref.get('sha256'):errors.append('EXIT_INPUT_BINDING_CHANGED:'+name)
        if receipt.get('whole_Q08_Q09_qualified') is not False or receipt.get('product_qualification',False) is not False:errors.append('BROADER_QUALIFICATION_NOT_AUTHORIZED')
        current_toolchain=subprocess.check_output(['rustc','--version','--verbose'],cwd=root,text=True)
        if receipt.get('toolchain')!=current_toolchain or receipt.get('python')!=sys.version or receipt.get('platform')!=platform.platform():errors.append('TOOLCHAIN_PROFILE_BINDING_CHANGED')
        binary=receipt.get('binary');path=local_path(root,binary['path'])
        if sha(path)!=binary['sha256'] or path.stat().st_size!=binary['size_bytes']:errors.append('NATIVE_BINARY_CHANGED')
        if require_exit:
            if receipt.get('scope')!='NATIVE_STRICT_OFFLINE_FRONTENDS_SLICE_EXIT' or receipt.get('slice_complete') is not True or receipt.get('evidence_level')!='E2':errors.append('NOT_AN_EXIT_RECEIPT')
            if receipt.get('initial_tree_entries') or receipt.get('final_tree_entries'):errors.append('RECORDED_SOURCE_NOT_CLEAN')
        rows=load_rows(root,out)
        declared={(item['path'],item['sha256'],item['size_bytes']) for item in receipt.get('raw',[])}
        stored=read_json(local_path(out,'observations.json'))
        expected={(row[key]['path'],row[key]['sha256'],row[key]['size_bytes']) for row in stored for key in ('stdout','stderr')}
        if declared!=expected or len(receipt.get('raw',[]))!=2*len(rows):errors.append('RAW_MANIFEST_COVERAGE_CHANGED')
        errors+=completion_errors(rows,binary,receipt.get('initial_tree_entries',[]),receipt.get('final_tree_entries',[]),root,require_clean=require_exit)
    except (OSError,ValueError,KeyError,TypeError,AttributeError):errors.append('EVIDENCE_UNREADABLE_OR_UNSAFE')
    return sorted(set(errors))
