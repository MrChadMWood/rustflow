#!/usr/bin/env python3
"""Create-only LF-T008 authoring-construction evidence, not a workflow/task exit."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from dependencies import sha
from project import local_path
from record_gate_progress import snapshot,git
from record_slice import archive_binary,prepare_target

ROOT=Path(__file__).resolve().parents[1]
REQUIRED={'test_ordinary_two_task_declarations_build_natively_without_task_bodies_or_custom_manifest',
    'test_authoring_decorated_dag_records_typed_literals_without_calling_tasks','test_authoring_closure_rejects_with_explicit_diagnostic_without_body',
    'test_authoring_duplicate_explicit_task_path_is_not_automatically_renamed','test_native_authoring_graph_cycle_rejects_before_definition_commit',
    'test_native_graph_rejects_forged_unknown_task_reference','test_native_graph_requires_data_edge_for_each_output_binding',
    'test_native_graph_rejects_duplicate_data_edges','test_native_graph_rejects_unknown_output_even_with_matching_binding',
    'test_authoring_unknown_codec_has_no_pickle_fallback',
    'test_authoring_async_dag_is_not_silently_compiled_as_an_empty_graph','test_authoring_async_generator_task_is_explicitly_unsupported'}
WORKER_REQUIRED={'test_decorated_worker_import_and_body_wait_for_typed_permission',
    'test_decorated_worker_owner_death_before_permission_never_imports_source',
    'test_decorated_default_workers_do_not_share_mutated_module_globals',
    'test_decorated_consumer_cannot_bypass_missing_data_dependency',
    'test_decorated_worker_rechecks_sdk_environment_before_typed_permission',
    'test_decorated_worker_rejects_forged_wrapper_object_after_import'}
SCALAR_REQUIRED={'test_scalar_return_commits_native_result_with_independent_identity','test_scalar_none_is_present_null_not_missing_output',
    'test_scalar_arbitrary_object_fails_without_pickle_or_result','test_scalar_owner_death_before_commit_creates_no_result_or_completion',
    'test_scalar_lost_ack_replays_exact_output_without_source_or_interpreter','test_scalar_wal_write_denial_rolls_back_result_output_and_completion',
    'test_scalar_stale_owner_cannot_commit_output','test_scalar_store_rejects_changed_slot_contract_and_missing_required_output',
    'test_scalar_claimed_success_without_required_slot_never_commits','test_scalar_deleted_output_projection_is_corruption_not_new_execution',
    'test_scalar_equal_values_share_content_identity_not_attempt_provenance',
    'test_scalar_birth_sequence_cannot_point_at_terminal_instead_of_output_fact','test_scalar_reused_result_cannot_move_birth_to_later_producer',
    'test_scalar_inline_cap_rejects_before_result_or_terminal_commit'}
DATA_REQUIRED={'test_explicit_scalar_data_input_executes_native_consumer_with_committed_value','test_explicit_scalar_data_present_null_is_not_missing',
    'test_scalar_data_wrong_result_id_never_falls_back_to_available_parent','test_scalar_data_missing_command_never_uses_latest_matching_task',
    'test_scalar_data_wrong_output_port_is_not_substituted','test_scalar_data_equal_content_from_wrong_task_cannot_replace_declared_producer',
    'test_scalar_data_corrupt_parent_projection_blocks_consumer','test_scalar_data_is_rechecked_after_handshake_before_consumer_permission',
    'test_scalar_data_uncommitted_producer_proposal_cannot_release_consumer','test_scalar_data_failed_producer_has_no_eligible_result',
    'test_scalar_data_reference_cannot_override_undeclared_literal_input','test_scalar_data_changed_reference_collides_with_completed_consumer_intent'}
WORKFLOW_REQUIRED={'test_one_native_invocation_commits_two_tasks_in_one_run_and_plan','test_failed_parent_never_admits_consumer_or_claims_complete_workflow',
    'test_owner_loss_after_workflow_intent_never_silently_resumes','test_owner_loss_after_producer_keeps_result_and_never_reexecutes',
    'test_workflow_lost_ack_replays_without_interpreter_or_duplicate_tasks','test_premature_finish_cannot_accept_an_unexecuted_workflow',
    'test_forged_terminal_projection_cannot_free_unfinished_workflow','test_deleted_workflow_projection_cannot_rerun_completed_tasks',
    'test_changed_workflow_request_collides_without_reexecution','test_corrupt_committed_producer_cannot_release_workflow_consumer',
    'test_control_edge_waits_for_committed_parent_in_shared_workflow'}
OFFLINE_REQUIRED={'test_network_denied_builder_and_two_task_dag_run_and_inspect',
    'test_missing_network_isolation_is_detected_before_construction_commit',
    'test_offline_network_dependent_task_fails_without_result_or_consumer'}
CONTEXT_REQUIRED={'test_typed_context_is_injected_after_permission_with_native_attempt_identity',
    'test_typed_context_configuration_is_decoded_and_deeply_read_only','test_typed_context_cannot_be_overridden_by_authoring_argument',
    'test_untyped_reserved_context_parameter_rejects_explicitly','test_positional_context_parameter_is_not_misbound_as_user_input',
    'test_defaulted_context_parameter_rejects_instead_of_using_ambient_value','test_typed_context_owner_loss_before_grant_never_executes_body',
    'test_forward_annotation_context_is_resolved_without_evaluating_annotation_code','test_unknown_context_annotation_rejects_without_evaluation',
    'test_two_task_workflow_context_shares_run_and_keeps_distinct_attempts','test_native_context_binding_cannot_be_forged_by_custom_construction',
    'test_builder_sdk_bundle_rejects_wrong_binding_shape_size_and_digest_before_build',
    'test_builder_sdk_bundle_subject_mismatch_refuses_before_evaluating_sdk_or_source',
    'test_valid_bundle_withheld_build_times_out_without_evaluating_sdk',
    'test_builder_sdk_valid_bundle_then_build_evaluates_the_same_verified_package'}
FILE_REQUIRED={'test_decorated_file_is_native_hashed_installed_committed_and_passively_reopened',
    'test_empty_managed_file_is_present_not_missing_or_json_null','test_file_limit_blocks_actual_worker_write_before_output_commit',
    'test_returned_path_cannot_substitute_for_native_managed_file','test_replaced_stage_refuses_typed_permission_and_never_creates_result',
    'test_owner_loss_before_file_install_retains_stage_and_blocks_reexecution','test_lost_file_ack_replays_without_interpreter_or_duplicate_output',
    'test_deleted_file_projection_is_corruption_not_permission_to_rerun','test_equal_file_content_reuses_blob_and_result_with_distinct_output_provenance',
    'test_wal_write_denial_creates_no_file_result_or_completion','test_one_mebibyte_file_payload_never_enters_output_ipc',
    'test_corrupt_current_file_refuses_native_content_verification_but_preserves_history','test_file_result_birth_cannot_be_shifted_to_output_or_terminal_fact',
    'test_owner_death_after_file_install_keeps_unreferenced_blob_without_result','test_missing_stage_registration_cannot_authorize_file_body',
    'test_changed_executor_environment_cannot_reach_file_body','test_file_admission_requires_matching_finite_native_producer_limit',
    'test_success_proposal_without_installed_blob_capability_cannot_commit_file','test_worker_file_proposal_cannot_add_an_authoritative_path'}
FILE_DATA_REQUIRED={'test_file_data_dag_commits_one_run_and_exact_parent_result_without_payload_ipc',
    'test_empty_file_data_is_present_and_consumed_as_empty_file','test_mebibyte_file_data_stays_outside_ipc',
    'test_managed_file_input_rejects_writes_and_keeps_blob_unchanged','test_corrupt_file_before_consumer_admission_blocks_without_running_consumer',
    'test_missing_file_before_consumer_admission_is_not_an_eligible_input','test_file_is_rehashed_after_handshake_before_typed_consumer_permission',
    'test_equal_content_replacement_after_handshake_cannot_silently_rebind_input',
    'test_content_guard_blocks_exclusive_retention_through_consumer_execution','test_lost_content_guard_refuses_consumer_permission',
    'test_wrong_file_result_id_never_falls_back_to_matching_blob','test_file_workflow_lost_ack_replays_without_interpreter_or_reexecution',
    'test_failed_file_producer_does_not_admit_consumer','test_literal_text_equal_to_file_result_id_remains_literal_text',
    'test_file_input_can_feed_a_second_native_managed_file_output','test_read_only_file_object_cannot_be_implicitly_serialized_as_scalar_output',
    'test_file_data_dag_executes_under_verified_denied_network','test_equal_file_result_from_wrong_task_cannot_replace_declared_parent'}
SOURCE_REQUIRED={'test_public_run_source_emits_one_result_and_survives_native_inspection',
    'test_public_compile_returns_definition_ref_without_running_task_bodies','test_untrusted_source_never_imports_or_creates_source_intent',
    'test_source_lost_ack_replays_with_deleted_source_and_no_reexecution','test_changed_interpreter_argument_collides_before_source_or_interpreter_use',
    'test_changed_editable_code_with_same_prepared_environment_gets_new_identity','test_unqualified_interpreter_copy_is_rejected_without_running_code',
    'test_failed_domain_run_has_exit_five_and_inspection_preserves_failed_outcome','test_deleted_source_projection_is_corruption_not_permission_to_reexecute',
    'test_thin_sdk_client_compiles_and_runs_with_literal_native_invocations','test_public_file_source_runs_under_verified_network_denial',
    'test_broken_terminal_ack_replays_committed_source_without_reexecution','test_owner_death_during_source_task_stops_workers_and_never_silently_restarts',
    'test_source_profile_fifo_rejects_without_blocking_or_importing'}
SOURCE_REQUIRED |= {'test_interpreter_byte_change_is_refused_with_unchanged_selection_and_profile',
    'test_source_edit_after_capture_consumes_retained_bytes_not_reopened_path',
    'test_prepared_source_run_never_invokes_ambient_environment_manager',
    'test_missing_prepared_interpreter_never_falls_back_to_environment_acquisition'}
SOURCE_REQUIRED.add('test_public_inspection_visibly_labels_opaque_tasks_noncacheable')


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True)
    parser.add_argument('--task-exit',action='store_true');parser.add_argument('--allow-untracked-loop-state',action='store_true')
    parser.add_argument('--identity-audit',action='store_true')
    parser.add_argument('--scope',choices=['construction','decorated-worker','scalar-result','scalar-data','workflow','offline-workflow','typed-context','managed-file','file-data','source'],default='construction');args=parser.parse_args()
    file_data_scope=args.scope in ('file-data','source')
    file_scope=args.scope in ('managed-file','file-data','source')
    context_scope=args.scope in ('typed-context','managed-file','file-data','source')
    workflow_scope=args.scope in ('workflow','offline-workflow','typed-context','managed-file','file-data','source')
    offline_scope=args.scope in ('offline-workflow','typed-context','managed-file','file-data','source')
    workflow_required=WORKFLOW_REQUIRED | (OFFLINE_REQUIRED if offline_scope else set())
    required=REQUIRED | (WORKER_REQUIRED if args.scope!='construction' else set()) | (SCALAR_REQUIRED if args.scope in ('scalar-result','scalar-data') or workflow_scope else set()) | (DATA_REQUIRED if args.scope=='scalar-data' or workflow_scope else set())
    out=local_path(ROOT,args.out)
    if args.task_exit and args.scope!='source':raise SystemExit('Task exit requires the complete source scope')
    if args.identity_audit and args.scope!='source':raise SystemExit('Identity audit requires source scope')
    prefix=ROOT/('qualification/tasks/LF-T008' if args.task_exit else 'qualification/progress/LF-T008')
    if out.exists() or not out.is_relative_to(prefix):raise SystemExit('Use a new LF-T008 evidence directory')
    source=snapshot();revision=git('rev-parse','HEAD').strip();dirty=git('status','--porcelain','--untracked-files=all')
    initial_entries=[entry for entry in git('status','--porcelain','-z','--untracked-files=all').split('\0') if entry]
    plan=None
    if args.identity_audit:
        from authoring_exit import readiness
        plan=readiness(revision,initial_entries,args.allow_untracked_loop_state)
    if args.task_exit:
        from authoring_exit import readiness
        plan=readiness(revision,initial_entries,args.allow_untracked_loop_state)
        if plan['status']!='READY_TO_EXECUTE_CHECKS' or out!=ROOT/plan['out_path']:
            print(json.dumps(plan,indent=2));return 4
    digest=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest();errors=[];rows=[];binaries=[]
    commands=[[sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/native-startup/workspace-inventory.json','--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_trusted_builder.py','-v'],
        [sys.executable,'-B','tools/project.py','test-tools'],[sys.executable,'-B','tools/project.py','test-baseline'],[sys.executable,'-B','tools/project.py','verify']]
    if workflow_scope:commands.insert(5,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_python_workflow.py','-v'])
    if context_scope:commands.insert(6,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_python_context.py','-v'])
    if file_scope:commands.insert(7,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_python_file.py','-v'])
    if file_data_scope:commands.insert(8,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_python_file_workflow.py','-v'])
    if args.scope=='source':commands.insert(9,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_source_cli.py','-v'])
    prepare_target(ROOT)
    with tempfile.TemporaryDirectory(prefix='authoring-progress-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary);env={'PATH':os.environ['PATH'],'HOME':os.environ['HOME'],'CARGO_HOME':str(ROOT/'.cargo-home'),
            'CARGO_TARGET_DIR':str(temporary/'clean-build'),'CARGO_INCREMENTAL':'0','TMPDIR':str(temporary)}
        for index,command in enumerate(commands):
            packet=temporary/f'{index}-builder.json';workflow_packet=temporary/f'{index}-workflow.json';context_packet=temporary/f'{index}-context.json';file_packet=temporary/f'{index}-file.json';file_data_packet=temporary/f'{index}-file-data.json';source_packet=temporary/f'{index}-source.json'
            limit=900 if command[-1]=='test-tools' else 360 if 'test_trusted_builder.py' in command else 180
            try:
                result=subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_BUILDER_EVIDENCE=str(packet),RUSTFLOW_WORKFLOW_EVIDENCE=str(workflow_packet),RUSTFLOW_CONTEXT_EVIDENCE=str(context_packet),RUSTFLOW_FILE_EVIDENCE=str(file_packet),RUSTFLOW_FILE_DATA_EVIDENCE=str(file_data_packet),RUSTFLOW_SOURCE_COMMAND_EVIDENCE=str(source_packet)),capture_output=True,text=True,timeout=limit)
            except subprocess.TimeoutExpired as error:
                def text(value):return value.decode('utf-8',errors='replace') if isinstance(value,bytes) else value or ''
                result=subprocess.CompletedProcess(command,None,text(error.stdout),text(error.stderr))
                errors.append('COMMAND_TIMED_OUT:'+str(index))
            row={'argv':command,'timeout_seconds':limit,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
            if result.returncode is None:row.update(status='TIMED_OUT',shutdown='NOT_INDEPENDENTLY_OBSERVED')
            if packet.is_file():
                data=json.loads(packet.read_text());row['native_builder_controls']=data
                cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                errors.extend('MISSING_NATIVE_AUTHORING_ORACLE:'+name for name in sorted(required-cases))
            elif 'test_trusted_builder.py' in command or command[-1]=='test-tools':errors.append('NATIVE_AUTHORING_OBSERVATIONS_MISSING')
            if workflow_scope:
                if workflow_packet.is_file():
                    data=json.loads(workflow_packet.read_text());row['native_workflow_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_WORKFLOW_ORACLE:'+name for name in sorted(workflow_required-cases))
                elif 'test_python_workflow.py' in command or command[-1]=='test-tools':errors.append('NATIVE_WORKFLOW_OBSERVATIONS_MISSING')
            if context_scope:
                if context_packet.is_file():
                    data=json.loads(context_packet.read_text());row['native_context_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_CONTEXT_ORACLE:'+name for name in sorted(CONTEXT_REQUIRED-cases))
                elif 'test_python_context.py' in command or command[-1]=='test-tools':errors.append('NATIVE_CONTEXT_OBSERVATIONS_MISSING')
            if file_scope:
                if file_packet.is_file():
                    data=json.loads(file_packet.read_text());row['native_file_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_FILE_ORACLE:'+name for name in sorted(FILE_REQUIRED-cases))
                elif 'test_python_file.py' in command or command[-1]=='test-tools':errors.append('NATIVE_FILE_OBSERVATIONS_MISSING')
            if file_data_scope:
                if file_data_packet.is_file():
                    data=json.loads(file_data_packet.read_text());row['native_file_data_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_FILE_DATA_ORACLE:'+name for name in sorted(FILE_DATA_REQUIRED-cases))
                elif 'test_python_file_workflow.py' in command or command[-1]=='test-tools':errors.append('NATIVE_FILE_DATA_OBSERVATIONS_MISSING')
            if args.scope=='source':
                if source_packet.is_file():
                    data=json.loads(source_packet.read_text());row['native_source_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_SOURCE_ORACLE:'+name for name in sorted(SOURCE_REQUIRED-cases))
                elif 'test_source_cli.py' in command or command[-1]=='test-tools':errors.append('NATIVE_SOURCE_OBSERVATIONS_MISSING')
            if command[-1]=='test-tools':
                try:suite=json.loads(result.stdout)
                except ValueError:suite={}
                if suite.get('status')!='PASS' or any(type(suite.get(k)) is not int or suite[k]!=0 for k in ('failures','errors','skips')):errors.append('DEVELOPER_SUITE_NOT_COMPLETE')
            rows.append(row)
        for name,relative in [('trusted_builder','debug/examples/trusted_builder'),('flow','debug/flow'),('task_context','debug/examples/task_context')]:
            binary=Path(env['CARGO_TARGET_DIR'])/relative
            if binary.is_file():binaries.append(dict(archive_binary(binary,name),name=name))
            else:errors.append('NATIVE_BINARY_MISSING:'+name)
        if workflow_scope:
            binary=Path(env['CARGO_TARGET_DIR'])/'debug/examples/python_workflow'
            if binary.is_file():binaries.append(dict(archive_binary(binary,'python_workflow'),name='python_workflow'))
            else:errors.append('NATIVE_BINARY_MISSING:python_workflow')
        rustc=subprocess.check_output(['rustc','--version','--verbose'],cwd=ROOT,env=env,text=True)
    if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
    final_entries=[entry for entry in git('status','--porcelain','-z','--untracked-files=all').split('\0') if entry]
    if args.task_exit:
        from authoring_exit import completion_errors
        errors.extend(completion_errors(rows,binaries,initial_entries,final_entries,args.allow_untracked_loop_state))
    passed=not errors and all(row['exit_code']==0 for row in rows);out.mkdir(parents=True);raw=[]
    def write(name,value,role):
        path=out/name;path.write_text(json.dumps(value,indent=2)+'\n');ref={'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size,'role':role};raw.append(ref);return ref
    for index,row in enumerate(rows):
        if 'native_builder_controls' in row:row['native_builder_controls']=write(f'{index}-builder-controls.json',row['native_builder_controls'],'supplement')
        if 'native_workflow_controls' in row:row['native_workflow_controls']=write(f'{index}-workflow-controls.json',row['native_workflow_controls'],'supplement')
        if 'native_context_controls' in row:row['native_context_controls']=write(f'{index}-context-controls.json',row['native_context_controls'],'supplement')
        if 'native_file_controls' in row:row['native_file_controls']=write(f'{index}-file-controls.json',row['native_file_controls'],'supplement')
        if 'native_file_data_controls' in row:row['native_file_data_controls']=write(f'{index}-file-data-controls.json',row['native_file_data_controls'],'supplement')
        if 'native_source_controls' in row:row['native_source_controls']=write(f'{index}-source-controls.json',row['native_source_controls'],'supplement')
        for stream in ('stdout','stderr'):
            if row[stream]:row[stream]=write(f'{index}-{stream}.json',{'text':row[stream]},'supplement')
    write('observations.json',{'commands':rows,'errors':errors},'observations')
    write('build-manifest.json',{'source_revision':revision,'source_sha256':digest,'source_files':source,'dirty_tree':dirty,
        'cargo_lock_sha256':sha(ROOT/'Cargo.lock'),'fresh_locked_offline_build':True,'inherited_compiler_overrides':False,
        'binary_artifacts':binaries,'rustc':rustc,'python':sys.version,'initial_tree_entries':initial_entries,'final_tree_entries':final_entries},'build_manifest')
    write('fixture-manifest.json',{'fixture':'tests/fixtures/minimal/two_tasks.py','sha256':sha(ROOT/'tests/fixtures/minimal/two_tasks.py'),
        'required_native_oracles':sorted(required),'task_body_execution':'SELECTED_DECORATED_ROOT_OBSERVED' if args.scope!='construction' else 'NOT_CLAIMED_IN_THIS_SCOPE',
        'scalar_result_commit':'OBSERVED' if args.scope in ('scalar-result','scalar-data') or workflow_scope else 'NOT_CLAIMED_IN_THIS_SCOPE',
        'explicit_scalar_data':'OBSERVED' if args.scope=='scalar-data' or workflow_scope else 'NOT_CLAIMED_IN_THIS_SCOPE',
        'workflow_oracles':sorted(workflow_required) if workflow_scope else [],
        'context_oracles':sorted(CONTEXT_REQUIRED) if context_scope else [],
        'file_oracles':sorted(FILE_REQUIRED) if file_scope else [],
        'file_data_oracles':sorted(FILE_DATA_REQUIRED) if file_data_scope else [],
        'source_oracles':sorted(SOURCE_REQUIRED) if args.scope=='source' else [],
        'full_dag_execution':'PUBLIC_NATIVE_SOURCE_TO_RUN_OBSERVED' if args.scope=='source' else 'NATIVE_FILE_DATA_SHARED_RUN_OBSERVED' if file_data_scope else 'NATIVE_SCALAR_SHARED_RUN_OBSERVED' if workflow_scope else 'NOT_RUN'},'fixture_manifest')
    write('profile-manifest.json',{'path':'profiles/candidates/builder-linux.json','sha256':sha(ROOT/'profiles/candidates/builder-linux.json'),
        'status':'CANDIDATE_UNQUALIFIED','network_denied_dag_execution':'OBSERVED_TEST_HOST_NAMESPACE' if offline_scope else 'NOT_RUN',
        'network_helper_contract':'contracts/namespace-helper.json' if offline_scope else None},'profile_manifest')
    if plan is not None:write('task-exit-readiness.json',plan,'supplement')
    review=ROOT/'qualification/reviews/LF-T008'/({'construction':'authoring-construction-review.md','decorated-worker':'decorated-worker-review.md','scalar-result':'scalar-result-review.md','scalar-data':'scalar-data-review.md','workflow':'native-workflow-review.md','offline-workflow':'offline-workflow-review.md','typed-context':'typed-context-review.md','managed-file':'decorated-file-review.md','file-data':'file-data-review.md','source':'public-source-review.md'}[args.scope]);data=review.read_bytes()
    if args.task_exit or args.identity_audit:
        review=ROOT/'qualification/reviews/LF-T008'/('task-exit-audit.md' if args.task_exit else 'identity-readiness-review.md');data=review.read_bytes()
    if source.get(str(review.relative_to(ROOT)))!=hashlib.sha256(data).hexdigest():passed=False;errors.append('REVIEW_SOURCE_CHANGED')
    (out/review.name).write_bytes(data);raw.append({'path':review.name,'sha256':sha(out/review.name),'size_bytes':len(data),'role':'supplement'})
    write('receipt.json',{'task_id':'LF-T008','source_revision':revision,'source_sha256':digest,'executed_at':datetime.now(timezone.utc).isoformat(),
        'checks_passed':passed,'slice_complete':bool(args.task_exit and passed),'scope':{'construction':'NATIVE_ORDINARY_AUTHORING_CONSTRUCTION_ONLY','decorated-worker':'NATIVE_DECORATED_LITERAL_WORKER_COMPONENT','scalar-result':'NATIVE_DECORATED_SCALAR_RESULT_COMMIT','scalar-data':'NATIVE_EXPLICIT_SCALAR_DATA_MATERIALIZATION','workflow':'NATIVE_SCALAR_DAG_SHARED_RUN','offline-workflow':'NATIVE_SCALAR_DAG_NETWORK_DENIED_TEST_HOST','typed-context':'NATIVE_RESTRICTED_TYPED_TASK_CONTEXT','managed-file':'NATIVE_DECORATED_MANAGED_FILE_OUTPUT','file-data':'NATIVE_SHARED_RUN_MANAGED_FILE_DATA','source':'PUBLIC_NATIVE_SOURCE_FRONTEND_AND_THIN_CLIENT'}[args.scope],'evidence_level':'E2',
        'raw_evidence':list(raw),'reviewer':'OpenCode implementation agent; self-review only','product_qualification':'PARTIAL_COMPONENT_ONLY',
        'limitations':['Finite all_success builtin json/file DAG subset only; source compile/run client does not implement saved-plan apply',
            'General triggers/continuations/log/secret/effect capabilities and retained-stage recovery not integrated',
            'Network denial is a test-host observation, not a production sandbox capability',
            'No full Q07/Q10/Q12/frontend parity/environment closure or release qualification']},'supplement')
    print(json.dumps({'receipt':str(out.relative_to(ROOT)/'receipt.json'),'checks_passed':passed,'slice_complete':bool(args.task_exit and passed)}));return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
