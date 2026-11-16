#!/usr/bin/env python3
"""Create-only LF-T009 progress or explicitly admitted clean-source slice exit."""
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
REQUIRED={'test_cfg1_layer_precedence_lists_replace_and_maps_merge_with_leaf_origins',
    'test_missing_explicit_null_and_defaulted_null_have_distinct_presence',
    'test_forbidden_invocation_override_rejects_even_when_value_is_unchanged',
    'test_unknown_lower_layer_field_cannot_be_hidden_by_later_precedence',
    'test_scalar_type_coercion_is_never_used_to_make_overrides_valid',
    'test_schema_unknown_keywords_and_defaults_are_explicitly_unsupported',
    'test_origin_changes_do_not_enter_the_execution_fingerprint',
    'test_literal_reference_looking_text_remains_literal_and_unresolved',
    'test_layer_permutation_or_omission_is_not_accepted_as_precedence',
    'test_required_fields_are_checked_after_valid_partial_map_layers_merge',
    'test_invocation_permissions_are_segment_scoped_and_unknown_policy_paths_reject',
    'test_json_pointer_escaping_preserves_exact_data_keys_and_origins',
    'test_nullable_map_replacement_drops_stale_child_values_and_origins',
    'test_empty_map_patch_merges_rather_than_clearing_existing_children',
    'test_closed_request_and_schema_reject_unknown_control_fields',
    'test_schema_work_budget_exhaustion_is_a_structured_resource_refusal',
    'test_large_config_input_is_refused_before_output_allocation',
    'test_delivered_candidate_schema_and_example_match_native_resolution',
    'test_finite_float_bits_remain_exact_and_integer_coercion_rejects'}
BINDING_REQUIRED={'test_static_bindings_preserve_literals_and_defer_runtime_references',
    'test_parameters_bind_only_after_static_phase_and_preserve_present_null','test_missing_parameter_is_absent_not_a_fabricated_null',
    'test_runtime_context_is_explicit_and_unavailable_interval_remains_absent','test_plan_cannot_accept_runtime_context_even_if_caller_supplies_it',
    'test_scheduled_interval_and_partition_are_supplied_not_derived_from_clock','test_present_null_interval_and_unknown_context_field_are_rejected',
    'test_output_reference_never_becomes_value_from_passive_runtime_inspection','test_secret_reference_remains_metadata_at_every_inspection_phase',
    'test_secret_plaintext_injection_is_rejected_without_echo_or_secret_hash','test_same_reference_name_does_not_erase_distinct_capability_scope',
    'test_invalid_binding_shapes_and_empty_references_refuse','test_unknown_phase_and_untyped_reference_string_are_not_interpreted',
    'test_delivered_binding_example_preserves_deferred_authority_boundaries','test_binding_work_budget_is_reserved_for_supplied_value_trees'}
PARAMETER_REQUIRED={'test_ordinary_parameter_binding_reaches_fresh_worker_from_definition',
    'test_missing_parameter_refuses_before_task_admission_or_body','test_present_null_parameter_reaches_worker_as_none_not_missing',
    'test_reference_looking_literal_argument_does_not_bind_a_parameter','test_parameter_change_recompiles_definition_and_changes_worker_input',
    'test_actual_parameter_reference_requires_map_not_unreferenced_general_value'}
CONTEXT_REQUIRED={'test_context_references_match_native_admission_and_typed_worker_context',
    'test_required_unavailable_interval_refuses_before_admission_or_worker_body',
    'test_context_review_stays_deferred_without_fabricated_execution_ids',
    'test_context_from_retained_task_configuration_matches_typed_context',
    'test_literal_context_looking_string_stays_literal_in_fresh_worker',
    'test_unknown_context_field_cannot_fall_back_to_ambient_clock',
    'test_runtime_context_observation_is_deeply_read_only_and_absence_not_null',
    'test_context_metadata_corruption_after_handshake_refuses_typed_permission',
    'test_context_ref_worker_waits_for_permission_and_replays_without_source',
    'test_caller_context_dto_is_not_an_execution_argument',
    'test_shared_run_context_refs_keep_distinct_attempts_across_data_edge'}
SECRET_REQUIRED={'test_authorized_secret_reaches_worker_use_but_not_managed_records_or_hashes',
    'test_missing_grant_refuses_before_task_admission_or_secret_use','test_same_reference_with_wrong_scope_does_not_authorize_secret',
    'test_unavailable_environment_secret_refuses_before_import_or_body','test_secret_bytes_are_not_inherited_by_builder_or_task_environment',
    'test_secret_task_stdout_stderr_and_split_literals_are_dropped','test_secret_scalar_return_cannot_become_persisted_value_or_digest',
    'test_secret_derived_hash_return_is_refused_before_result_identity','test_secret_replay_and_passive_inspection_need_no_source_or_live_credential',
    'test_secret_scope_change_with_same_intent_collides_before_new_resolution',
    'test_secret_review_retains_only_metadata_and_withheld_permission_never_calls_body',
    'test_over_capacity_secret_is_refused_without_body_or_persistence',
    'test_noncanonical_unicode_credential_is_delivered_without_identity_normalization',
    'test_unrequested_extra_grant_is_never_resolved','test_native_guard_rejects_secret_completion_before_digest_even_if_sdk_is_modified',
    'test_secret_file_output_contract_is_refused_before_admission','test_duplicate_or_malformed_grants_refuse_before_source_intent',
    'test_worker_handle_is_closed_before_process_exit_hooks'}
LAYERED_REQUIRED={'test_six_layer_effective_configuration_reaches_real_worker_and_native_context',
    'test_forbidden_invocation_configuration_refuses_before_admission',
    'test_invalid_lower_layer_cannot_be_hidden_by_valid_later_configuration',
    'test_configuration_integer_is_never_coerced_from_text',
    'test_configuration_schema_default_annotation_is_not_silently_applied',
    'test_compile_and_passive_inspect_retain_origins_without_running_worker',
    'test_origin_label_changes_preserve_semantic_configuration_fingerprint',
    'test_effective_configuration_change_reaches_worker_and_changes_definition',
    'test_unknown_configuration_task_path_is_not_ignored',
    'test_literal_configuration_and_layer_request_cannot_silently_override_each_other',
    'test_layered_configuration_terminal_replay_needs_no_source',
    'test_repeated_task_calls_each_get_native_resolved_configuration',
    'test_store_recomputes_configuration_proof_before_atomic_construction_commit',
    'test_committed_construction_cannot_replay_with_omitted_configuration_proof'}
DEFAULT_REQUIRED={'test_schema_default_null_missing_and_explicit_null_have_distinct_presence',
    'test_component_schema_defaults_override_engine_but_explicit_component_values_win',
    'test_engine_schema_defaults_precede_engine_values_and_later_layers',
    'test_schema_default_lists_replace_and_explicit_empty_list_stays_empty',
    'test_optional_object_without_own_default_is_not_created_by_child_defaults',
    'test_explicit_object_default_activates_child_defaults_with_exact_origins',
    'test_later_null_replaces_default_object_and_removes_child_origins',
    'test_invalid_default_type_cannot_be_hidden_by_explicit_valid_value',
    'test_invalid_unused_nested_default_is_rejected_before_resolution',
    'test_required_properties_are_checked_after_default_and_explicit_layers_merge',
    'test_default_origin_is_explicit_and_cannot_claim_a_nondefault_layer',
    'test_schema_default_origin_labels_do_not_enter_semantic_fingerprint',
    'test_schema_default_pointer_escaping_and_reference_looking_text_are_literal',
    'test_array_item_default_never_creates_or_rewrites_array_elements',
    'test_tag_shaped_default_object_is_data_not_a_value_or_reference',
    'test_default_keyword_without_explicit_lowering_origin_remains_unsupported',
    'test_large_default_array_exhausts_shared_work_budget_without_partial_result',
    'test_unknown_default_object_field_is_rejected_even_if_higher_layer_is_valid',
    'test_schema_default_does_not_bypass_invocation_override_permissions',
    'test_delivered_default_schema_example_matches_native_lowering'}
DEFAULT_WORKER_REQUIRED={'test_schema_defaults_reach_worker_context_and_native_retained_proof',
    'test_explicit_task_values_override_schema_defaults_in_actual_worker',
    'test_default_provenance_replay_and_native_inspection_need_no_source'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True);parser.add_argument('--bindings',action='store_true');parser.add_argument('--runtime-context',action='store_true');parser.add_argument('--secrets',action='store_true');parser.add_argument('--layered-config',action='store_true');parser.add_argument('--schema-defaults',action='store_true');parser.add_argument('--task-exit',action='store_true');args=parser.parse_args()
    if args.runtime_context and not args.bindings:raise SystemExit('Runtime context requires the binding scope')
    if args.secrets and not args.runtime_context:raise SystemExit('Secrets require the binding/runtime-context scopes')
    if args.layered_config and not args.secrets:raise SystemExit('Layered config requires the preceding binding/context/secret scopes')
    if args.schema_defaults and not args.layered_config:raise SystemExit('Schema defaults require layered config and preceding scopes')
    if args.task_exit and not args.schema_defaults:raise SystemExit('Task exit requires every configuration/binding scope')
    out=local_path(ROOT,args.out)
    prefix=ROOT/('qualification/tasks/LF-T009' if args.task_exit else 'qualification/progress/LF-T009')
    if out.exists() or not out.is_relative_to(prefix):raise SystemExit('Use a new LF-T009 evidence directory')
    revision=git('rev-parse','HEAD').strip();initial_entries=[entry for entry in git('status','--porcelain','-z','--untracked-files=all').split('\0') if entry];plan=None
    if args.task_exit:
        from config_exit import readiness
        plan=readiness(revision,initial_entries)
        if plan['status']!='READY_TO_EXECUTE_CHECKS':print(json.dumps(plan,indent=2));return 4
        if out!=ROOT/plan['out_path']:raise SystemExit('Use the exact source/build/profile task-exit path')
    source=snapshot();dirty=git('status','--porcelain','--untracked-files=all')
    source_sha=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest();errors=[];rows=[]
    commands=[[sys.executable,'-B','tools/dependencies.py','check','qualification/candidates/task-config/workspace-inventory.json','--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_config_cli.py','-v'],
        [sys.executable,'-B','tools/project.py','test-tools'],[sys.executable,'-B','tools/project.py','test-baseline'],[sys.executable,'-B','tools/project.py','verify']]
    if args.bindings:
        commands[5:5]=[[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',pattern,'-v'] for pattern in ('test_binding_cli.py','test_parameter_worker.py')]
    if args.runtime_context:commands.insert(7,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_runtime_context_worker.py','-v'])
    if args.secrets:commands.insert(8,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_secret_worker.py','-v'])
    if args.layered_config:commands.insert(9,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_layered_config_worker.py','-v'])
    if args.schema_defaults:commands.insert(10,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_config_defaults.py','-v'])
    prepare_target(ROOT)
    with tempfile.TemporaryDirectory(prefix='config-progress-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary);env={'PATH':os.environ['PATH'],'HOME':os.environ['HOME'],'CARGO_HOME':str(ROOT/'.cargo-home'),
            'CARGO_TARGET_DIR':str(temporary/'clean-build'),'CARGO_INCREMENTAL':'0','TMPDIR':str(temporary)}
        for index,command in enumerate(commands):
            # 739 existing developer cases measured 839.614s; eighteen real
            # secret-worker controls add about a minute. Outer batch bound only;
            # product/profile and individual process deadlines are unchanged.
            packet=temporary/f'{index}-config.json';binding_packet=temporary/f'{index}-binding.json';parameter_packet=temporary/f'{index}-parameter.json';context_packet=temporary/f'{index}-context.json';secret_packet=temporary/f'{index}-secret.json';layered_packet=temporary/f'{index}-layered.json';limit=1200 if command[-1]=='test-tools' and args.secrets else 900 if command[-1]=='test-tools' else 180
            default_packet=temporary/f'{index}-defaults.json';default_worker_packet=temporary/f'{index}-default-worker.json'
            try:result=subprocess.run(command,cwd=ROOT,env=dict(env,RUSTFLOW_CONFIG_EVIDENCE=str(packet),RUSTFLOW_BINDING_EVIDENCE=str(binding_packet),RUSTFLOW_PARAMETER_EVIDENCE=str(parameter_packet),RUSTFLOW_RUNTIME_CONTEXT_EVIDENCE=str(context_packet),RUSTFLOW_SECRET_EVIDENCE=str(secret_packet),RUSTFLOW_LAYERED_CONFIG_EVIDENCE=str(layered_packet),RUSTFLOW_CONFIG_DEFAULT_EVIDENCE=str(default_packet),RUSTFLOW_DEFAULT_WORKER_EVIDENCE=str(default_worker_packet)),capture_output=True,text=True,timeout=limit)
            except subprocess.TimeoutExpired as error:
                def text(value):return value.decode('utf-8',errors='replace') if isinstance(value,bytes) else value or ''
                result=subprocess.CompletedProcess(command,None,text(error.stdout),text(error.stderr));errors.append('COMMAND_TIMED_OUT:'+str(index))
            row={'argv':command,'timeout_seconds':limit,'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr}
            if packet.is_file():
                data=json.loads(packet.read_text());row['config_controls']=data
                cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                errors.extend('MISSING_NATIVE_CFG1_ORACLE:'+name for name in sorted(REQUIRED-cases))
            elif 'test_config_cli.py' in command or command[-1]=='test-tools':errors.append('CONFIG_OBSERVATIONS_MISSING')
            if args.bindings:
                for file,pattern,key,required in ((binding_packet,'test_binding_cli.py','binding_controls',BINDING_REQUIRED),(parameter_packet,'test_parameter_worker.py','parameter_controls',PARAMETER_REQUIRED)):
                    if file.is_file():
                        data=json.loads(file.read_text());row[key]=data
                        cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                        errors.extend('MISSING_NATIVE_BINDING_ORACLE:'+name for name in sorted(required-cases))
                    elif pattern in command or command[-1]=='test-tools':errors.append('BINDING_OBSERVATIONS_MISSING:'+key)
            if args.runtime_context:
                if context_packet.is_file():
                    data=json.loads(context_packet.read_text());row['runtime_context_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_CONTEXT_ORACLE:'+name for name in sorted(CONTEXT_REQUIRED-cases))
                elif 'test_runtime_context_worker.py' in command or command[-1]=='test-tools':errors.append('RUNTIME_CONTEXT_OBSERVATIONS_MISSING')
            if command[-1] in ('test-tools','test-baseline'):
                try:summary=json.loads(result.stdout)
                except ValueError:summary={}
                if summary.get('status')!='PASS' or type(summary.get('tests_run')) is not int or summary['tests_run']<=0 or any(type(summary.get(k)) is not int or summary[k]!=0 for k in ('failures','errors','skips')):errors.append('SUITE_NOT_COMPLETE:'+command[-1])
            if args.secrets:
                if secret_packet.is_file():
                    data=json.loads(secret_packet.read_text());row['secret_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_SECRET_ORACLE:'+name for name in sorted(SECRET_REQUIRED-cases))
                elif 'test_secret_worker.py' in command or command[-1]=='test-tools':errors.append('SECRET_OBSERVATIONS_MISSING')
            if args.layered_config:
                if layered_packet.is_file():
                    data=json.loads(layered_packet.read_text());row['layered_config_controls']=data
                    cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                    errors.extend('MISSING_NATIVE_LAYERED_CONFIG_ORACLE:'+name for name in sorted(LAYERED_REQUIRED-cases))
                elif 'test_layered_config_worker.py' in command or command[-1]=='test-tools':errors.append('LAYERED_CONFIG_OBSERVATIONS_MISSING')
            if args.schema_defaults:
                for file,key,required in ((default_packet,'schema_default_controls',DEFAULT_REQUIRED),(default_worker_packet,'default_worker_controls',DEFAULT_WORKER_REQUIRED)):
                    if file.is_file():
                        data=json.loads(file.read_text());row[key]=data
                        cases={item.get('case','').rsplit('.',1)[-1] for item in data['observations']}
                        errors.extend('MISSING_NATIVE_SCHEMA_DEFAULT_ORACLE:'+name for name in sorted(required-cases))
                    elif 'test_config_defaults.py' in command or command[-1]=='test-tools':errors.append('SCHEMA_DEFAULT_OBSERVATIONS_MISSING:'+key)
            rows.append(row)
        from config_exit import BINARIES
        binaries=[]
        for name in BINARIES if args.task_exit else ('flow',):
            binary=Path(env['CARGO_TARGET_DIR'])/'debug'/('flow' if name=='flow' else 'examples/'+name)
            if binary.is_file():binaries.append(dict(archive_binary(binary,name),name=name))
            else:errors.append('NATIVE_BINARY_MISSING:'+name)
        rustc=subprocess.check_output(['rustc','--version','--verbose'],env=env,cwd=ROOT,text=True)
    if snapshot()!=source or git('rev-parse','HEAD').strip()!=revision:errors.append('SOURCE_CHANGED_DURING_CHECKS')
    final_entries=[entry for entry in git('status','--porcelain','-z','--untracked-files=all').split('\0') if entry]
    if args.task_exit:
        from config_exit import completion_errors
        errors.extend(completion_errors(rows,binaries,initial_entries,final_entries))
    passed=not errors and all(row['exit_code']==0 for row in rows);out.mkdir(parents=True);raw=[]
    def write(name,value,role):
        path=out/name;path.write_text(json.dumps(value,indent=2)+'\n');raw.append({'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size,'role':role})
    for index,row in enumerate(rows):
        if 'config_controls' in row:
            name=f'{index}-config-controls.json';write(name,row['config_controls'],'supplement');row['config_controls']={'path':name}
        for key in ('binding_controls','parameter_controls','runtime_context_controls','secret_controls','layered_config_controls','schema_default_controls','default_worker_controls'):
            if key in row:
                name=f'{index}-{key}.json';write(name,row[key],'supplement');row[key]={'path':name}
        for stream in ('stdout','stderr'):
            if row[stream]:
                name=f'{index}-{stream}.json';write(name,{'text':row[stream]},'supplement');row[stream]={'path':name}
    write('observations.json',{'commands':rows,'errors':errors},'observations')
    write('build-manifest.json',{'source_revision':revision,'source_sha256':source_sha,'source_files':source,'dirty_tree':dirty,'cargo_lock_sha256':sha(ROOT/'Cargo.lock'),
        'fresh_locked_offline_build':True,'binary_artifacts':binaries,'rustc':rustc,'python':sys.version,
        'inherited_compiler_overrides':False,'initial_tree_entries':initial_entries,'final_tree_entries':final_entries},'build_manifest')
    write('fixture-manifest.json',{'required_native_oracles':sorted(REQUIRED),'example':'tests/fixtures/config/literal-layers.json',
        'binding_oracles':sorted(BINDING_REQUIRED) if args.bindings else [],'parameter_oracles':sorted(PARAMETER_REQUIRED) if args.bindings else [],
        'runtime_context_oracles':sorted(CONTEXT_REQUIRED) if args.runtime_context else [],
        'secret_oracles':sorted(SECRET_REQUIRED) if args.secrets else [],
        'layered_config_oracles':sorted(LAYERED_REQUIRED) if args.layered_config else [],
        'schema_default_oracles':sorted(DEFAULT_REQUIRED) if args.schema_defaults else [],
        'default_worker_oracles':sorted(DEFAULT_WORKER_REQUIRED) if args.schema_defaults else [],
        'schema':'schemas/config-request.schema.json','worker_execution':'NATIVE_DEFINITION_PARAMETERS_OBSERVED' if args.bindings else 'NOT_CLAIMED_BY_CFG1_COMPONENT'},'fixture_manifest')
    write('profile-manifest.json',{'path':'profiles/candidates/builder-linux.json','sha256':sha(ROOT/'profiles/candidates/builder-linux.json'),
        'status':'CANDIDATE_UNQUALIFIED','core_limits':'query_bytes/value limits/schema_work; no physical RSS qualification'},'profile_manifest')
    if plan is not None:write('task-exit-readiness.json',plan,'supplement')
    review=ROOT/'qualification/reviews/LF-T009'/('task-exit-audit.md' if args.task_exit else 'schema-default-review.md' if args.schema_defaults else 'layered-worker-review.md' if args.layered_config else 'secret-worker-review.md' if args.secrets else 'runtime-context-review.md' if args.runtime_context else 'binding-phase-review.md' if args.bindings else 'literal-config-review.md')
    if source.get(str(review.relative_to(ROOT)))!=sha(review):raise SystemExit('Review source changed')
    (out/review.name).write_bytes(review.read_bytes());raw.append({'path':review.name,'sha256':sha(out/review.name),'size_bytes':review.stat().st_size,'role':'supplement'})
    write('receipt.json',{'task_id':'LF-T009','source_revision':revision,'source_sha256':source_sha,'executed_at':datetime.now(timezone.utc).isoformat(),
        'checks_passed':passed,'slice_complete':bool(args.task_exit and passed),'scope':'NATIVE_CFG1_TYPED_BINDINGS_SLICE_EXIT' if args.task_exit else 'EXPLICIT_SCHEMA_DEFAULT_LOWERING_COMPONENT' if args.schema_defaults else 'NATIVE_LAYERED_TASK_CONFIGURATION_COMPONENT' if args.layered_config else 'SCOPED_EPHEMERAL_SECRET_WORKER_COMPONENT' if args.secrets else 'FENCED_NATIVE_RUNTIME_CONTEXT_COMPONENT' if args.runtime_context else 'NATIVE_TYPED_BINDING_PHASE_AND_PARAMETER_COMPONENT' if args.bindings else 'NATIVE_LITERAL_CFG1_COMPONENT','evidence_level':'E2','raw_evidence':list(raw),
        'reviewer':'OpenCode implementing agent; self-review only','product_qualification':'PARTIAL_COMPONENT_ONLY',
        'limitations':['Structural schema subset; explicit defaults support safe structural JSON only, full portable constraints/numeric annotation transport remain incomplete' if args.schema_defaults else 'Structural schema subset only; JSON Schema annotations/default compilation/constraints remain incomplete',
            'Scheduled/partitioned context and registered configuration-layer selection remain incomplete' if args.layered_config else 'Scheduled/partitioned runtime context and effective layered config consumption remain incomplete',
            'Secrets: scoped UTF-8 environment candidate only; null outputs/log dropping, no observed remote account, universal erasure or full streaming redaction qualification' if args.secrets else 'Authorized secret-reference delivery remains incomplete for this component',
            'Bounded task exit only; no whole joined VT/frontend parity/reuse/secret/support/release qualification' if args.task_exit else 'No full LF-T009 exit, frontend parity, reuse/secret/support/release qualification']},'supplement')
    print(json.dumps({'receipt':str(out.relative_to(ROOT)/'receipt.json'),'checks_passed':passed,'slice_complete':bool(args.task_exit and passed)}));return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
