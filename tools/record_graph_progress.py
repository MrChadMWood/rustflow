#!/usr/bin/env python3
"""Source-bound LF-T011 graph construction progress, never a task/release exit."""
import argparse
import ast
from datetime import datetime,timezone
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from dependencies import ROOT,sha
from native_extension_fixture import WHEEL, load_native_fixture
from project import compatibility_cases, historical_case, historical_selectors, local_path
from record_gate_progress import snapshot,git
from record_slice import archive_binary,prepare_target
from input_scopes import capture as capture_scopes
from record_support import clean_git_tree, forward_fixed_test_input, git_identity, run_command, suite_passes, tool_command

WORKFLOW_REUSE_UNAVAILABLE_ORACLE = 'test_native_preparation_refusal_terminalizes_only_unstarted_source_and_preserves_use'
UNAVAILABLE_ORACLE_ERROR = 'UNAVAILABLE_REQUIRED_NATIVE_GROUP_ORACLE:'

PREPARED_NATIVE_REQUIRED_CASES = frozenset({
    'test_native_extension_runs_from_retained_bytes_without_ambient_package_then_inspects',
    'test_clean_offline_install_and_relocated_interpreter_source_ignore_ambient_hooks',
    'test_native_initialization_waits_for_permission_and_normal_exit_reclaims_backing',
    'test_denied_trust_and_owner_death_before_permission_never_map_native_image',
    'test_owner_death_after_native_load_reclaims_backing_without_fabricated_completion',
    'test_native_descriptor_exact_and_one_short_are_not_an_extra_allowance',
    'test_failed_dynamic_load_reuses_one_sealed_backing_and_refuses_replacement',
    'test_manifest_elf_runtime_table_and_v1_compatibility_controls',
    'test_required_native_semantics_preserve_matched_readers_and_refuse_crossed_stores',
    'test_native_flag_is_explicit_and_existing_hard_source_cap_still_refuses',
    'test_native_dependency_yaml_preparation_uses_the_same_native_worker',
    'test_retained_second_module_and_hashed_dependency_execute_then_passive_replay',
    'test_established_prepared_library_uses_same_native_path',
    'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package',
    'test_source_waits_for_both_native_permission_and_compile_grant',
    'test_isolated_interpreter_skips_real_startup_hooks',
})

NAMED_OUTPUT_CASES = frozenset({
    'test_named_scalar_port_binds_and_commits_selected_name_end_to_end',
    'test_named_optional_absence_blocks_selected_data_without_result_alias',
    'test_equal_values_share_result_identity_without_losing_distinct_port_provenance',
    'test_native_parent_refuses_worker_default_name_for_named_contract',
    'test_default_reference_alias_cannot_select_an_undeclared_named_port',
    'test_named_output_replay_without_source_or_python_preserves_plan_and_values',
    'test_projection_name_tampering_is_detected_during_passive_replay',
    'test_invalid_port_names_refuse_before_worker_admission',
    'test_named_file_uses_exact_selected_port',
})

NATIVE_CHECK_CASES = frozenset({
    'test_check_existing_data_independently_records_pass_fail_and_replays_same_clock',
    'test_cross_subjects_and_revised_contract_are_exact_and_missing_subjects_refuse',
    'test_author_cannot_submit_a_verdict_or_relabel_an_existing_result_as_evidence',
    'test_consistently_resealed_forged_pass_reaches_native_verdict_rederivation',
    'test_unsupported_real_managed_file_records_error_without_false_pass',
    'test_materialization_derives_exact_result_attempt_environment_and_never_publishes',
    'test_selection_cannot_hide_other_outputs_of_shared_native_execution',
    'test_external_location_and_virtual_view_remain_declarations_not_snapshots',
    'test_declared_partition_cannot_relabel_an_unpartitioned_native_execution',
    'test_passive_reader_revalidates_registered_dependency_bytes_without_mutation',
    'test_structural_schema_and_native_sealer_reject_missing_nested_and_unknown_fields',
    'test_complete_page_overhead_is_charged_beyond_individually_fitting_items',
    'test_single_inspection_and_writer_ack_obey_valid_small_response_profiles',
    'test_complete_write_reply_uses_document_bound_before_commit_and_on_rust_api_replay',
})

MAPPED_SUITES = (
    'test_mapped_execution.py', 'test_mapped_sdk.py',
    'test_output_sets.py', 'test_file_output_sets.py', 'test_named_outputs.py',
    'test_optional_outputs.py', 'test_managed_output.py',
    'test_python_workflow.py', 'test_python_file_workflow.py',
    'test_workflow_selection.py', 'test_parallel_workflow.py',
)
MAPPED_CASES = {
    'test_mapped_execution.py': frozenset({
        'test_two_hourly_workers_feed_one_day_with_actual_coordinates_and_replay',
        'test_excluded_named_pair_refuses_before_workers_and_correction_runs_in_same_workspace',
        'test_failed_hour_is_not_replaced_by_equal_result_from_other_hour',
        'test_substituted_endpoint_time_pin_refuses_before_source_intent',
        'test_populated_invocation_two_and_three_match_only_their_own_readers',
        'test_python_and_prepared_yaml_execute_same_mapping_through_thin_sdk',
    }),
    'test_mapped_sdk.py': frozenset({
        'test_owned_task_map_transport_is_exact_and_removed_after_success_or_failure',
        'test_invalid_late_entries_null_and_empty_maps_never_invoke_native',
    }),
}
MAPPED_CLASSES = {
    'test_mapped_execution.py': 'test_mapped_execution.MappedExecution',
    'test_mapped_sdk.py': 'test_mapped_sdk.MappedSdk',
}
MAPPED_PREFLIGHT = 'qualification/progress/LF-DX008/mapped-inputs-v1/executable-preflight.json'
MAPPED_NATIVE_MARKERS = (
    'genuine_mapped_inputs_bind_exact_definition_ports_commands_and_provenance',
    'terminal_transfer_moves_only_the_exact_cached_tree_and_preserves_readers',
    'mapped_complete_permit_preparation_work=',
    'mapped_passive_source_work=',
    'query_rows_adjacent_pass=',
    'inherited_completion_frames_adjacent_pass=',
)
WINDOW_SUITES = ('test_required_window_execution.py', 'test_declaration_atomicity.py',
                 'test_sdk_bundle.py', 'test_prepared_projects.py', 'test_graph_recorder.py')
WINDOW_CASES = frozenset({
    'test_actual_python_yaml_sdk_windows_and_source_free_materializations',
    'test_missing_window_member_refuses_before_workers_and_fresh_correction_replays',
    'test_populated_window_and_pre_window_invocation_three_readers_refuse_crossed_stores',
})
WINDOW_CLASS = 'test_required_window_execution.RequiredWindowExecution'
WINDOW_PREFLIGHT = 'qualification/progress/LF-DX008/required-window-inputs-v1/executable-preflight.json'
WINDOW_NATIVE_MARKERS = (
    'composed_required_windows_complete_work=',
    'distinct_sets=true shared_producers=3 members=5 transitions=200',
    'reply_bytes_one_short_refused=true warmed_real_deadline=true no_writes=true',
    'compiled_calendar_retention_counts_typed_storage_and_evicts_without_lending_authority',
    'required_window_definition_validates_named_mapped_groups_and_omission',
)
FUTURE_SUITES = ('test_future_calendars.py', 'test_posix_calendar_fixture.py')
FUTURE_CLASS = 'test_future_calendars.FutureCalendars'
FUTURE_CASES = frozenset({
    'test_registered_future_fold_gap_sparse_members_and_native_correction',
    'test_actual_future_fold_workers_persist_exact_coordinates_and_replay_without_source',
    'test_populated_time_one_and_two_readers_refuse_crossed_stores_without_mutation',
})
FUTURE_PREFLIGHT = 'qualification/progress/LF-DX008/future-calendars-v1/executable-preflight.json'
FUTURE_NATIVE_MARKERS = (
    'future_calendar_pin_cannot_lend_current_registration_to_an_original_cut',
    'portable_future_calendar_complete_work=',
    'empty_footer_keeps_legacy_identity_intervals_and_exact_charge_stream',
    'explicit_prefix_and_footer_splice_without_rewriting_history_or_accepting_a_false_boundary',
)


def mapped_commands(commands):
    """Extend the existing prerequisite campaign; never substitute a tiny suite."""
    additions = [
        [sys.executable, '-B', '-m', 'unittest', 'discover',
         '-s', 'tools/tests', '-p', name, '-v']
        for name in MAPPED_SUITES
        if not any(name in command for command in commands)
    ]
    return commands[:2] + additions + commands[2:]


def window_commands(commands):
    additions = [[sys.executable, '-B', '-m', 'unittest', 'discover',
                  '-s', 'tools/tests', '-p', name, '-v'] for name in WINDOW_SUITES
                 if not any(name in command for command in commands)]
    return commands[:2] + additions + commands[2:]


def future_commands(commands):
    additions = [[sys.executable, '-B', '-m', 'unittest', 'discover',
                  '-s', 'tools/tests', '-p', name, '-v'] for name in FUTURE_SUITES
                 if not any(name in command for command in commands)]
    return commands[:2] + additions + commands[2:]


def future_evidence_errors(rows):
    errors = []
    for name in FUTURE_SUITES:
        selected = [row for row in rows if name in row['argv']]
        if len(selected) != 1:
            errors.append('MISSING_FUTURE_AFFECTED_SUITE:' + name)
        else:
            summary = re.search(r'Ran (\d+) tests? in ', selected[0]['stderr'])
            if selected[0].get('exit_code') != 0 or summary is None or int(summary[1]) == 0:
                errors.append('INCOMPLETE_FUTURE_AFFECTED_SUITE:' + name)
    primary = [row for row in rows if FUTURE_SUITES[0] in row['argv']]
    if len(primary) == 1:
        row = primary[0]
        summary = re.search(r'Ran (\d+) tests? in ', row['stderr'])
        if summary is None or int(summary[1]) != len(FUTURE_CASES):
            errors.append('FUTURE_PRIMARY_COUNT_MISMATCH')
        observations = row.get('group_observations', {}).get('observations', [])
        expected = {FUTURE_CLASS + '.' + name for name in FUTURE_CASES}
        completed = [item.get('case') for item in observations if item.get('completed') is True]
        for name in expected:
            if completed.count(name) != 1:
                errors.append('INCOMPLETE_FUTURE_WITNESS:' + name)
        if any(not isinstance(name, str) or name not in expected for name in completed):
            errors.append('UNEXPECTED_FUTURE_COMPLETION')
        actual = FUTURE_CLASS + '.test_actual_future_fold_workers_persist_exact_coordinates_and_replay_without_source'
        sdk = [item for item in observations if item.get('case') == actual and 'sdk_response' in item]
        if (len(sdk) != 2 or {item.get('frontend') for item in sdk} != {'PYTHON', 'PREPARED_YAML'}
                or not all(valid_mapped_sdk_observation(item) for item in sdk)
                or len({item['sdk_request']['command_id'] for item in sdk}) != 2):
            errors.append('MISSING_FUTURE_ACTUAL_SDK_EXECUTION')
        if not any(item.get('case') == actual and item.get('source_free_replay') is True
                   and item.get('two_history_future_execution') is True
                   and future_coordinate_records(item.get('exact_persisted_coordinates'))
                   and future_coordinate_records(item.get('prepared_persisted_coordinates'))
                   and all(item['exact_persisted_coordinates'][name]['payload']['partition'] ==
                           item['prepared_persisted_coordinates'][name]['payload']['partition']
                           for name in ('hour_a', 'hour_b', 'day_total'))
                   for item in observations):
            errors.append('MISSING_FUTURE_PERSISTED_COORDINATES_AND_REPLAY')
    native = [row for row in rows if row['argv'][:2] == ['cargo', 'test']
              and '--workspace' in row['argv'] and '--all-targets' in row['argv']]
    if len(native) != 1:
        errors.append('MISSING_FUTURE_COMPLETE_NATIVE_SUITE')
    else:
        streams = native[0]['stdout'] + '\n' + native[0]['stderr']
        errors += ['MISSING_FUTURE_NATIVE_ORACLE:' + marker for marker in FUTURE_NATIVE_MARKERS
                   if marker not in streams]
    return errors


def future_coordinate_records(records):
    if not isinstance(records, dict) or set(records) != {'hour_a', 'hour_b', 'day_total'}:
        return False
    coordinates = {}
    for name, record in records.items():
        if not isinstance(record, dict) or not isinstance(record.get('payload'), dict):
            return False
        partition = record['payload'].get('partition')
        if (not isinstance(partition, dict) or set(partition) != {'space_revision_id', 'values'}
                or not isinstance(partition['space_revision_id'], str) or not partition['space_revision_id']
                or not isinstance(partition['values'], dict)):
            return False
        axis = 'day' if name == 'day_total' else 'hour'
        values = partition['values']
        if set(values) != {axis} or not isinstance(values[axis], dict):
            return False
        value = values[axis]
        if (set(value) != {'tag', 'decimal'} or value['tag'] != 'int'
                or not isinstance(value['decimal'], str)
                or re.fullmatch(r'0|-?[1-9][0-9]*', value['decimal']) is None):
            return False
        coordinates[name] = partition
    return (coordinates['hour_a']['space_revision_id'] == coordinates['hour_b']['space_revision_id']
            and coordinates['hour_a']['values'] != coordinates['hour_b']['values'])


def window_evidence_errors(rows):
    errors = []
    for module in WINDOW_SUITES:
        selected = [row for row in rows if module in row['argv']]
        if len(selected) != 1:
            errors.append('MISSING_WINDOW_AFFECTED_SUITE:' + module)
        else:
            summary = re.search(r'Ran (\d+) tests? in ', selected[0]['stderr'])
            if selected[0].get('exit_code') != 0 or summary is None or int(summary[1]) == 0:
                errors.append('INCOMPLETE_WINDOW_AFFECTED_SUITE:' + module)
    primary = [row for row in rows if WINDOW_SUITES[0] in row['argv']]
    if len(primary) == 1:
        row = primary[0]
        summary = re.search(r'Ran (\d+) tests? in ', row['stderr'])
        if summary is None or int(summary[1]) != len(WINDOW_CASES):
            errors.append('WINDOW_PRIMARY_COUNT_MISMATCH')
        observations = row.get('group_observations', {}).get('observations', [])
        expected = {WINDOW_CLASS + '.' + case for case in WINDOW_CASES}
        completed = [item.get('case') for item in observations if item.get('completed') is True]
        for case in sorted(expected):
            if completed.count(case) != 1:
                errors.append('INCOMPLETE_WINDOW_WITNESS:' + case)
        if any(not isinstance(case, str) or case not in expected for case in completed):
            errors.append('UNEXPECTED_WINDOW_COMPLETION')
        parity = WINDOW_CLASS + '.test_actual_python_yaml_sdk_windows_and_source_free_materializations'
        sdk = [item for item in observations if item.get('case') == parity
               and 'sdk_request' in item and 'sdk_response' in item]
        if len(sdk) != 1 or not valid_mapped_sdk_observation(sdk[0]):
            errors.append('MISSING_WINDOW_ACTUAL_SDK_EXECUTION')
        if not any(item.get('case') == parity and
                   isinstance(item.get('native_window_definitions'), list) and
                   len(item['native_window_definitions']) >= 2 for item in observations):
            errors.append('MISSING_WINDOW_PERSISTED_DEFINITIONS')
    native = [row for row in rows if row['argv'][:2] == ['cargo', 'test']
              and '--workspace' in row['argv'] and '--all-targets' in row['argv']]
    if len(native) != 1:
        errors.append('MISSING_WINDOW_COMPLETE_NATIVE_SUITE')
    else:
        streams = native[0]['stdout'] + '\n' + native[0]['stderr']
        errors += ['MISSING_WINDOW_NATIVE_ORACLE:' + marker for marker in WINDOW_NATIVE_MARKERS
                   if marker not in streams]
    return errors


def mapped_evidence_errors(rows):
    """Require each primary export, not lookalike observations in regressions."""
    errors = []
    for module in MAPPED_SUITES:
        selected = [row for row in rows if module in row['argv']]
        if len(selected) != 1:
            errors.append('MISSING_MAPPED_AFFECTED_SUITE:' + module)
        else:
            summary = re.search(r'Ran (\d+) tests? in ', selected[0]['stderr'])
            if summary is None or int(summary[1]) == 0:
                errors.append('INCOMPLETE_MAPPED_AFFECTED_SUITE:' + module)
    for module, required in MAPPED_CASES.items():
        selected = [row for row in rows if module in row['argv']]
        cases = set()
        if len(selected) == 1:
            row = selected[0]
            if row.get('exit_code') != 0:
                errors.append('MAPPED_PRIMARY_SUITE_FAILED:' + module)
            summary = re.search(r'Ran (\d+) tests? in ', row['stderr'])
            if summary is None or int(summary[1]) != len(required):
                errors.append('MAPPED_PRIMARY_COUNT_MISMATCH:' + module)
            observations = row.get('group_observations', {}).get('observations', [])
            expected_ids = {MAPPED_CLASSES[module] + '.' + name for name in required}
            completed = [item.get('case') for item in observations if item.get('completed') is True]
            for case_id in expected_ids:
                if completed.count(case_id) == 1:
                    cases.add(case_id.rsplit('.', 1)[-1])
                elif completed.count(case_id) > 1:
                    errors.append('DUPLICATE_MAPPED_COMPLETION:' + case_id)
            if any(not isinstance(case_id, str) or case_id not in expected_ids for case_id in completed):
                errors.append('UNEXPECTED_MAPPED_COMPLETION:' + module)
            if module == 'test_mapped_execution.py':
                parity = MAPPED_CLASSES[module] + '.test_python_and_prepared_yaml_execute_same_mapping_through_thin_sdk'
                sdk = [item for item in observations if item.get('case') == parity
                       and 'sdk_request' in item and 'sdk_response' in item]
                if len(sdk) != 1 or not valid_mapped_sdk_observation(sdk[0]):
                    errors.append('MISSING_MAPPED_ACTUAL_SDK_EXECUTION')
        errors += ['MISSING_MAPPED_WITNESS:' + module + ':' + name
                   for name in sorted(required - cases)]
    native = [row for row in rows
              if row['argv'][:2] == ['cargo', 'test']
              and '--workspace' in row['argv'] and '--all-targets' in row['argv']]
    if len(native) != 1:
        errors.append('MISSING_MAPPED_COMPLETE_NATIVE_SUITE')
    else:
        streams = native[0]['stdout'] + '\n' + native[0]['stderr']
        errors += ['MISSING_MAPPED_NATIVE_ORACLE:' + marker
                   for marker in MAPPED_NATIVE_MARKERS if marker not in streams]
    return errors


def valid_mapped_sdk_observation(item):
    request, response = item.get('sdk_request'), item.get('sdk_response')
    if not isinstance(request, dict) or not isinstance(response, dict):
        return False
    command_id = request.get('command_id')
    return (
        isinstance(command_id, str) and bool(command_id)
        and item.get('exit_code') == 0
        and response.get('command_id') == command_id
        and response.get('error', 'MISSING') is None
        and response.get('operation_status') == 'OK'
        and isinstance(response.get('data'), dict)
        and isinstance(response['data'].get('workflow'), dict)
        and response['data']['workflow'].get('execution') == 'SUCCEEDED'
    )


def run_mode(requested, focused, dirty):
    mode = requested or ('developer' if focused else 'integration')
    if focused and mode != 'developer':
        raise ValueError('FOCUSED_RUN_REQUIRES_DEVELOPER_MODE')
    if mode == 'qualification' and dirty:
        raise ValueError('QUALIFICATION_REQUIRES_CLEAN_GIT_SOURCE')
    return mode


def current_graph_command(command):
    """Translate the campaign's module recipes into maintained selection."""
    if command[2:7] != ['-m', 'unittest', 'discover', '-s', 'tools/tests']:
        return command
    if command[7:8] != ['-p'] or len(command) < 10 or command[-1] != '-v':
        raise ValueError('Unrecognized Python cohort: ' + repr(command))
    options = command[9:-1]
    if len(options) % 2 or any(option != '-k' for option in options[::2]):
        raise ValueError('Unrecognized Python cohort options: ' + repr(command))
    return tool_command('test-tools', '--module', command[8], *(
        arg for value in options[1::2] for arg in ('--match', value)), python=command[0])


def current_graph_oracles(root, rows, required):
    """Resolve legacy recipe labels to owned methods in the selected modules.

    A native packet cannot supply a pass for a different method or batch; nor
    can the aggregate suite's pass repair a missing targeted observation.
    """
    owners = {name: set() for name in required}
    witnessed = set()
    modules = {}
    for row in rows:
        argv = row['argv']
        if argv[2:5] != ['tools/project.py', 'test-tools', '--module']:
            continue
        filename = argv[5]
        if filename not in modules:
            module = Path(filename).stem
            source = ast.parse(local_path(root, 'tools/tests/' + filename).read_text())
            modules[filename] = set()
            for cls in (node for node in source.body if isinstance(node, ast.ClassDef)):
                for method in (node for node in cls.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))):
                    if method.name in owners:
                        case = f'{module}.{cls.name}.{method.name}'
                        owners[method.name].add(case)
                        modules[filename].add(case)
        passes = suite_passes(row, 'CURRENT_DEVELOPER_MODULE') & modules[filename]
        for key in ('group_observations', 'sdk_transport_observations'):
            for item in row.get(key, {}).get('observations', []):
                case = item.get('case', item.get('test'))
                if isinstance(case, str) and case in passes:
                    witnessed.add(case)
    replay = historical_selectors(root)
    compatibility = set(compatibility_cases(root))
    errors, separate = [], []
    for name, ids in sorted(owners.items()):
        if len(ids) > 1:
            errors.append('AMBIGUOUS_NATIVE_GROUP_ORACLE:' + name)
        elif not ids:
            prefix = (UNAVAILABLE_ORACLE_ERROR if name == WORKFLOW_REUSE_UNAVAILABLE_ORACLE
                      else 'UNRESOLVED_NATIVE_GROUP_ORACLE:')
            errors.append(prefix + name)
        else:
            case, = ids
            if case in compatibility or historical_case(case, replay):
                separate.append(case)
            elif case not in witnessed:
                errors.append('MISSING_NATIVE_GROUP_ORACLE:' + case)
    return errors, separate


def graph_input_drift(before, after, git_before, git_after, *, qualification):
    scopes = {scope: before[scope]['sha256'] != after[scope]['sha256']
              for scope in ('product', 'verification', 'control')}
    metadata = {key: git_before[key] != git_after[key] for key in git_before}
    errors = ['INPUT_SCOPE_CHANGED:' + scope for scope in ('product', 'verification') if scopes[scope]]
    if qualification:
        if scopes['control']:
            errors.append('QUALIFICATION_CONTROL_SCOPE_CHANGED')
        if any(metadata.values()):
            errors.append('QUALIFICATION_GIT_IDENTITY_CHANGED')
    return dict(scopes=scopes, git_metadata=metadata), errors


def missing_named_cases(rows):
    focused = [row for row in rows if 'test_named_outputs.py' in row['argv']]
    if len(focused) != 1:
        return sorted(NAMED_OUTPUT_CASES)
    cases = {item.get('case', '').rsplit('.', 1)[-1]
             for item in focused[0].get('group_observations', {}).get('observations', [])}
    return sorted(NAMED_OUTPUT_CASES - cases)


def completeness_errors(rows):
    errors = []
    for row in rows:
        if any(marker in row['stderr'] for marker in ('skipped=', 'expected failures=', 'unexpected successes=')):
            errors.append('INCOMPLETE_SUITE')
        if row['argv'][:2] == ['cargo', 'test']:
            summaries = re.findall(r'test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;', row['stdout'])
            if (not summaries or not sum(int(counts[0]) for counts in summaries)
                or any(any(int(counts[index]) for index in (1, 2, 4)) for counts in summaries)):
                errors.append('INCOMPLETE_RUST_SUITE')
    return errors


def required_binary_errors(required, artifacts):
    archived = {item['name'] for item in artifacts}
    return ['MISSING_REQUIRED_BINARY:' + name for name in sorted(set(required) - archived)]


def attach_observations(path, row, key, errors):
    """Keep failed command streams and malformed export bytes in a failed packet."""
    raw = b''
    try:
        raw = path.read_bytes()
        observations = json.loads(raw.decode('utf-8'))
        if isinstance(observations, list):
            observations = {'observations': observations}
        if (not isinstance(observations, dict)
            or not isinstance(observations.get('observations'), list)
            or any(not isinstance(item, dict) for item in observations['observations'])):
            raise ValueError('INVALID_OBSERVATION_SHAPE')
    except (OSError, ValueError) as failure:
        errors.append('INVALID_OBSERVATION_EXPORT:' + path.name)
        row.setdefault('invalid_observation_exports', []).append(dict(
            path=path.name, error_type=type(failure).__name__, message=str(failure), raw_hex=raw.hex()))
        return
    row[key] = observations


def suite_timeout(text):
    try:seconds=int(text)
    except (TypeError,ValueError):raise argparse.ArgumentTypeError('Select 1..3600 aggregate verification seconds') from None
    if not 1 <= seconds <= 3600:raise argparse.ArgumentTypeError('Select 1..3600 aggregate verification seconds')
    return seconds


def unix_socket_path_errors(root):
    """Preflight the pathname used by the existing Linux worker-secret fixture.

    A long qualification checkout can otherwise fail only after earlier cohorts
    have run. Count encoded bytes, including the kernel's trailing NUL, rather
    than characters. This is pathname admission, not a socket/runtime test.
    """
    address = Path(root).resolve() / 'target' / 'source-cli-xxxxxxxx' / 'credential.sock'
    if len(os.fsencode(address)) >= 108:
        return [f'UNIX_SOCKET_PATH_TOO_LONG: {address}; use a shorter qualification root']
    return []


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',required=True);parser.add_argument('--focused',action='store_true');parser.add_argument('--input-scopes',action='store_true');parser.add_argument('--run-mode',choices=('developer','integration','qualification'));parser.add_argument('--inventory');parser.add_argument('--developer-suite-timeout',type=suite_timeout,default=1200);mode=parser.add_mutually_exclusive_group();mode.add_argument('--provenance',action='store_true');mode.add_argument('--diagnostics',action='store_true');mode.add_argument('--cycles',action='store_true');mode.add_argument('--contracts',action='store_true');mode.add_argument('--sequences',action='store_true');mode.add_argument('--optional-outputs',action='store_true');mode.add_argument('--named-outputs',action='store_true');mode.add_argument('--sdk-bundle',action='store_true');mode.add_argument('--output-sets',action='store_true')
    parser.add_argument('--plan', action='store_true', help='print the selected commands without executing or writing evidence')
    parser.add_argument('--historical-replay', action='store_true',
                        help='explicitly permit archive-dependent component recipes; use the original cut for full replay')
    mode.add_argument('--credential-contracts',action='store_true')
    mode.add_argument('--native-checks',action='store_true')
    mode.add_argument('--mixed-declarations', action='store_true')
    mode.add_argument('--view-declarations', action='store_true')
    mode.add_argument('--registered-targets', action='store_true')
    mode.add_argument('--time-axes', action='store_true')
    mode.add_argument('--time-invocation', action='store_true')
    mode.add_argument('--typed-membership', action='store_true')
    mode.add_argument('--accepted-coverage', action='store_true')
    mode.add_argument('--time-windows', action='store_true')
    mode.add_argument('--mapped-inputs', action='store_true')
    mode.add_argument('--required-windows', action='store_true')
    mode.add_argument('--future-calendars', action='store_true')
    mode.add_argument('--publication',action='store_true')
    mode.add_argument('--parallel-execution', action='store_true')
    mode.add_argument('--asset-authoring', action='store_true')
    mode.add_argument('--partition-invocation', action='store_true')
    mode.add_argument('--partition-mapping', action='store_true')
    mode.add_argument('--dependency-inspection', action='store_true')
    mode.add_argument('--observed-impact', action='store_true')
    mode.add_argument('--workflow-selection', action='store_true')
    mode.add_argument('--selection-correction', action='store_true')
    mode.add_argument('--workflow-reuse', action='store_true')
    mode.add_argument('--graph-assets', action='store_true')
    mode.add_argument('--builder-recovery', action='store_true')
    mode.add_argument('--graph-multi-assets', action='store_true')
    mode.add_argument('--virtual-resolution', action='store_true')
    mode.add_argument('--alias-declaration', action='store_true')
    mode.add_argument('--sdk-asset-client', action='store_true')
    mode.add_argument('--command-result-contract', action='store_true')
    mode.add_argument('--external-declaration', action='store_true')
    mode.add_argument('--sdk-external-client', action='store_true')
    mode.add_argument('--task-failure-diagnostics', action='store_true')
    mode.add_argument('--ordinary-external-operations', action='store_true')
    mode.add_argument('--provider-frontend-mechanism', action='store_true')
    mode.add_argument('--verification-cost', action='store_true')
    mode.add_argument('--authoring-budget', action='store_true')
    mode.add_argument('--candidate-overflow', action='store_true')
    mode.add_argument('--candidate-slot', action='store_true')
    mode.add_argument('--construction-members', action='store_true')
    mode.add_argument('--store-phases', action='store_true')
    mode.add_argument('--typed-frontier', action='store_true')
    mode.add_argument('--prepared-native', action='store_true')
    mode.add_argument('--frontier-scaling', action='store_true')
    mode.add_argument('--algorithm-tradeoffs', action='store_true')
    parser.add_argument('--dispatch-references', action='store_true')
    parser.add_argument('--finalization-summary', action='store_true')
    parser.add_argument('--rf-a02-closure', action='store_true')
    parser.add_argument('--g1-recovery', action='store_true')
    args=parser.parse_args()
    if args.future_calendars:args.required_windows=True
    if args.required_windows:args.mapped_inputs=True
    if args.mapped_inputs:args.time_windows=True
    if args.time_windows:args.accepted_coverage=True
    if args.accepted_coverage:args.typed_membership=True
    if args.typed_membership:args.time_invocation=True
    if args.time_invocation:args.time_axes=True
    if args.time_axes:args.registered_targets=True
    if args.registered_targets:args.view_declarations=True
    if args.view_declarations:args.mixed_declarations=True
    if not args.historical_replay:
        archived_modes = ('mixed_declarations', 'ordinary_external_operations', 'provider_frontend_mechanism',
                          'construction_members', 'prepared_native', 'frontier_scaling',
                          'algorithm_tradeoffs', 'rf_a02_closure')
        archived = [arg for arg in archived_modes if getattr(args, arg)]
        if archived:
            parser.error('Archive-dependent graph recipe; use the original cut or explicitly request --historical-replay')
        args.input_scopes = True
        if args.inventory is None:
            parser.error('Current graph recipes require an explicit prepared --inventory')
    elif args.inventory is None:
        args.inventory = 'qualification/candidates/sdk-bundle/workspace-inventory-v1.json'
    if args.mixed_declarations and not args.input_scopes:
        raise SystemExit('Mixed declaration evidence requires versioned input scopes')
    if args.rf_a02_closure:
        if not args.typed_frontier:
            raise SystemExit('RF-A02 closure evidence extends --typed-frontier')
        args.finalization_summary = True
    if args.dispatch_references and not args.typed_frontier:
        raise SystemExit('Dispatch-reference evidence extends --typed-frontier')
    if args.finalization_summary and not args.typed_frontier:
        raise SystemExit('Finalization-summary evidence extends --typed-frontier')
    if (args.ordinary_external_operations or args.provider_frontend_mechanism or args.verification_cost or args.authoring_budget or args.candidate_overflow or args.candidate_slot or args.construction_members or args.store_phases or args.typed_frontier or args.prepared_native or args.frontier_scaling or args.algorithm_tradeoffs) and not args.input_scopes:
        raise SystemExit('Conformance evidence requires existing versioned input scopes')
    if args.sdk_external_client:
        args.external_declaration = True
    if args.external_declaration:
        args.sdk_asset_client = True
    if args.sdk_asset_client:
        args.alias_declaration = True
    if args.alias_declaration:
        args.virtual_resolution = True
    if args.virtual_resolution:
        args.graph_multi_assets = True
    if args.graph_multi_assets:
        args.builder_recovery = True
    if args.builder_recovery:
        args.graph_assets = True
    if args.graph_assets:
        args.workflow_reuse = True
    if args.workflow_reuse:
        args.selection_correction = True
    if args.selection_correction:
        args.workflow_selection = True
    if args.workflow_selection:
        args.observed_impact = True
    if args.observed_impact:
        args.dependency_inspection = True
    if args.dependency_inspection:
        args.partition_mapping = True
    if args.partition_mapping:
        args.partition_invocation = True
    if args.partition_invocation:
        args.asset_authoring = True
    if args.publication:
        args.native_checks = True
    if args.g1_recovery:
        args.credential_contracts = True
    out=local_path(ROOT,args.out)
    if out.exists() or not out.is_relative_to(ROOT/'qualification/progress/LF-T011'):raise SystemExit('Select new LF-T011 progress path')
    initial_status=git('status','--porcelain','--untracked-files=all')
    selected_mode=run_mode(args.run_mode,args.focused,initial_status)
    if selected_mode == 'qualification' and not clean_git_tree(ROOT):
        parser.error('QUALIFICATION_REQUIRES_CLEAN_GIT_SOURCE')
    if args.historical_replay and selected_mode == 'qualification':
        parser.error('Historical qualification must use the recorded source cut and exact prerequisites')
    args.focused=selected_mode=='developer'
    source_snapshot=(lambda:capture_scopes(ROOT)) if args.input_scopes else snapshot
    pattern='test_authoring_provenance.py' if args.provenance else 'test_task_groups.py'
    if args.diagnostics:pattern='test_authoring_diagnostics.py'
    if args.cycles:pattern='test_graph_diagnostics.py'
    if args.contracts:pattern='test_contract_reporting.py'
    if args.sequences:pattern='test_control_sequences.py'
    if args.optional_outputs:pattern='test_optional_outputs.py'
    if args.named_outputs:pattern='test_named_outputs.py'
    if args.sdk_bundle:pattern='test_sdk_handle.py'
    if args.output_sets:pattern='test_output_sets.py'
    if args.credential_contracts:pattern='test_secret_worker.py'
    if args.native_checks:pattern='test_native_checks.py'
    if args.publication:pattern='test_publication_journey.py'
    if args.parallel_execution:pattern='test_parallel_workflow.py'
    if args.asset_authoring:pattern='test_asset_authoring.py'
    if args.partition_invocation:pattern='test_partition_execution.py'
    if args.command_result_contract:pattern='test_command_result_contract.py'
    if args.task_failure_diagnostics:pattern='test_task_failure_diagnostics.py'
    if args.ordinary_external_operations:pattern='test_ordinary_external_operations.py'
    if args.provider_frontend_mechanism:pattern='test_provider_frontend_mechanism.py'
    if args.verification_cost:pattern='test_python_workflow.py'
    if args.authoring_budget:pattern='test_authoring_budget.py'
    if args.candidate_overflow:pattern='test_builder_candidate_preflight.py'
    if args.candidate_slot:pattern='test_candidate_slot.py'
    if args.construction_members:pattern='test_construction_members.py'
    if args.store_phases:pattern='test_initialization_seal_phases.py'
    if args.typed_frontier:pattern='test_workflow_reuse.py'
    if args.prepared_native:pattern='test_prepared_native.py'
    if args.frontier_scaling:pattern='test_workflow_selection.py'
    if args.algorithm_tradeoffs:pattern='test_publication_journey.py'
    commands=[[sys.executable,'-B','tools/dependencies.py','check',args.inventory,'--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',pattern,'-v']]
    if args.algorithm_tradeoffs:
        commands[-1][-1:-1]=['-k','test_multisubject_write_skew_membership_removal_and_release_groups']
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_asset_registry.py','-k','mapping','-v'],
                     [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_partition_execution.py','-k','test_observed_impact_joins_registered_relations','-v'],
                     [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_storage_format_layers.py','-v'],
                     ['cargo','test','-p','flow-model','-p','flow-core','-p','flow-store','--all-targets','--locked','--offline'],
                     ['cargo','fmt','--all','--','--check'],
                     ['cargo','clippy','-p','flow-model','-p','flow-core','-p','flow-store','--all-targets','--locked','--offline','--','-D','warnings'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'format','--check','qualification/progress/LF-DX012/algorithm-tradeoffs-v1/measure.py',
                      'qualification/progress/LF-DX012/algorithm-tradeoffs-v1/verify.py'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'check','qualification/progress/LF-DX012/algorithm-tradeoffs-v1/measure.py',
                      'qualification/progress/LF-DX012/algorithm-tradeoffs-v1/verify.py']]
    if args.frontier_scaling:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_parallel_workflow.py','test_source_cli.py')]
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_workflow_reuse.py',
                      '-k','test_initial_reuse_and_changed_input','-k','test_present_null_empty_and_all_sibling','-v'],
                     ['cargo','test','-p','flow-model','--all-targets','--locked','--offline'],
                     ['cargo','fmt','--all','--','--check'],
                     ['cargo','clippy','-p','flow-model','--all-targets','--locked','--offline','--','-D','warnings'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'format','--check','qualification/progress/LF-T014/frontier-scaling-v1/measure.py',
                      'qualification/progress/LF-T014/frontier-scaling-v3/measure.py','qualification/progress/LF-T014/frontier-scaling-v3/analyze.py'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'check','qualification/progress/LF-T014/frontier-scaling-v1/measure.py',
                      'qualification/progress/LF-T014/frontier-scaling-v3/measure.py','qualification/progress/LF-T014/frontier-scaling-v3/analyze.py']]
    if args.prepared_native:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_prepared_projects.py','test_sdk_bundle.py','test_sdk_transport.py','test_sdk_handle.py',
                                  'test_environment_store.py','test_source_cli.py','test_store_cli.py','test_source_capture.py',
                                  'test_import_contracts.py','test_storage_format_layers.py','test_storage_populated_history.py',
                                  'test_python_workflow.py','test_python_file_workflow.py','test_frontend_plan_parity.py')]
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_gate.py',
                      '-k','interpreter','-k','native_permit','-v'],
                     [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_trusted_builder.py',
                      '-k','identical_interpreter','-k','source_waits_for_both','-k','task_context_rejects_stale',
                      '-k','task_context_rechecks_code_bytes','-k','decorated_worker_owner_death',
                      '-k','decorated_worker_rechecks_sdk_environment','-v'],
                     ['cargo','test','--workspace','--all-targets','--locked','--offline'],
                     ['cargo','fmt','--all','--','--check'],
                     ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'format','--check','python/flow_sdk','python/rustflow_worker/values.py',
                      'tools/tests/test_prepared_native.py','tools/native_extension_fixture.py','tools/tests/test_prepared_projects.py'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'check','python/flow_sdk','python/rustflow_worker/values.py',
                      'tools/tests/test_prepared_native.py','tools/native_extension_fixture.py','tools/tests/test_prepared_projects.py'],
                     [str(ROOT/'.venv-quality/bin/mypy'),'--config-file','mypy.ini']]
    if args.typed_frontier:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_source_cli.py','test_workflow_selection.py','test_parallel_workflow.py',
                                  'test_frontend_plan_parity.py','test_python_workflow.py','test_python_file_workflow.py',
                                  'test_output_sets.py','test_optional_outputs.py','test_credential_driver_workflow.py')]
        commands += [['cargo','test','--workspace','--all-targets','--locked','--offline'],
                     ['cargo','fmt','--all','--','--check'],
                      ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings']]
    if args.dispatch_references:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_runtime_context_worker.py','test_parameter_worker.py','test_layered_config_worker.py')]
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_python_context.py',
                      '-k','test_typed_context_is_injected_after_permission_with_native_attempt_identity',
                      '-k','test_native_context_binding_cannot_be_forged_by_custom_construction',
                      '-k','test_two_task_workflow_context_shares_run_and_keeps_distinct_attempts','-v']]
    if args.rf_a02_closure:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_partition_execution.py','test_named_outputs.py')]
        commands += [[str(ROOT/'.venv-quality/bin/ruff'), 'format', '--check', 'tools/tests/test_workflow_selection.py',
                      'qualification/progress/LF-T011/rf-a02-capacity-v1/measure.py', 'qualification/progress/LF-T011/rf-a02-capacity-v2/measure.py'],
                     [str(ROOT/'.venv-quality/bin/ruff'), 'check', 'tools/tests/test_workflow_selection.py',
                      'qualification/progress/LF-T011/rf-a02-capacity-v1/measure.py', 'qualification/progress/LF-T011/rf-a02-capacity-v2/measure.py']]
    if args.store_phases:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_store_cli.py','test_source_capture.py','test_managed_blob.py','test_managed_output.py',
                                  'test_file_output_sets.py','test_python_file_workflow.py','test_trusted_python_results.py',
                                  'test_source_cli.py','test_asset_registry.py','test_construction_members.py')]
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_trusted_builder.py',
                      '-k','group','-k','scalar_wal_write_denial','-k','stale_owner','-k','source_waits_for_both','-v'],
                     [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_publication_journey.py',
                      '-k','direct_rust_stale_owner','-k','transaction_fault','-v'],
                     ['cargo','test','--workspace','--all-targets','--locked','--offline'],
                     ['cargo','fmt','--all','--','--check'],
                     ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'format','--check','tools/tests/test_initialization_seal_phases.py'],
                     [str(ROOT/'.venv-quality/bin/ruff'),'check','tools/tests/test_initialization_seal_phases.py']]
    if args.construction_members:
        # Actual construction-reader/configuration/birth/replay consumers and
        # required-contract import/compatibility gates, not the feature ancestry.
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_candidate_slot.py', 'test_trusted_builder.py', 'test_layered_config_worker.py',
                                  'test_builder_rejection_recovery.py', 'test_source_cli.py', 'test_prepared_projects.py',
                                  'test_workflow_selection.py', 'test_workflow_reuse.py', 'test_asset_registry.py',
                                  'test_asset_authoring.py', 'test_graph_assets.py', 'test_graph_multi_assets.py',
                                  'test_credential_driver_workflow.py', 'test_provider_frontend_mechanism.py',
                                  'test_ordinary_external_operations.py', 'test_frontend_plan_parity.py',
                                  'test_storage_format_layers.py', 'test_storage_populated_history.py',
                                  'test_import_contracts.py', 'test_identity_cli.py', 'test_store_cli.py', 'test_sdk_transport.py')]
        commands += [['cargo', 'test', '--workspace', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check', 'tools/tests/test_construction_members.py', 'tools/tests/test_candidate_slot.py'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check', 'tools/tests/test_construction_members.py', 'tools/tests/test_candidate_slot.py']]
    if args.candidate_overflow or args.candidate_slot:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_builder_rejection_recovery.py', 'test_source_cli.py', 'test_prepared_projects.py',
                                  'test_sdk_transport.py', 'test_authoring_diagnostics.py', 'test_authoring_provenance.py')]
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_python_context.py',
                      '-k', 'builder_sdk', '-k', 'valid_bundle_withheld', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_trusted_builder.py',
                      '-k', 'source_waits_for_both', '-k', 'partial_frame_budget', '-k', 'unsupported_total_budget',
                      '-k', 'source_cannot_claim_success_by_exiting', '-k', 'deadline_and_output_limits',
                      '-k', 'forged_other_attempt_on_real_control', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_gate.py',
                      '-k', 'interpreter', '-k', 'native_permit_rechecks_actual_owner_generation', '-v'],
                     ['cargo', 'test', '-p', 'flow-runtime', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check', 'python/rustflow_worker/builder.py',
                      'tools/tests/test_builder_candidate_preflight.py', 'tools/tests/test_builder_rejection_recovery.py'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check', 'python/rustflow_worker/builder.py',
                      'tools/tests/test_builder_candidate_preflight.py', 'tools/tests/test_builder_rejection_recovery.py'],
                     [str(ROOT / '.venv-quality/bin/mypy'), '--config-file', 'mypy.ini']]
        if args.candidate_slot:
            commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                         for name in ('test_builder_candidate_preflight.py', 'test_sdk_handle.py',
                                      'test_secret_worker.py', 'test_trusted_python_results.py')]
            commands += [[str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check', 'python/rustflow_worker/sdk_handle.py', 'tools/tests/test_candidate_slot.py'],
                         [str(ROOT / '.venv-quality/bin/ruff'), 'check', 'python/rustflow_worker/sdk_handle.py', 'tools/tests/test_candidate_slot.py']]
    if args.authoring_budget:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_declaration_atomicity.py', 'test_authoring_provenance.py',
                                  'test_authoring_diagnostics.py', 'test_prepared_projects.py',
                                  'test_sdk_transport.py', 'test_sdk_handle.py', 'test_source_cli.py')]
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_trusted_builder.py',
                      '-k', 'source_waits_for_both', '-k', 'partial_frame_budget', '-k', 'unsupported_total_budget',
                      '-k', 'unreviewed_interpreter', '-k', 'stale_owner', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_python_context.py',
                      '-k', 'builder_sdk', '-k', 'valid_bundle_withheld', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_task_groups.py',
                      '-k', 'groups_reuse_short_names', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_asset_authoring.py',
                      '-k', 'terminal_only_prepared_import_discovers_shared_diamond', '-k', 'native_yaml_preparation_runs_the_same_asset_chain', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_graph_assets.py',
                      '-k', 'prepared_python_and_yaml_graph_assets_share', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_gate.py',
                      '-k', 'interpreter', '-k', 'native_permit_rechecks_actual_owner_generation', '-v'],
                     ['cargo', 'test', '-p', 'flow-runtime', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check', 'python/flow_sdk/authoring.py',
                      'python/flow_sdk/_locations.py', 'python/rustflow_worker/builder.py', 'tools/tests/test_authoring_budget.py'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check', 'python/flow_sdk/authoring.py',
                      'python/flow_sdk/_locations.py', 'python/rustflow_worker/builder.py', 'tools/tests/test_authoring_budget.py'],
                     [str(ROOT / '.venv-quality/bin/mypy'), '--config-file', 'mypy.ini']]
    if args.verification_cost:
        # Only native image/builder/worker and its prepared/sealed SDK consumers
        # changed. Select actual permission/substitution controls without the
        # accumulated feature suites or the whole trusted-builder campaign.
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_source_cli.py', 'test_python_file_workflow.py', 'test_prepared_projects.py',
                                  'test_sdk_handle.py', 'test_sdk_bundle.py', 'test_sdk_transport.py')]
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_trusted_builder.py',
                      '-k', 'interpreter', '-k', 'stale_owner', '-k', 'rechecks_code_bytes',
                      '-k', 'owner_death_before_permission', '-k', 'rechecks_sdk_environment', '-v'],
                     [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_gate.py',
                      '-k', 'interpreter', '-k', 'native_permit_rechecks_actual_owner_generation', '-v'],
                     ['cargo', 'test', '-p', 'flow-runtime', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings']]
    if args.provider_frontend_mechanism:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_provider_architecture.py', 'test_credential_driver_workflow.py',
                                  'test_graph_assets.py', 'test_prepared_projects.py',
                                  'test_sdk_transport.py', 'test_frontend_cli.py')]
        commands += [[str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check',
                      'tests/fixtures/authoring/provider_graph_parity.py', 'tools/tests/test_provider_frontend_mechanism.py'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check',
                      'tests/fixtures/authoring/provider_graph_parity.py', 'tools/tests/test_provider_frontend_mechanism.py']]
    if args.ordinary_external_operations:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_provider_architecture.py', 'test_source_cli.py', 'test_trusted_python_results.py',
                                  'test_secret_worker.py', 'test_prepared_projects.py', 'test_sdk_transport.py',
                                  'test_checkpoint_snapshot.py')]
        commands += [[str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check',
                      'tests/fixtures/authoring/ordinary_external_operations.py', 'tools/tests/test_ordinary_external_operations.py'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check',
                      'tests/fixtures/authoring/ordinary_external_operations.py', 'tools/tests/test_ordinary_external_operations.py']]
    if args.task_failure_diagnostics:
        # Actual dependencies: worker completion grammar/privacy, SOURCE replay,
        # prepared and sealed SDK execution, output families, semantic readers
        # and importer provenance. Do not inherit unrelated feature campaigns.
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_frontend_plan_parity.py', 'test_source_cli.py', 'test_python_workflow.py', 'test_python_file_workflow.py',
                                  'test_secret_worker.py', 'test_trusted_python_results.py', 'test_prepared_projects.py',
                                  'test_sdk_transport.py', 'test_external_declaration.py', 'test_storage_format_layers.py',
                                  'test_storage_populated_history.py', 'test_import_contracts.py', 'test_identity_cli.py',
                                  'test_output_sets.py', 'test_file_output_sets.py', 'test_optional_outputs.py',
                                  'test_credential_driver_workflow.py', 'test_asset_authoring.py', 'test_frontend_cli.py')]
        commands += [['cargo', 'test', '--workspace', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check'],
                     [str(ROOT / '.venv-quality/bin/mypy'), '--config-file', 'mypy.ini']]
    if args.command_result_contract:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_source_cli.py', 'test_sdk_asset_client.py', 'test_builder_rejection_recovery.py',
                                  'test_frontend_cli.py', 'test_authoring_diagnostics.py', 'test_history_cli.py', 'test_store_cli.py')]
        commands += [[str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check', 'tools/tests/test_command_result_contract.py'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check', 'tools/tests/test_command_result_contract.py']]
    if args.asset_authoring:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_asset_registry.py', 'test_import_contracts.py', 'test_identity_cli.py',
                                  'test_declaration_atomicity.py', 'test_prepared_projects.py', 'test_source_cli.py',
                                  'test_frontend_cli.py', 'test_frontend_io.py', 'test_frontend_loss.py',
                                  'test_runtime_context_worker.py', 'test_trusted_python_results.py',
                                  'test_secret_worker.py', 'test_selected_provider_dependencies.py', 'test_sdk_handle.py',
                                  'test_file_output_sets.py', 'test_parallel_workflow.py')]
        commands += [['cargo', 'test', '--workspace', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check'],
                     [str(ROOT / '.venv-quality/bin/mypy'), '--config-file', 'mypy.ini']]
    if args.partition_invocation:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_asset_authoring.py', '-v']]
    if args.dependency_inspection:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_python_file_workflow.py', 'test_credential_driver_workflow.py', 'test_publication_journey.py')]
    if args.workflow_selection:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_workflow_selection.py', '-v']]
    if args.selection_correction:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                      for name in ('test_startup.py','test_history_cli.py','test_store_cli.py')]
    if args.workflow_reuse:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_workflow_reuse.py','test_storage_populated_history.py','test_sdk_transport.py')]
    if args.graph_assets:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_graph_assets.py','test_control_sequences.py','test_task_groups.py','test_graph_diagnostics.py','test_authoring_provenance.py')]
    if args.builder_recovery:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_builder_rejection_recovery.py','test_authoring_diagnostics.py','test_trusted_builder.py','test_source_capture.py')]
    if args.graph_multi_assets:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_graph_multi_assets.py', '-v']]
    if args.virtual_resolution:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_virtual_resolution.py', '-v']]
    if args.alias_declaration:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_alias_declaration.py', '-v']]
    if args.sdk_asset_client:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_sdk_asset_client.py', '-v']]
    if args.external_declaration:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_external_declaration.py', 'test_command_result_contract.py')]
    if args.sdk_external_client:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_sdk_external_client.py', '-v']]
    if args.parallel_execution:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_runtime_context_worker.py', 'test_python_workflow.py',
                                  'test_trusted_python_results.py', 'test_secret_worker.py',
                                  'test_source_cli.py', 'test_declaration_atomicity.py',
                                  'test_file_output_sets.py', 'test_selected_provider_dependencies.py',
                                  'test_candidate_store_transitions.py')]
        commands += [['cargo', 'test', '--workspace', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check'],
                     [str(ROOT / '.venv-quality/bin/mypy'), '--config-file', 'mypy.ini']]
    if args.native_checks:
        commands += [['cargo','build','--release','--locked','--offline','-p','flow-cli','--bin','flow']]
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_asset_registry.py','test_import_contracts.py','test_identity_cli.py',
                                  'test_store_cli.py','test_storage_format_layers.py','test_storage_populated_history.py')]
        commands += [['cargo','test','--workspace','--all-targets','--locked','--offline'],
                     ['cargo','fmt','--all','--','--check'],
                     ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings']]
    if args.publication:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_native_checks.py','test_publication_records.py','test_checkpoint_snapshot.py',
                                  'test_source_cli.py','test_selected_provider_dependencies.py')]
    if args.sdk_bundle:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_sdk_bundle.py','-v'],
                     [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_sdk_transport.py','-v'],
                     ['cargo','test','--locked','--offline','-p','flow-model','--test','sdk_bundle'],
                     ['cargo','test','--locked','--offline','-p','flow-runtime','--test','sdk_bundle']]
    if args.output_sets:commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',pattern,'-v'] for pattern in ('test_file_output_sets.py','test_candidate_store_transitions.py')]+[['cargo','test','--locked','--offline','-p','flow-model']]
    if args.credential_contracts:
        commands += [['cargo','test','--locked','--offline','-p','flow-model'],['cargo','test','--locked','--offline','-p','flow-runtime'],
            *[[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v'] for name in
               ('test_http_version_driver.py','test_credential_driver_workflow.py','test_candidate_store_transitions.py')]]
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_trusted_python_results.py', 'test_declaration_atomicity.py',
                                  'test_binder_cleanup.py', 'test_storage_format_layers.py',
                                   'test_managed_blob.py', 'test_selected_provider_dependencies.py', 'test_sdk_handle.py')]
        commands += [['cargo', 'test', '--locked', '--offline', '-p', 'flow-store', '--lib']]
        if args.focused:commands += [['cargo','fmt','--all','--','--check'],['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings']]
    if args.input_scopes:
        commands += [[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p',name,'-v']
                     for name in ('test_input_scopes.py','test_graph_recorder.py','test_project.py','test_dataops_registry.py')]
    if not args.focused:commands += [['cargo','fmt','--all','--','--check'],['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],['cargo','test','--workspace','--locked','--offline'],[sys.executable,'-B','tools/project.py','test-tools'],[sys.executable,'-B','tools/project.py','check-contracts']]
    if args.g1_recovery:
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                     for name in ('test_prepared_projects.py', 'test_storage_populated_history.py',
                                  'test_sdk_handle.py', 'test_sdk_bundle.py', 'test_sdk_transport.py',
                                  'test_optional_outputs.py', 'test_import_contracts.py',
                                  'test_provider_architecture.py')]
        commands += [[str(ROOT / '.venv-quality/bin/ruff'), '--version'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'format', '--check'],
                     [str(ROOT / '.venv-quality/bin/ruff'), 'check'],
                     [str(ROOT / '.venv-quality/bin/mypy'), '--version'],
                     [str(ROOT / '.venv-quality/bin/mypy'), '--config-file', 'mypy.ini']]
    if args.mixed_declarations:
        commands = [commands[0]]
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v'] for name in (
            'test_mixed_declarations.py', 'test_asset_authoring.py', 'test_asset_registry.py', 'test_native_checks.py',
            'test_graph_assets.py', 'test_graph_multi_assets.py', 'test_graph_entry_controls.py',
            'test_external_declaration.py', 'test_alias_declaration.py', 'test_virtual_resolution.py',
            'test_sdk_asset_client.py', 'test_sdk_external_client.py', 'test_sdk_handle.py', 'test_sdk_transport.py',
            'test_workflow_reuse.py', 'test_source_cli.py', 'test_partition_execution.py',
            'test_import_contracts.py', 'test_identity_cli.py', 'test_frontend_cli.py', 'test_frontend_io.py',
            'test_frontend_loss.py', 'test_storage_format_layers.py', 'test_storage_populated_history.py', 'test_store_cli.py',
            'test_input_scopes.py', 'test_graph_recorder.py', 'test_project.py', 'test_dataops_registry.py')]
        commands += [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', 'test_publication_journey.py', '-k', name, '-v'] for name in (
            'test_routine_code_update_checks_rejection_acceptance_and_source_free_replay',
            'test_stale_parent_weaker_candidate_policy_and_missing_native_source_proof_refuse')]
        commands += [['cargo', 'test', '--workspace', '--all-targets', '--locked', '--offline'],
                     ['cargo', 'test', '--workspace', '--doc', '--locked', '--offline'],
                     ['cargo', 'fmt', '--all', '--', '--check'],
                     ['cargo', 'clippy', '--workspace', '--all-targets', '--locked', '--offline', '--', '-D', 'warnings'],
                     [str(ROOT/'.venv-quality/bin/ruff'), 'format', '--check'],
                     [str(ROOT/'.venv-quality/bin/ruff'), 'check'],
                     [str(ROOT/'.venv-quality/bin/mypy'), '--config-file', 'mypy.ini']]
        if args.view_declarations:
            commands.insert(2,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_view_declarations.py','-v'])
        if args.registered_targets:
            commands.insert(2,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_registered_targets.py','-v'])
            commands.insert(3,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_authoring_provenance.py','-v'])
            # Keep complete native suites while retaining their measured proof /
            # composition work observations, rather than filtering to one test.
            for command in commands:
                if command[:2] == ['cargo', 'test'] and '--all-targets' in command:
                    command += ['--', '--nocapture']
        if args.time_axes:
            commands.insert(2,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_time_axes.py','-v'])
        if args.time_invocation:
            commands.insert(2,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_time_invocation.py','-v'])
        if args.typed_membership:
            commands.insert(2,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_partition_membership.py','-v'])
        if args.accepted_coverage:
            commands.insert(2,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_partition_completeness.py','-v'])
            # Partition publication changes the writer prerequisite, so run the
            # complete publication journey and its record/recovery dependencies.
            commands = [command for command in commands if 'test_publication_journey.py' not in command]
            commands[3:3] = [[sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tools/tests', '-p', name, '-v']
                             for name in ('test_publication_journey.py', 'test_publication_records.py', 'test_checkpoint_snapshot.py')]
        if args.time_windows:
            commands.insert(2,[sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_time_windows.py','-v'])
        if args.mapped_inputs:
            commands = mapped_commands(commands)
        if args.required_windows:
            commands = window_commands(commands)
        if args.future_calendars:
            commands = future_commands(commands)
    if not args.historical_replay:
        # The retired dataops register was archive-specific, not a current
        # structural or native check. Do not silently substitute another suite.
        commands = [current_graph_command(command) for command in commands
                    if 'test_dataops_registry.py' not in command]
    if args.plan:
        print(json.dumps(dict(scope='GRAPH_COMMAND_PLAN_ONLY', run_mode=selected_mode,
                              historical_replay=args.historical_replay, commands=commands,
                              unavailable_required_oracles=[WORKFLOW_REUSE_UNAVAILABLE_ORACLE]
                              if args.workflow_reuse and not args.historical_replay else [],
                              product_qualification='NOT_RUN'), indent=2))
        return 0
    native_inputs = ()
    if args.prepared_native:
        try:
            native_inputs, _ = load_native_fixture(os.environ)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
    identity=git_identity(ROOT);source=source_snapshot()
    revision=identity['revision'];index=identity['index_sha256']
    inventory = Path(args.inventory)
    inventory = inventory if inventory.is_absolute() else ROOT / inventory
    inventory_sha256 = sha(inventory)
    socket_errors = unix_socket_path_errors(ROOT)
    if socket_errors:
        raise SystemExit('\n'.join(socket_errors))
    prepare_target(ROOT);rows=[];errors=[];artifacts=[]
    if args.ordinary_external_operations or args.provider_frontend_mechanism:
        baseline = json.loads((ROOT/'qualification/progress/LF-T011/task-failure-and-frontend-parity-development-v1/source-manifest.json').read_text())
        if source['product'] != baseline['product']:
            errors.append('CONFORMANCE_PRODUCT_CHANGED_FROM_ACCEPTED_BASELINE')
    with tempfile.TemporaryDirectory(prefix='graph-progress-',dir=ROOT/'target') as temporary:
        temporary=Path(temporary);build_root=ROOT/'target' if selected_mode=='developer' else temporary/'build';env=dict(PATH=os.environ['PATH'],HOME=os.environ['HOME'],CARGO_HOME=str(ROOT/'.cargo-home'),CARGO_TARGET_DIR=str(build_root),CARGO_INCREMENTAL='1' if selected_mode=='developer' else '0',TMPDIR=str(temporary))
        forward_fixed_test_input(env)
        native_env = {}
        if native_inputs:
            fixture_dir = temporary / 'native-fixture'
            fixture_dir.mkdir(mode=0o700)
            for item, name in zip(native_inputs, (WHEEL, 'provenance.json'), strict=True):
                path = fixture_dir / name
                with path.open('xb') as stream:
                    stream.write(item.data)
                native_env[item.variable] = str(path)
        # Ignored owned scratch retains completed evidence if an outer process
        # kills this recorder. It must not recursively enter the source closure.
        (temporary/'initial-source-manifest.json').write_text(json.dumps(source,indent=2)+'\n')
        (temporary/'run.json').write_text(json.dumps(dict(source_revision=revision,index_sha256=index,
            initial_source_status=initial_status,commands=commands,arguments=vars(args)),indent=2)+'\n')
        for command in commands:
            packet=temporary/f'{len(rows)}-groups.json'
            transport_packet=temporary/f'{len(rows)}-sdk-transport.json'
            started=time.monotonic()
            def command_environment():
                evidence_variable='RUSTFLOW_PROVENANCE_EVIDENCE' if args.provenance else 'RUSTFLOW_GROUP_EVIDENCE'
                if args.diagnostics:evidence_variable='RUSTFLOW_AUTHORING_DIAGNOSTIC_EVIDENCE'
                if args.cycles:evidence_variable='RUSTFLOW_GRAPH_DIAGNOSTIC_EVIDENCE'
                if args.contracts:evidence_variable='RUSTFLOW_CONTRACT_REPORT_EVIDENCE'
                if args.sequences:evidence_variable='RUSTFLOW_SEQUENCE_EVIDENCE'
                if args.optional_outputs:evidence_variable='RUSTFLOW_OPTIONAL_OUTPUT_EVIDENCE'
                if args.named_outputs:evidence_variable='RUSTFLOW_NAMED_OUTPUT_EVIDENCE'
                if args.sdk_bundle:evidence_variable='RUSTFLOW_SDK_BUNDLE_EVIDENCE'
                if args.output_sets:evidence_variable='RUSTFLOW_OUTPUT_SET_EVIDENCE'
                if args.credential_contracts:evidence_variable='RUSTFLOW_SECRET_EVIDENCE'
                run_env=dict(env,**{evidence_variable:str(packet)})
                if 'test_file_output_sets.py' in command:run_env['RUSTFLOW_FILE_OUTPUT_SET_EVIDENCE']=str(packet)
                if 'test_candidate_store_transitions.py' in command:run_env['RUSTFLOW_STORE_TRANSITION_EVIDENCE']=str(packet)
                if 'test_http_version_driver.py' in command:run_env['RUSTFLOW_HTTP_DRIVER_EVIDENCE']=str(packet)
                if 'test_credential_driver_workflow.py' in command:run_env['RUSTFLOW_CREDENTIAL_DRIVER_EVIDENCE']=str(packet)
                if 'test_prepared_projects.py' in command:run_env['RUSTFLOW_PREPARED_PROJECT_EVIDENCE']=str(packet)
                if 'test_required_window_execution.py' in command:run_env['RUSTFLOW_REQUIRED_WINDOW_EVIDENCE']=str(packet)
                if 'test_future_calendars.py' in command:run_env['RUSTFLOW_FUTURE_CALENDAR_EVIDENCE']=str(packet)
                if 'test_prepared_native.py' in command:
                    run_env.update(native_env, RUSTFLOW_PREPARED_NATIVE_EVIDENCE=str(packet))
                if 'test_environment_store.py' in command:run_env['RUSTFLOW_ENVIRONMENT_EVIDENCE']=str(packet)
                if 'test_storage_populated_history.py' in command:run_env['RUSTFLOW_POPULATED_STORAGE_EVIDENCE']=str(packet)
                if 'test_asset_registry.py' in command:run_env['RUSTFLOW_ASSET_EVIDENCE']=str(packet)
                if 'test_native_checks.py' in command:run_env['RUSTFLOW_NATIVE_CHECK_EVIDENCE']=str(packet)
                if 'test_publication_journey.py' in command:run_env['RUSTFLOW_PUBLICATION_EVIDENCE']=str(packet)
                if 'test_selected_provider_dependencies.py' in command:run_env['RUSTFLOW_SELECTED_DEPENDENCY_EVIDENCE']=str(packet)
                if 'test_sdk_handle.py' in command:run_env['RUSTFLOW_SDK_BUNDLE_EVIDENCE']=str(packet)
                if 'test_sdk_bundle.py' in command:run_env['RUSTFLOW_SDK_BUNDLE_EVIDENCE']=str(packet)
                if 'test_gate.py' in command:run_env['RUSTFLOW_GATE_EVIDENCE']=str(packet)
                if 'test_authoring_budget.py' in command:run_env['RUSTFLOW_AUTHORING_BUDGET_EVIDENCE']=str(packet)
                if 'test_candidate_slot.py' in command:run_env['RUSTFLOW_CANDIDATE_SLOT_EVIDENCE']=str(packet)
                if 'test_construction_members.py' in command:run_env['RUSTFLOW_CONSTRUCTION_MEMBERS_EVIDENCE']=str(packet)
                if 'test_layered_config_worker.py' in command:run_env['RUSTFLOW_LAYERED_CONFIG_EVIDENCE']=str(packet)
                if 'test_store_cli.py' in command:run_env['RUSTFLOW_TEST_EVIDENCE']=str(packet)
                if 'test_initialization_seal_phases.py' in command:run_env['RUSTFLOW_INITIALIZATION_SEAL_EVIDENCE']=str(packet)
                if 'test_source_capture.py' in command:run_env['RUSTFLOW_SOURCE_EVIDENCE']=str(packet)
                if 'test_managed_blob.py' in command:run_env['RUSTFLOW_ARTIFACT_EVIDENCE']=str(packet)
                if 'test_managed_output.py' in command:run_env['RUSTFLOW_OUTPUT_EVIDENCE']=str(packet)
                if 'test_python_context.py' in command:run_env['RUSTFLOW_CONTEXT_EVIDENCE']=str(packet)
                if 'test_source_cli.py' in command:run_env['RUSTFLOW_SOURCE_COMMAND_EVIDENCE']=str(packet)
                if 'test_parallel_workflow.py' in command:run_env['RUSTFLOW_PARALLEL_EVIDENCE']=str(packet)
                if 'test_asset_authoring.py' in command:run_env['RUSTFLOW_ASSET_AUTHORING_EVIDENCE']=str(packet)
                if 'test_mixed_declarations.py' in command:run_env['RUSTFLOW_MIXED_DECLARATION_EVIDENCE']=str(packet)
                if 'test_view_declarations.py' in command:run_env['RUSTFLOW_VIEW_DECLARATION_EVIDENCE']=str(packet)
                if 'test_registered_targets.py' in command:run_env['RUSTFLOW_REGISTERED_TARGET_EVIDENCE']=str(packet)
                if 'test_time_axes.py' in command:run_env['RUSTFLOW_TIME_AXIS_EVIDENCE']=str(packet)
                if 'test_time_invocation.py' in command:run_env['RUSTFLOW_TIME_INVOCATION_EVIDENCE']=str(packet)
                if 'test_partition_membership.py' in command:run_env['RUSTFLOW_MEMBERSHIP_EVIDENCE']=str(packet)
                if 'test_partition_completeness.py' in command:run_env['RUSTFLOW_COMPLETENESS_EVIDENCE']=str(packet)
                if 'test_time_windows.py' in command:run_env['RUSTFLOW_TIME_WINDOW_EVIDENCE']=str(packet)
                if 'test_mapped_execution.py' in command:run_env['RUSTFLOW_ASSET_AUTHORING_EVIDENCE']=str(packet)
                if 'test_mapped_sdk.py' in command:run_env['RUSTFLOW_MAPPED_SDK_EVIDENCE']=str(packet)
                if 'test_output_sets.py' in command:run_env['RUSTFLOW_OUTPUT_SET_EVIDENCE']=str(packet)
                if 'test_graph_entry_controls.py' in command:run_env['RUSTFLOW_GRAPH_ENTRY_EVIDENCE']=str(packet)
                if args.mixed_declarations and command[:2]==['cargo','test']:run_env['RUST_TEST_NOCAPTURE']='1'
                if 'test_partition_execution.py' in command:run_env['RUSTFLOW_PARTITION_EVIDENCE']=str(packet)
                if 'test_frontend_cli.py' in command:run_env['RUSTFLOW_FRONTEND_EVIDENCE']=str(packet)
                if 'test_frontend_io.py' in command:run_env['RUSTFLOW_FRONTEND_IO_EVIDENCE']=str(packet)
                if 'test_frontend_loss.py' in command:run_env['RUSTFLOW_FRONTEND_LOSS_EVIDENCE']=str(packet)
                if 'test_runtime_context_worker.py' in command:run_env['RUSTFLOW_RUNTIME_CONTEXT_EVIDENCE']=str(packet)
                if 'test_parameter_worker.py' in command:run_env['RUSTFLOW_PARAMETER_EVIDENCE']=str(packet)
                if 'test_python_workflow.py' in command:run_env['RUSTFLOW_WORKFLOW_EVIDENCE']=str(packet)
                if 'test_named_outputs.py' in command:run_env['RUSTFLOW_NAMED_OUTPUT_EVIDENCE']=str(packet)
                if 'test_python_file_workflow.py' in command:run_env['RUSTFLOW_FILE_DATA_EVIDENCE']=str(packet)
                if 'test_workflow_selection.py' in command:run_env['RUSTFLOW_WORKFLOW_SELECTION_EVIDENCE']=str(packet)
                if 'test_workflow_reuse.py' in command:run_env['RUSTFLOW_WORKFLOW_REUSE_EVIDENCE']=str(packet)
                if 'test_graph_assets.py' in command:run_env['RUSTFLOW_GRAPH_ASSET_EVIDENCE']=str(packet)
                if 'test_control_sequences.py' in command:run_env['RUSTFLOW_SEQUENCE_EVIDENCE']=str(packet)
                if 'test_graph_diagnostics.py' in command:run_env['RUSTFLOW_GRAPH_DIAGNOSTIC_EVIDENCE']=str(packet)
                if 'test_authoring_provenance.py' in command:run_env['RUSTFLOW_PROVENANCE_EVIDENCE']=str(packet)
                if 'test_builder_rejection_recovery.py' in command:run_env['RUSTFLOW_BUILDER_REJECTION_EVIDENCE']=str(packet)
                if 'test_authoring_diagnostics.py' in command:run_env['RUSTFLOW_AUTHORING_DIAGNOSTIC_EVIDENCE']=str(packet)
                if 'test_trusted_builder.py' in command:run_env['RUSTFLOW_BUILDER_EVIDENCE']=str(packet)
                if 'test_graph_multi_assets.py' in command:run_env['RUSTFLOW_GRAPH_MULTI_ASSET_EVIDENCE']=str(packet)
                if 'test_virtual_resolution.py' in command:run_env['RUSTFLOW_VIRTUAL_RESOLUTION_EVIDENCE']=str(packet)
                if 'test_alias_declaration.py' in command:run_env['RUSTFLOW_ALIAS_DECLARATION_EVIDENCE']=str(packet)
                if 'test_sdk_asset_client.py' in command:run_env['RUSTFLOW_SDK_ASSET_CLIENT_EVIDENCE']=str(packet)
                if 'test_command_result_contract.py' in command:run_env['RUSTFLOW_COMMAND_RESULT_EVIDENCE']=str(packet)
                if 'test_external_declaration.py' in command:run_env['RUSTFLOW_EXTERNAL_DECLARATION_EVIDENCE']=str(packet)
                if 'test_sdk_external_client.py' in command:run_env['RUSTFLOW_SDK_EXTERNAL_CLIENT_EVIDENCE']=str(packet)
                if 'test_task_failure_diagnostics.py' in command:run_env['RUSTFLOW_TASK_FAILURE_EVIDENCE']=str(packet)
                if 'test_frontend_plan_parity.py' in command:run_env['RUSTFLOW_FRONTEND_PLAN_PARITY_EVIDENCE']=str(packet)
                if 'test_ordinary_external_operations.py' in command:run_env['RUSTFLOW_ORDINARY_EXTERNAL_EVIDENCE']=str(packet)
                if 'test_provider_frontend_mechanism.py' in command:run_env['RUSTFLOW_PROVIDER_FRONTEND_MECHANISM_EVIDENCE']=str(packet)
                if 'test_secret_worker.py' in command:run_env['RUSTFLOW_SECRET_EVIDENCE']=str(packet)
                if 'test_trusted_python_results.py' in command:run_env['RUSTFLOW_SECRET_EVIDENCE']=str(packet)
                if 'test_sdk_transport.py' in command:run_env['RUSTFLOW_SDK_TRANSPORT_EVIDENCE']=str(transport_packet)
                if args.sdk_bundle:run_env['RUSTFLOW_SDK_TRANSPORT_EVIDENCE']=str(transport_packet)
                return run_env
            command_timeout = args.developer_suite_timeout if command[-1]=='test-tools' or (args.mixed_declarations and command[0]=='cargo') or any(name in command for name in ('test_publication_journey.py','test_trusted_builder.py')) else 180
            row=run_command(command,cwd=ROOT,env=command_environment(),timeout=command_timeout,retain_timeout=True)
            if packet.exists():
                attach_observations(packet,row,'group_observations',errors)
            if transport_packet.exists():attach_observations(transport_packet,row,'sdk_transport_observations',errors)
            row['elapsed_seconds']=time.monotonic()-started
            (temporary/f'{len(rows):02d}-completed-command.json').write_text(json.dumps(row,indent=2)+'\n')
            rows.append(row);print(json.dumps(dict(argv=command,exit_code=row['exit_code'])),flush=True)
        artifact_paths=[('flow',build_root/'debug/flow'),('trusted_builder',build_root/'debug/examples/trusted_builder'),('execution_policy',build_root/'debug/examples/execution_policy'),('flow-release',build_root/'release/flow')]
        if args.task_failure_diagnostics:
            artifact_paths = [('flow', build_root/'debug/flow'), ('flow-release', build_root/'release/flow'),
                              ('trusted_builder', build_root/'debug/examples/trusted_builder'),
                              ('execution_policy', build_root/'debug/examples/execution_policy'),
                              ('gated_command', build_root/'debug/examples/gated_command'),
                              ('task_context', build_root/'debug/examples/task_context'),
                              ('python_workflow', build_root/'debug/examples/python_workflow'),
                              ('alias_prefix', build_root/'debug/examples/alias_prefix')]
        if args.ordinary_external_operations or args.provider_frontend_mechanism:
            artifact_paths = [('flow', build_root/'debug/flow'), ('flow-release', build_root/'release/flow'),
                              ('trusted_builder', build_root/'debug/examples/trusted_builder'),
                              ('execution_policy', build_root/'debug/examples/execution_policy'),
                              ('gated_command', build_root/'debug/examples/gated_command'),
                              ('task_context', build_root/'debug/examples/task_context')]
        if args.sdk_bundle:
            artifact_paths.append(('sdk_bundle_probe',build_root/'debug/examples/sdk_bundle'))
        if args.verification_cost or args.authoring_budget or args.candidate_overflow or args.candidate_slot:
            artifact_paths = [('flow', build_root/'debug/flow'), ('flow-release', build_root/'release/flow'),
                              ('trusted_builder', build_root/'debug/examples/trusted_builder'),
                              ('gated_command', build_root/'debug/examples/gated_command'),
                              ('python_bootstrap', build_root/'debug/examples/python_bootstrap'),
                              ('task_context', build_root/'debug/examples/task_context'),
                              ('python_workflow', build_root/'debug/examples/python_workflow'),
                              ('sdk_bundle_probe', build_root/'debug/examples/sdk_bundle')]
            if args.authoring_budget or args.candidate_overflow or args.candidate_slot:
                artifact_paths = [(name, path) for name, path in artifact_paths if name != 'python_workflow']
                artifact_paths += [('execution_policy', build_root/'debug/examples/execution_policy'),
                                   ('source_capture', build_root/'debug/examples/source_capture')]
                if args.candidate_overflow:
                    artifact_paths = [(name, path) for name, path in artifact_paths if name != 'sdk_bundle_probe']
        if args.construction_members:
            artifact_paths = [('flow',build_root/'debug/flow'),('flow-release',build_root/'release/flow'),
                              ('trusted_builder',build_root/'debug/examples/trusted_builder'),
                              ('gated_command',build_root/'debug/examples/gated_command'),
                              ('python_bootstrap',build_root/'debug/examples/python_bootstrap'),
                              ('task_context',build_root/'debug/examples/task_context'),
                              ('sibling_workers',build_root/'debug/examples/sibling_workers'),
                              ('execution_policy',build_root/'debug/examples/execution_policy'),
                              ('source_capture',build_root/'debug/examples/source_capture'),
                              ('asset_materialization_api',build_root/'debug/examples/asset_materialization_api'),
                              ('partition_admission_api-release',build_root/'release/examples/partition_admission_api'),
                              ('qualification',build_root/'debug/examples/qualification'),
                              ('unreviewed-flow',ROOT/'target/unverified-sqlite/debug/flow'),
                              ('unreviewed-qualification',ROOT/'target/unverified-sqlite/debug/examples/qualification')]
        if args.store_phases:
            artifact_paths=[('flow',build_root/'debug/flow'),('flow-release',build_root/'release/flow'),
                            ('qualification',build_root/'debug/examples/qualification'),
                            ('source_capture',build_root/'debug/examples/source_capture'),('plan_context',build_root/'debug/examples/plan_context'),
                            ('managed_blob',build_root/'debug/examples/managed_blob'),('managed_output',build_root/'debug/examples/managed_output'),
                            ('trusted_builder',build_root/'debug/examples/trusted_builder'),('task_context',build_root/'debug/examples/task_context'),
                            ('execution_policy',build_root/'debug/examples/execution_policy'),('python_workflow',build_root/'debug/examples/python_workflow'),
                            ('publication_api',build_root/'debug/examples/publication_api'),
                            ('asset_materialization_api',build_root/'debug/examples/asset_materialization_api'),
                            ('unreviewed-flow',ROOT/'target/unverified-sqlite/debug/flow'),
                            ('unreviewed-qualification',ROOT/'target/unverified-sqlite/debug/examples/qualification')]
        if args.typed_frontier or args.frontier_scaling:
            artifact_paths=[('flow',build_root/'debug/flow'),('flow-release',build_root/'release/flow'),
                            ('trusted_builder',build_root/'debug/examples/trusted_builder'),
                            ('task_context',build_root/'debug/examples/task_context'),
                            ('execution_policy',build_root/'debug/examples/execution_policy'),
                            ('source_capture',build_root/'debug/examples/source_capture'),
                            ('gated_command',build_root/'debug/examples/gated_command'),
                            ('python_workflow',build_root/'debug/examples/python_workflow'),
                             ('partition_admission_api-release',build_root/'release/examples/partition_admission_api')]
        if args.prepared_native:
            artifact_paths=[('flow',build_root/'debug/flow'),('flow-release',build_root/'release/flow'),
                            ('trusted_builder',build_root/'debug/examples/trusted_builder'),('task_context',build_root/'debug/examples/task_context'),
                            ('execution_policy',build_root/'debug/examples/execution_policy'),('gated_command',build_root/'debug/examples/gated_command'),
                            ('python_bootstrap',build_root/'debug/examples/python_bootstrap'),('python_workflow',build_root/'debug/examples/python_workflow'),
                            ('sdk_bundle',build_root/'debug/examples/sdk_bundle'),('source_capture',build_root/'debug/examples/source_capture'),
                            ('plan_context',build_root/'debug/examples/plan_context'),('environment_registry',build_root/'debug/examples/environment_registry'),
                            ('qualification',build_root/'debug/examples/qualification'),('unreviewed-flow',ROOT/'target/unverified-sqlite/debug/flow'),
                            ('unreviewed-qualification',ROOT/'target/unverified-sqlite/debug/examples/qualification')]
        if args.rf_a02_closure:
            artifact_paths += [('python_workflow-release',build_root/'release/examples/python_workflow'),
                               ('task_context-release',build_root/'release/examples/task_context')]
        if args.frontier_scaling:
            artifact_paths.append(('python_workflow-release',build_root/'release/examples/python_workflow'))
        if args.algorithm_tradeoffs:
            artifact_paths=[('flow',build_root/'debug/flow'),('flow-release',build_root/'release/flow'),
                            ('publication_api',build_root/'debug/examples/publication_api'),
                            ('asset_materialization_api',build_root/'debug/examples/asset_materialization_api'),
                            ('qualification',build_root/'debug/examples/qualification'),
                            ('partition_admission_api-release',build_root/'release/examples/partition_admission_api'),
                            ('python_workflow-release',build_root/'release/examples/python_workflow'),
                            ('task_context-release',build_root/'release/examples/task_context'),
                            ('algorithm-oracles-release',build_root/'release/examples/algorithm_oracles')]
        if args.native_checks:
            artifact_paths.append(('asset_materialization_api',build_root/'debug/examples/asset_materialization_api'))
        if args.publication or args.dependency_inspection:
            artifact_paths.append(('publication_api',build_root/'debug/examples/publication_api'))
        if args.parallel_execution or args.asset_authoring:
            artifact_paths += [('task_context', build_root/'debug/examples/task_context'),
                               ('python_workflow', build_root/'debug/examples/python_workflow'),
                               ('python_workflow-release', build_root/'release/examples/python_workflow')]
        if args.partition_invocation:
            artifact_paths += [('partition_admission_api', build_root/'release/examples/partition_admission_api'),
                                ('task_context-release', build_root/'release/examples/task_context')]
        if args.alias_declaration:
            artifact_paths.append(('alias_prefix', build_root/'debug/examples/alias_prefix'))
        if args.mixed_declarations:
            preflight_name='qualification/progress/LF-DX007/view-declarations-v1/executable-preflight.json' if args.view_declarations else 'qualification/progress/LF-DX007/mixed-declarations-v1/executable-preflight-v2.json'
            if args.registered_targets:preflight_name='qualification/progress/LF-DX007/registered-targets-v1/executable-preflight.json'
            if args.time_axes:preflight_name='qualification/progress/LF-DX008/time-axes-v1/executable-preflight.json'
            if args.time_invocation:preflight_name='qualification/progress/LF-DX008/time-invocation-v1/executable-preflight.json'
            if args.typed_membership:preflight_name='qualification/progress/LF-DX008/membership-v1/executable-preflight.json'
            if args.accepted_coverage:preflight_name='qualification/progress/LF-DX008/completeness-v1/executable-preflight.json'
            preflight_names = [preflight_name]
            if args.mapped_inputs:preflight_names.append(MAPPED_PREFLIGHT)
            if args.required_windows:preflight_names.append(WINDOW_PREFLIGHT)
            if args.future_calendars:preflight_names.append(FUTURE_PREFLIGHT)
            artifact_paths = []
            for selected_preflight in preflight_names:
                preflight=json.loads((ROOT/selected_preflight).read_text())
                if selected_preflight == MAPPED_PREFLIGHT and preflight.get('base_preflight') != preflight_name:
                    errors.append('MAPPED_PREFLIGHT_BASE_MISMATCH')
                if selected_preflight == WINDOW_PREFLIGHT and preflight.get('base_preflight') != preflight_name:
                    errors.append('WINDOW_PREFLIGHT_BASE_MISMATCH')
                if selected_preflight == FUTURE_PREFLIGHT and preflight.get('base_preflight') != preflight_name:
                    errors.append('FUTURE_PREFLIGHT_BASE_MISMATCH')
                artifact_paths += [(item['name'], ROOT/item['path'] if item['path'].startswith('target/unverified-sqlite/')
                                   else build_root/Path(item['path']).relative_to('target')) for item in preflight['current']]
                for item in preflight['historical']:
                    if sha(ROOT/item['path'])!=item['sha256'] or (ROOT/item['path']).stat().st_size!=item['size_bytes']:
                        errors.append('HISTORICAL_PREFLIGHT_MISMATCH:'+item['name'])
                    artifacts.append(item)
        required_artifacts = {name for name, _ in artifact_paths} if args.mixed_declarations or args.task_failure_diagnostics or args.ordinary_external_operations or args.provider_frontend_mechanism or args.verification_cost or args.authoring_budget or args.candidate_overflow or args.candidate_slot or args.construction_members or args.store_phases or args.typed_frontier or args.prepared_native or args.frontier_scaling or args.algorithm_tradeoffs else set()
        for name,path in artifact_paths:
            if path.is_file():
                try:
                    artifacts.append(dict(name=name, **archive_binary(path, name)))
                except (OSError, ValueError) as failure:
                    # An evidence-path refusal must not erase the completed
                    # command streams or turn an incomplete packet into PASS.
                    errors.append('BINARY_ARCHIVE_FAILED:' + name + ':' + str(failure))
        if args.construction_members:
            previous=json.loads((ROOT/'qualification/progress/LF-T011/candidate-output-slot-development-v1/receipt.json').read_text())
            prior=next(entry for entry in previous['binaries'] if entry['name']=='flow-release')
            artifacts.append(dict(prior,name='previous-flow-release'))
            required_artifacts.add('previous-flow-release')
        if args.prepared_native:
            previous=json.loads((ROOT/'qualification/progress/LF-T011/rf-a02-final-v2/receipt.json').read_text())
            prior=next(item for item in previous['binaries'] if item['name']=='flow-release')
            artifacts.append(dict(prior,name='previous-flow-release'))
            required_artifacts.add('previous-flow-release')
        errors += required_binary_errors(required_artifacts, artifacts)
        final_identity = git_identity(ROOT)
        try:
            final_source = source_snapshot()
        except (OSError, ValueError) as failure:
            # Explicit inputs can also be in the checkout's source inventory.
            if not native_inputs:
                raise
            final_source = None
            errors.append('FINAL_SOURCE_SNAPSHOT_FAILED:' + str(failure))
        if not inventory.is_file() or sha(inventory)!=inventory_sha256:errors.append('INVENTORY_INPUT_CHANGED')
        source_drift = None
        if args.input_scopes and final_source is not None:
            source_drift, drift_errors = graph_input_drift(source, final_source, identity, final_identity,
                                                          qualification=selected_mode=='qualification')
            errors.extend(drift_errors)
        elif not args.input_scopes:
            if final_source!=source or final_identity['revision']!=revision:errors.append('SOURCE_CHANGED')
            if final_identity['index_sha256']!=index:errors.append('INDEX_CHANGED')
        final_status=git('status','--porcelain','--untracked-files=all')
        if selected_mode=='qualification' and not clean_git_tree(ROOT):
            errors.append('SOURCE_NOT_CLEAN_AT_EXIT')
        toolchain=subprocess.check_output(['rustc','--version','--verbose'],env=env,text=True)
        required={'test_groups_reuse_short_names_as_distinct_visible_native_tasks_without_bodies','test_cross_group_control_edge_does_not_create_an_input_value','test_grouped_tasks_run_in_native_workers_then_replay_without_source_or_python','test_grouped_file_data_retains_native_managed_contract_and_full_paths'}
        if args.algorithm_tradeoffs:
            required={'test_multisubject_write_skew_membership_removal_and_release_groups',
                      'test_passive_sparse_mapping_preview_pins_registered_revisions_without_execution',
                      'test_mapping_response_cap_is_independent_of_internal_partition_record_size',
                      'test_registered_partition_mapping_validates_membership_and_pins_old_revision',
                      'test_registered_mapping_preview_replays_without_source_and_refuses_caller_edge_override',
                      'test_observed_impact_joins_registered_relations_without_erasing_consumption'}
        if args.frontier_scaling:
            required={'test_native_failure_propagates_against_lexical_order_without_admitting_blocked_tasks',
                      'test_selected_failure_blocks_only_selected_descendants_and_requires_siblings',
                      'test_task_only_target_executes_control_without_inventing_an_output',
                      'test_explicit_optional_output_absence_fails_the_goal_but_not_the_task_contract',
                      'test_repeated_inputs_charge_nonmatching_sibling_visits_and_keep_all_outputs',
                      'test_absent_target_plan_and_run_preimages_match_the_populated_predecessor',
                      'test_initial_reuse_and_changed_input_match_full_recomputation_without_fake_completions',
                      'test_present_null_empty_and_all_sibling_outputs_are_reused_together'}
        if args.prepared_native:
            required = set(PREPARED_NATIVE_REQUIRED_CASES)
        if args.verification_cost:
            required = {'test_identical_interpreter_bytes_under_an_unqualified_prefix_reject',
                        'test_task_context_rejects_stale_owner_and_unreviewed_interpreter',
                        'test_task_context_rechecks_code_bytes_even_after_successful_construction',
                        'test_scalar_stale_owner_cannot_commit_output',
                        'test_decorated_worker_owner_death_before_permission_never_imports_source',
                        'test_decorated_worker_rechecks_sdk_environment_before_typed_permission',
                        'test_provider_worker_rejects_changed_delivered_bytes_before_execution_or_proposal',
                        'test_wrong_mutable_or_extra_handles_refuse_with_observed_descriptor_cleanup',
                        'test_native_permit_rechecks_actual_owner_generation_before_release',
                        'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package'}
        if args.authoring_budget:
            required = {'test_native_selected_budget_precedes_mutation_then_source_free_replay',
                        'test_native_successful_calls_across_discarded_drafts_share_budget',
                        'test_native_graph_admission_refuses_trusted_bypass_of_sdk_budget',
                        'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package',
                        'test_source_waits_for_both_native_permission_and_compile_grant',
                        'test_native_builder_partial_frame_budget_prevents_source_import',
                        'test_builder_sdk_valid_bundle_then_build_evaluates_the_same_verified_package',
                        'test_builder_sdk_malformed_budget_refuses_before_project_evaluation',
                        'test_groups_reuse_short_names_as_distinct_visible_native_tasks_without_bodies',
                        'test_terminal_only_prepared_import_discovers_shared_diamond_closure_once',
                        'test_native_yaml_preparation_runs_the_same_asset_chain_after_inputs_are_removed',
                        'test_prepared_python_and_yaml_graph_assets_share_the_same_native_graph',
                        'test_native_permit_rechecks_actual_owner_generation_before_release'}
        if args.candidate_overflow:
            required = {'test_inline_only_frame_overflow_recovers_compile_and_replays_refusal',
                        'test_partial_candidate_frame_is_not_a_qualified_capacity_refusal',
                        'test_forged_capacity_rejection_cannot_bypass_native_subject_binding',
                        'test_inline_only_string_overflow_recovers_compile_and_replays_refusal',
                        'test_candidate_overflow_with_nonzero_exit_keeps_source_unfinished',
                        'test_missing_log_eof_keeps_builder_rejection_and_next_request_fenced',
                        'test_unclassified_python_exception_keeps_its_side_effect_and_recovery_fence',
                        'test_builder_sdk_valid_bundle_then_build_evaluates_the_same_verified_package',
                        'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package'}
        if args.candidate_slot:
            required = {'test_twelve_task_complete_candidate_reaches_native',
                        'test_builder_sdk_malformed_candidate_budget_refuses_before_descriptor',
                        'test_builder_sdk_withheld_candidate_slot_times_out_before_project',
                        'test_six_task_inline_compile_and_source_free_replay_still_commit',
                        'test_seven_task_candidate_commits_after_member_compaction',
                        'test_eight_task_candidate_commits_after_member_compaction',
                        'test_dense_inline_output_commits_after_member_compaction',
                        'test_sixteen_task_complete_candidate_reaches_native',
                        'test_hundred_task_complete_candidate_reaches_native',
                        'test_prepared_bulk_candidate_preserves_source_archive_slot_order',
                        'test_bulk_candidate_cycle_is_a_native_definition_rejection',
                        'test_payload_subject_binding_precedes_invalid_slot_description',
                        'test_changed_payload_digest_cannot_reach_native_definition',
                        'test_unsealed_completed_slot_is_not_a_candidate',
                        'test_completed_slot_size_must_match_bound_description',
                        'test_slot_seal_failure_cannot_become_authoring_refusal',
                        'test_slot_write_failure_cannot_become_authoring_refusal',
                        'test_native_bulk_read_ignores_sender_shared_file_offset',
                        'test_bulk_payload_nonzero_exit_is_not_terminal_recovery',
                        'test_bulk_payload_overflow_retains_known_refusal_recovery',
                        'test_inline_only_frame_overflow_recovers_compile_and_replays_refusal',
                        'test_wrong_mutable_or_extra_handles_refuse_with_observed_descriptor_cleanup',
                        'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package'}
        if args.construction_members:
            required = {'test_eight_task_compile_now_commits_and_replays_without_source',
                        'test_twelve_task_bulk_compile_now_commits_and_replays_without_source',
                        'test_sixteen_task_bulk_compile_now_commits_and_replays_without_source',
                        'test_dense_output_compile_commits_with_compact_member_copies',
                        'test_current_projection_only_corruption_is_native_refusal',
                        'test_required_contract_preserves_matched_readers_and_refuses_crossed_stores',
                        'test_before_group_commit_never_publishes_partial_definition_map_pair',
                        'test_grouped_outcome_lost_reply_replays_without_original_source',
                        'test_repeated_group_commit_is_idempotent_and_changed_outcome_rejects'}
        if args.store_phases:
            required={'test_format_file_sync_error_after_sql_commit_has_no_ack_and_recovers',
                      'test_format_directory_sync_error_after_rename_has_no_ack_and_recovers',
                      'test_post_install_wal_denial_retains_distinct_orphans_and_runtime_reservation',
                      'test_owner_death_after_install_recovers_without_duplicate_payload_or_fact',
                      'test_metadata_commit_cannot_precede_byte_installation','test_lost_commit_ack_returns_original_receipt',
                      'test_file_sync_syscall_error_cannot_commit_output','test_post_install_directory_sync_syscall_error_cannot_commit_output',
                      'test_equal_object_stage_unlink_error_preserves_original_result',
                      'test_private_cleanup_attempts_later_stages_after_first_stage_failure',
                      'test_publication_transaction_fault_rolls_back_records_head_and_receipt',
                      'test_direct_rust_stale_owner_collision_and_commit_ack_recovery',
                      'test_grouped_outcome_lost_reply_replays_without_original_source'}
        if args.typed_frontier:
            required={'test_initial_reuse_and_changed_input_match_full_recomputation_without_fake_completions',
                      'test_present_null_empty_and_all_sibling_outputs_are_reused_together',
                      'test_combined_coordinate_selection_history_remains_usable',
                       'test_native_failure_propagates_against_lexical_order_without_admitting_blocked_tasks',
                       'test_failed_control_parent_never_admits_consumer_and_replays_without_execution',
                       'test_joined_task_asset_python_yaml_plans_checks_failures_and_inspection_agree'}
        if args.dispatch_references:
            required |= {'test_shared_run_context_refs_keep_distinct_attempts_across_data_edge',
                         'test_ordinary_parameter_binding_reaches_fresh_worker_from_definition',
                         'test_layered_configuration_terminal_replay_needs_no_source',
                         'test_two_task_workflow_context_shares_run_and_keeps_distinct_attempts',
                         'test_nonempty_malformed_result_reference_reaches_store_grammar_before_admission'}
        if args.finalization_summary:
            required |= {'test_premature_finish_cannot_accept_an_unexecuted_workflow',
                         'test_task_only_target_executes_control_without_inventing_an_output',
                         'test_explicit_optional_output_absence_fails_the_goal_but_not_the_task_contract',
                         'test_absent_target_plan_and_run_preimages_match_the_populated_predecessor'}
        if args.rf_a02_closure:
            required |= {'test_typed_plan_resolution_preserves_legacy_wire_meter_and_callback_boundaries',
                         'test_repeated_inputs_charge_nonmatching_sibling_visits_and_keep_all_outputs',
                         'test_selected_partitioned_assets_retain_coordinate_and_native_subset_on_replay',
                         'test_named_output_replay_without_source_or_python_preserves_plan_and_values'}
        if args.command_result_contract:
            required = {'test_failed_run_correction_source_free_inspection_and_replay_keep_domain_data',
                        'test_failed_run_data_exception_cannot_mask_other_command_failures',
                        'test_retained_public_envelopes_validate_without_rewriting_evidence'}
        if args.task_failure_diagnostics:
            required = {'test_user_exception_coordinates_survive_correction_replay_and_continued_use',
                        'test_contract_failure_and_protocol_eof_are_not_user_exceptions',
                        'test_private_exceptions_and_hostile_exception_rendering_are_suppressed',
                        'test_native_runtime_refuses_forged_unsuppressed_private_metadata',
                        'test_prepared_module_and_installed_sdk_failure_keep_module_local_coordinates',
                        'test_completion_semantic_successor_preserves_matched_old_reader_and_refuses_wrong_reader',
                        'test_joined_task_asset_python_yaml_plans_checks_failures_and_inspection_agree',
                        'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package'}
        if args.ordinary_external_operations:
            required = {'test_ordinary_authenticated_http_failure_correction_replay_and_private_boundary',
                        'test_ordinary_readonly_sql_aggregate_failure_correction_replay_and_no_reexecution',
                        'test_ordinary_http_denied_grant_and_restrictive_policy_are_not_provider_exemptions',
                        'test_restrictive_ordinary_http_failure_then_explicit_trusted_correction',
                        'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package'}
        if args.provider_frontend_mechanism:
            required = {'test_python_yaml_explicit_provider_graph_matches_and_inspects_actual_artifact',
                        'test_reserved_module_and_callable_names_remain_ordinary_without_provider_authority',
                        'test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package'}
        if args.parallel_execution:
            required = {'test_fatal_stop_interrupts_sibling_startup_before_user_execution',
                        'test_stop_interrupts_managed_file_gate_release_ack_wait',
                        'test_failed_waiter_thread_start_recovers_worker_and_observes_cleanup',
                        'test_direct_native_admission_accepts_exact_capacity_and_refuses_each_overcommit_axis',
                        'test_direct_native_admission_refuses_foreign_run_binding',
                        'test_direct_native_admission_refuses_malformed_active_peer_projection',
                        'test_overlapping_managed_file_producers_keep_exact_ports_and_stages',
                        'test_parallel_and_populated_pre_parallel_stores_require_matched_readers'}
        if args.asset_authoring:
            required = {'test_asset_only_chain_runs_and_captures_exact_native_versions_without_source',
                        'test_prepared_same_named_producers_bind_the_intended_object_in_either_alias_order',
                        'test_terminal_only_prepared_import_discovers_shared_diamond_closure_once',
                        'test_python_yaml_grouped_multi_asset_execution_contracts_and_exact_inputs_agree',
                        'test_native_yaml_preparation_runs_the_same_asset_chain_after_inputs_are_removed',
                        'test_asset_authoring_and_populated_pre_authoring_stores_require_matched_readers',
                        'test_asset_manifest_uses_the_same_observed_helper_cleanup_and_response_barrier',
                        'test_worker_integer_digit_limit_counts_digits_without_charging_the_sign',
                        'test_yaml_preparation_refuses_nonregular_and_symlink_inputs_without_waiting_or_leaks',
                        'test_yaml_selected_module_origin_is_rechecked_after_execution_permission'}
        if args.partition_invocation:
            required |= {'test_native_static_coordinates_bind_plan_attempt_context_and_exact_materialization',
                         'test_direct_source_child_workflow_cannot_substitute_revision_member_or_absence',
                         'test_direct_source_begin_refuses_invalid_membership_without_occupying_a_slot',
                         'test_valid_but_wrong_coordinate_cannot_relabel_a_completed_attempt',
                         'test_partitioned_attempt_cannot_be_materialized_under_an_unpartitioned_binding',
                         'test_partition_proof_costs_preserve_public_admission_and_preparation',
                          'test_partition_and_populated_pre_partition_stores_require_matched_readers'}
        if args.partition_mapping:
            required |= {'test_passive_sparse_mapping_preview_pins_registered_revisions_without_execution',
                         'test_registered_mapping_chain_keeps_exact_intermediate_revisions_and_sparse_inverse',
                         'test_mapping_response_cap_is_independent_of_internal_partition_record_size',
                         'test_registered_partition_mapping_validates_membership_and_pins_old_revision',
                         'test_registered_mapping_preview_replays_without_source_and_refuses_caller_edge_override',
                         'test_partition_relations_and_populated_pre_relation_stores_require_matched_readers'}
        if args.dependency_inspection:
            required |= {'test_dependency_inspection_keeps_equal_result_producer_identity_without_source_or_writes',
                         'test_dependency_inspection_reports_managed_file_reference_without_opening_blob',
                         'test_native_dependency_inspection_preserves_exact_coordinate_and_empty_leaf_inputs',
                         'test_file_data_dag_commits_one_run_and_exact_parent_result_without_payload_ipc',
                         'test_authenticated_driver_report_commits_and_replays_without_importing_author_code_in_worker',
                         'test_routine_code_update_checks_rejection_acceptance_and_source_free_replay'}
        if args.observed_impact:
            required |= {'test_observed_impact_keeps_exact_output_and_input_multiplicity_without_source',
                         'test_observed_impact_joins_registered_relations_without_erasing_consumption'}
        if args.workflow_selection:
            required |= {'test_output_target_pins_ancestors_sibling_footprint_and_source_free_replay',
                         'test_selected_asset_capture_keeps_closed_task_effects_and_all_sibling_assets',
                         'test_small_and_multiple_target_closures_do_not_rewrite_the_larger_definition',
                         'test_repeated_inputs_charge_nonmatching_sibling_visits_and_keep_all_outputs',
                         'test_explicit_optional_output_absence_fails_the_goal_but_not_the_task_contract',
                         'test_prepared_yaml_selection_uses_the_same_native_plan_and_execution_subset',
                         'test_thin_sdk_forwards_targets_and_rejects_malformed_targets_without_mutation',
                         'test_selected_partitioned_assets_retain_coordinate_and_native_subset_on_replay',
                         'test_source_workflow_parent_pins_requested_targets_before_intent_writes',
                         'test_absent_target_plan_and_run_preimages_match_the_populated_predecessor',
                         'test_workflow_selection_and_populated_pre_selection_stores_require_matched_readers'}
        if args.selection_correction:
            required |= {'test_rejected_selection_allows_correction_replay_and_subsequent_workspace_use',
                         'test_selector_flag_values_are_literal_on_cli_and_sdk',
                         'test_flag_looking_positional_filename_and_intent_values_remain_literal',
                          'test_source_rejection_and_populated_pre_rejection_stores_require_matched_readers'}
        if args.workflow_reuse:
            required |= {'test_initial_reuse_and_changed_input_match_full_recomputation_without_fake_completions',
                         'test_combined_coordinate_selection_history_remains_usable',
                         'test_coordinate_selection_directory_and_materialization_keep_their_boundaries',
                         WORKFLOW_REUSE_UNAVAILABLE_ORACLE,
                         'test_code_effect_resource_selection_and_request_permission_invalidate_or_decline',
                         'test_opaque_mixed_context_and_absent_outputs_execute_instead_of_reusing',
                         'test_present_null_empty_and_all_sibling_outputs_are_reused_together',
                         'test_prepared_environment_closure_change_invalidates_reuse',
                         'test_corrupt_most_recent_origin_declines_without_older_fallback_and_recovers',
                         'test_thin_sdk_reuse_permission_is_strict_and_reaches_native_physical_skip',
                         'test_historical_proof_does_not_replace_current_trust_or_interpreter_authorization',
                         'test_eligible_reuse_and_populated_pre_reuse_stores_require_matched_readers'}
        if args.graph_assets:
            required |= {'test_composed_graph_asset_selection_capture_refusal_and_next_ordinary_use',
                         'test_prepared_python_and_yaml_graph_assets_share_the_same_native_graph',
                         'test_asset_only_forward_graph_exports_resolve_before_native_planning',
                         'test_graph_control_effect_and_all_terminal_siblings_are_selected_and_captured',
                         'test_caught_factory_refusal_and_stale_reference_allow_valid_graph_then_next_request',
                         'test_graph_terminal_file_keeps_its_real_codec_stage_and_capture',
                         'test_resolved_graph_export_cycle_is_native_rejection_with_uncaught_builder_recovery_fenced'}
        if args.builder_recovery:
            required |= {'test_native_prepared_cycle_rejection_recovers_with_original_error_replay',
                         'test_authoring_rejection_without_optional_geometry_uses_the_same_recovery',
                         'test_validated_authoring_duplicate_rejection_uses_the_same_recovery_boundary',
                         'test_missing_log_eof_keeps_builder_rejection_and_next_request_fenced',
                         'test_nonzero_builder_exit_after_validation_rejection_cannot_retire_source',
                         'test_unclassified_python_exception_keeps_its_side_effect_and_recovery_fence',
                         'test_task_failure_is_terminal_and_allows_corrected_fresh_execution',
                         'test_pre_source_admission_refusals_leave_no_work_and_allow_correction',
                         'test_builder_rejection_and_populated_pre_rejection_stores_require_matched_readers'}
        if args.graph_multi_assets:
            required |= {'test_composed_multi_graph_exports_capture_refusal_replay_and_next_use',
                         'test_prepared_python_and_yaml_multi_exports_have_equivalent_native_meaning',
                         'test_file_null_and_optional_absence_keep_distinct_terminal_contracts',
                         'test_control_edges_for_public_multi_exports_resolve_to_the_real_terminal',
                         'test_eligible_multi_graph_reuses_original_ports_without_new_worker_completions',
                         'test_oversized_prepared_control_project_refuses_before_source_and_allows_next_use',
                         'test_forward_multi_export_alias_and_combined_cycle_reject_correct_replay',
                         'test_yaml_export_key_refusals_allow_valid_fresh_use_and_original_replay',
                         'test_portable_multi_export_ir_is_readable_by_the_accepted_native_reader'}
        if args.virtual_resolution:
            required |= {'test_composed_alias_resolution_pins_old_binding_refusal_correction_and_use',
                         'test_alias_to_external_and_view_remains_unexecuted_declaration',
                         'test_missing_wrong_kind_and_corrupt_alias_refuse_without_pending_work',
                         'test_declared_version_and_native_result_strength_do_not_authorize_live_reads',
                         'test_declared_alias_coordinates_are_preserved_without_translation'}
        if args.alias_declaration:
            required |= {'test_composed_alias_authoring_replay_collision_correction_and_continued_use',
                         'test_partial_registry_prefixes_resume_and_only_bound_arguments_collide',
                         'test_malformed_requests_leave_no_intent_and_allow_same_intent_correction',
                         'test_external_and_view_targets_create_only_pinned_metadata',
                         'test_corrupt_member_birth_and_receipt_refuse_without_additional_writes',
                         'test_intermediate_birth_is_required_but_alternative_registration_intents_are_valid'}
        if args.sdk_asset_client:
            required |= {'test_composed_sdk_alias_refusal_correction_replay_resolution_and_next_use',
                         'test_resolution_response_correlation_and_strict_options',
                         'test_sealed_worker_sdk_exports_match_installed_signatures',
                         'test_sdk_resolves_partitioned_external_and_opaque_view_without_execution',
                         'test_transport_cleanup_and_response_correlation_without_retry'}
        if args.external_declaration:
            required |= {'test_composed_external_declare_alias_refusal_correction_replay_and_ordinary_use',
                         'test_all_reference_strengths_and_native_membership_remain_explicit',
                         'test_partial_prefixes_bind_reference_but_not_uncommitted_coordinate_values',
                         'test_malformed_missing_null_scope_and_partition_refusals_leave_no_prefix',
                         'test_external_replay_requires_all_births_and_accepts_alternative_intents',
                         'test_failed_run_correction_source_free_inspection_and_replay_keep_domain_data',
                         'test_failed_run_data_exception_cannot_mask_other_command_failures',
                         'test_retained_public_envelopes_validate_without_rewriting_evidence'}
        if args.sdk_external_client:
            required |= {'test_composed_sdk_external_refusal_correction_alias_replay_and_next_use',
                         'test_sdk_strengths_native_result_scope_and_partition_prefixes_remain_native',
                         'test_external_transport_cleanup_correlation_and_failures_never_retry',
                         'test_invalid_container_options_and_serialization_do_not_invoke_native'}
        if args.provenance:required={'test_nested_calls_remain_distinct_after_native_task_sorting','test_unicode_and_crlf_keep_original_byte_offsets_and_scalar_columns','test_multiline_group_call_maps_to_the_call_not_the_entire_file','test_decorated_dag_preserves_inner_executed_call_site','test_manual_candidate_has_only_honest_whole_file_fallback','test_map_replay_survives_original_source_removal','test_comments_change_source_map_without_changing_semantic_definition','test_cr_only_source_does_not_use_utf8_byte_columns_as_scalar_columns','test_dynamic_snippet_does_not_invent_a_captured_call_span'}
        if args.diagnostics:required={'test_duplicate_full_path_public_error_reports_both_call_ranges','test_run_source_duplicate_never_admits_workers_and_keeps_both_origins','test_root_and_group_collision_use_resolved_path_and_distinct_calls','test_multiline_duplicate_retains_complete_expression_ranges','test_repeated_loop_call_can_truthfully_have_the_same_source_range','test_caught_duplicate_cannot_attach_stale_origins_to_later_signature_error','test_dynamic_first_call_does_not_fabricate_a_related_captured_origin','test_human_compile_renders_the_same_rejection_geometry_on_stderr'}
        if args.diagnostics:required.add('test_forged_related_line_is_rejected_by_actual_native_bridge')
        if args.cycles:required={'test_native_cycle_reports_closed_path_and_both_sorted_task_origins','test_blocked_downstream_task_is_not_a_cycle_member_even_when_lexically_first','test_three_node_witness_follows_edge_direction_instead_of_sorting_members','test_self_cycle_has_one_origin_and_no_invented_related_task','test_task_construction_order_does_not_change_native_cycle_witness','test_manual_cycle_reports_native_paths_without_fabricating_call_origins','test_missing_primary_call_keeps_related_origin_explicitly_partial','test_forged_cycle_call_coordinate_is_rejected_by_native_bridge','test_grouped_cycle_paths_retain_visible_scopes_and_individual_call_sites'}
        if args.contracts:required={'test_opaque_python_data_link_is_explicitly_unchecked_despite_annotations','test_file_codec_and_int_annotation_do_not_fabricate_an_input_type_contract','test_control_only_edges_are_not_reported_as_typed_data_bindings','test_literal_runtime_bindings_are_unchecked_without_echoing_values_or_secret_labels','test_passive_source_free_replay_recomputes_same_report_without_writing_facts','test_reports_use_native_full_group_paths_in_stable_binding_order'}
        if args.sequences:required={'test_right_shift_list_fanout_and_fanin_form_native_control_diamond','test_delivered_control_diamond_fixture_compiles_to_four_visible_tasks','test_tuple_fanout_fanin_preserves_original_container_and_target_identity','test_empty_list_and_tuple_are_explicit_zero_edge_expansions','test_mixed_invalid_target_rejects_before_any_control_edge_is_appended','test_invalid_fanin_rejects_before_any_control_edge_is_appended','test_oversized_sequence_preserves_graph_after_resource_refusal','test_generator_is_refused_without_iteration_or_hidden_side_effect','test_nested_sequences_are_not_silently_flattened_or_partially_applied','test_foreign_dag_reference_refuses_whole_sequence','test_native_duplicate_and_cycle_gates_still_reject_sequence_edges','test_installed_sdk_uses_same_atomic_sequence_factory_as_verified_bridge','test_public_release_diamond_runs_workers_then_replays_without_source_or_python'}
        if args.optional_outputs:required={'test_optional_absence_commits_explicit_slot_without_result_or_scalar_projection','test_optional_null_is_present_and_has_a_real_result','test_absence_null_and_zero_byte_file_remain_three_different_states','test_absent_data_blocks_consumer_without_admitting_or_running_it','test_control_success_after_optional_absence_does_not_require_data','test_required_output_cannot_use_absence_marker_as_a_successful_result','test_optional_failure_is_not_rewritten_into_successful_absence','test_native_parent_rejects_forged_absence_for_required_contract','test_absence_replay_without_source_or_python_preserves_committed_slot','test_present_optional_null_still_satisfies_data_binding','test_optional_success_without_explicit_presence_is_rejected_natively','test_optional_flag_is_boolean_for_scalar_and_file_outputs'}
        if args.named_outputs:
            required=NAMED_OUTPUT_CASES
            if args.historical_replay:
                errors+=['MISSING_FOCUSED_NAMED_ORACLE:'+name for name in missing_named_cases(rows)]
        if args.sdk_bundle:required={'test_native_package_loads_all_shipped_modules_without_project_lookup_or_python_path','test_wrong_mutable_or_extra_handles_refuse_with_observed_descriptor_cleanup','test_withheld_descriptor_hits_existing_finite_timeout_without_loading_code','test_public_builder_and_fresh_task_use_complete_installed_sdk_and_replay_bound_package'}
        if args.output_sets:required={'test_one_computation_commits_equal_outputs_by_independent_ports_and_binds_both_inputs',
            'test_partial_absence_preserves_present_null_and_blocks_only_absent_data','test_zero_output_effect_has_explicit_task_only_plan_and_control_acknowledgement',
            'test_late_forged_port_refuses_entire_worker_proposal_without_any_output_rows',
            'test_missing_optional_report_is_failure_not_partial_acceptance_or_implicit_absence','test_task_only_reference_cannot_be_coerced_to_data_or_a_result_alias',
            'test_real_wal_denial_cannot_commit_a_prefix_of_the_output_set','test_lost_ack_replays_complete_multi_output_set_without_source_or_interpreter',
            'test_missing_late_projection_refuses_whole_set_during_source_free_inspection',
            'test_aggregate_transaction_bytes_refuse_without_partial_outputs_or_release','test_aggregate_transaction_events_refuse_without_partial_outputs_or_release',
             'test_equal_port_result_birth_cannot_move_to_the_second_port','test_resealed_equal_port_fact_order_cannot_replace_the_canonical_commit_order'}
        if args.output_sets:required.update({'test_mixed_named_files_equal_content_empty_absence_and_scalar_bind_exact_ports',
            'test_common_per_file_limit_bounds_all_registered_stages_and_failure_is_not_absence',
            'test_equal_content_stage_replacement_refuses_before_typed_permission_or_body',
            'test_late_file_stage_replacement_cannot_accept_earlier_installed_prefix',
            'test_multi_file_lost_ack_replays_whole_set_without_source_or_python',
            'test_multi_file_wal_denial_accepts_no_prefix_or_completion',
            'test_resealed_retained_registration_after_launch_registration_refuses_replay',
            'test_stage_descriptor_budget_refuses_before_creating_or_registering_files',
            'test_late_malformed_file_port_refuses_before_installing_any_blob',
            'test_multi_file_event_budget_refuses_whole_set_after_individually_fitting_control',
            'test_retained_file_changed_after_capability_capture_cannot_commit',
            'test_multi_file_transaction_bytes_refuse_after_individually_fitting_ports',
            'test_retained_native_readers_create_stores_current_reader_refuses_without_mutation',
            'test_current_candidate_reopens_and_replays_same_initialization',
            'test_unknown_digest_refuses_read_and_write_without_mutation'})
        if args.credential_contracts:required={'test_native_guard_rejects_secret_completion_before_digest_even_if_sdk_is_modified',
            'test_fenced_writer_rechecks_restrictive_policy_before_envelope_validation',
            'test_generalized_output_arity_does_not_expand_restrictive_secret_authority',
            'test_authorized_secret_reaches_worker_use_but_not_managed_records_or_hashes',
            'test_authenticated_read_returns_only_declared_version_check_and_metrics',
            'test_errors_redirects_oversized_and_secret_bearing_unknown_fields_emit_no_report',
            'test_header_injection_and_endpoint_substitution_refuse_before_network_io',
            'test_reflected_literal_credential_in_an_otherwise_valid_version_is_not_reported',
            'test_aggregate_http_framing_budget_bounds_headers_and_tiny_chunk_work',
            'test_authenticated_driver_report_commits_and_replays_without_importing_author_code_in_worker',
            'test_declared_data_reference_can_feed_an_ordinary_task_without_credential_authority',
            'test_different_operator_endpoint_refuses_before_lookup_and_io',
            'test_driver_redaction_state_accepts_exact_fit_including_reserved_workspace',
            'test_driver_redaction_state_refuses_over_budget_before_delivery_and_io',
            'test_driver_wal_denial_rolls_back_all_results_and_keeps_reservation',
            'test_installed_sdk_runs_same_native_driver_with_literal_operator_grants',
            'test_known_credential_base64_cannot_become_a_version_result_identifier',
            'test_known_credential_hex_cannot_become_a_version_result_identifier',
            'test_known_credential_sha256_cannot_become_a_version_result_identifier',
            'test_lost_driver_ack_replays_without_python_secret_or_duplicate_io',
            'test_missing_resource_grant_refuses_before_credential_lookup_or_task_admission',
            'test_native_aggregate_deadline_stops_a_slow_drip_response',
            'test_raw_fenced_writer_cannot_hash_a_driver_proposal_without_native_execution_capability',
            'test_reflected_credential_fails_without_any_accepted_driver_output',
            'test_resealed_unknown_admission_context_field_refuses_source_free_readback',
            'test_typed_permission_is_withheld_before_any_credentialed_io',
            'test_valid_driver_proposal_cannot_replace_the_native_report_capability',
            'test_retained_native_readers_create_stores_current_reader_refuses_without_mutation'}
        if args.credential_contracts:required.update({
            'test_actual_unused_selected_and_executor_changes_preserve_exact_dependency_boundaries',
            'test_revision_two_and_populated_revision_one_require_their_matched_readers',
            'test_provider_worker_rejects_changed_delivered_bytes_before_execution_or_proposal'})
        if args.native_checks:required=NATIVE_CHECK_CASES
        if args.mixed_declarations:
            required={
                'test_mixed_python_yaml_declarations_have_one_execution_graph_and_honest_registry_meaning',
                'test_alias_and_mixed_cycles_are_native_refusals_before_execution_in_both_frontends',
                'test_source_declaration_requires_exact_target_meaning_and_immutable_source_links',
                'test_native_read_association_substitution_cannot_commit_a_definition_or_execute',
                'test_sdk_declarations_snapshot_inputs_and_late_argument_rejection_is_atomic',
                'test_native_result_descriptor_does_not_claim_membership_or_create_missing_results',
                'test_asset_graph_semantic_successor_has_matched_readers_and_portable_old_asset_records',
                'test_terminal_only_prepared_import_discovers_alias_hidden_producer_once',
                'test_routine_code_update_checks_rejection_acceptance_and_source_free_replay',
                'test_stale_parent_weaker_candidate_policy_and_missing_native_source_proof_refuse'}
            if args.view_declarations:required|={
                'test_terminal_view_composition_has_matched_meaning_no_view_execution_and_source_free_registry',
                'test_view_cycles_failed_prerequisite_correction_and_continued_use',
                'test_view_prerequisite_cannot_be_removed_from_a_native_proposal',
                'test_view_constructor_is_atomic_and_keeps_an_unevaluated_dependency_set',
                'test_view_registration_matches_dependency_keys_scope_expression_and_replays',
                'test_view_successor_fences_asset_graph_one_reader_and_keeps_portable_view_meaning'}
            if args.registered_targets:required|={
                'test_registered_mapping_chain_keeps_exact_intermediate_revisions_and_sparse_inverse',
                'test_joined_multi_output_view_pin_selection_gate_cycle_and_retained_maps',
                'test_terminal_composed_pins_match_frontends_without_historical_or_current_production',
                'test_missing_pin_rejection_is_immutable_after_registration_and_fresh_correction_runs',
                'test_wrong_key_scope_and_corrupt_proofs_do_not_gain_task_permission',
                'test_sdk_pin_snapshot_and_late_argument_admission_are_atomic',
                'test_deleted_root_with_retained_birth_is_corruption_not_missing_target',
                'test_exact_asset_graph_two_three_reader_boundary_and_portable_binding'}
            if args.time_axes:required|={
                'test_native_refusals_correction_horizon_and_corruption_remain_distinct',
                'test_native_time_binding_resolves_calendar_ambiguity_separately_from_sparse_members',
                'test_realistic_multitransition_calendar_registers_and_resolves_under_unchanged_limits',
                'test_three_calendar_candidates_and_exact_space_binding_do_not_infer_current',
                'test_time_query_reply_limit_is_independent_of_internal_record_size',
                'test_time_successor_is_exact_and_old_portable_label_spaces_keep_identity'}
            if args.time_invocation:required|={
                'test_composed_time_workflow_rejects_corrects_executes_and_replays',
                'test_original_multitransition_time_workflow_rejects_corrects_executes_and_replays',
                'test_time_pins_never_reuse_equal_results_while_label_only_reuse_is_preserved',
                'test_wrong_space_and_corrupt_time_pins_refuse_before_source_and_normal_use_continues',
                'test_direct_child_cannot_drop_or_substitute_the_parent_time_pin',
                'test_partition_invocation_two_has_a_matched_time_binding_predecessor',
                'test_sdk_run_consumes_exact_time_pin_and_invalid_selection_is_atomic'}
            if args.typed_membership:required|={
                'test_retirement_new_sparse_revision_preserves_old_pinned_execution_and_replay',
                'test_membership_continuity_retirement_reactivation_and_empty_domains',
                'test_typed_space_closure_is_checked_by_mapping_time_asset_and_invocation',
                'test_membership_identity_changes_reuse_even_when_tuple_and_result_match',
                'test_native_domain_type_reference_and_shape_refusals_preserve_workspace_use',
                'test_membership_successor_preserves_label_identity_and_exact_reader_boundary'}
            if args.accepted_coverage:required|={
                'test_partitioned_publication_requires_exact_membership_and_full_policy_coverage',
                'test_new_membership_invalidates_old_accepted_completeness_without_rewriting_history',
                'test_only_exact_data_acceptance_supplies_coverage_and_scope_isolation',
                'test_partition_policy_refusals_preserve_full_members_checks_and_producers',
                'test_empty_expected_membership_and_unpartitioned_evidence_are_distinct',
                'test_broken_accepted_evidence_is_corruption_not_missing_coverage',
                'test_partition_publication_two_has_exact_required_contract_boundary'}
            if args.time_windows:required|={
                'test_sparse_fold_gap_trailing_slots_and_source_free_preview',
                'test_day_lengths_and_three_branch_fold_keep_calendar_provenance',
                'test_query_refusals_and_corrupt_retained_binding_are_distinct',
                'test_multitransition_whole_day_window_selects_existing_members_only',
                'test_window_authenticates_dynamic_membership_ancestors_not_only_selected_tuples'}
            if args.mapped_inputs:
                required |= set().union(*MAPPED_CASES.values())
                errors += mapped_evidence_errors(rows)
            if args.required_windows:
                required |= set(WINDOW_CASES)
                errors += window_evidence_errors(rows)
            if args.future_calendars:
                required |= set(FUTURE_CASES)
                errors += future_evidence_errors(rows)
        if args.publication:required=required|{
            'test_routine_code_update_checks_rejection_acceptance_and_source_free_replay',
            'test_acceptance_body_cannot_select_another_candidate_while_journal_is_unchanged',
            'test_rehashed_acceptance_receipt_substitution_cannot_be_replayed',
            'test_consistently_rewritten_acceptance_request_digest_is_not_operation_authority',
            'test_preparation_request_is_reconstructed_from_immutable_candidate_inputs',
            'test_candidate_projection_and_borrowed_journal_receipt_are_not_authority',
            'test_stale_parent_weaker_candidate_policy_and_missing_native_source_proof_refuse',
            'test_missing_historical_acceptance_or_validation_refuses_passive_read_without_mutation',
            'test_populated_prepublication_store_refuses_current_reader_and_writer_unchanged',
            'test_direct_rust_stale_owner_collision_and_commit_ack_recovery',
            'test_publication_transaction_fault_rolls_back_records_head_and_receipt',
            'test_public_decimal_counter_transition_deduplication_and_replay',
            'test_multisubject_write_skew_membership_removal_and_release_groups',
            'test_long_history_public_path_costs_and_current_limit_refusal',
            'test_native_failure_propagates_against_lexical_order_without_admitting_blocked_tasks',
            'test_actual_unused_selected_and_executor_changes_preserve_exact_dependency_boundaries',
            'test_revision_two_and_populated_revision_one_require_their_matched_readers',
        }
        separate_oracles = []
        if args.historical_replay:
            cases={item.get('case',item.get('test','')).rsplit('.',1)[-1] for row in rows
                   for key in ('group_observations','sdk_transport_observations')
                   for item in row.get(key,{}).get('observations',[])}
            errors+=['MISSING_NATIVE_GROUP_ORACLE:'+name for name in sorted(required-cases)]
        else:
            oracle_errors, separate_oracles = current_graph_oracles(ROOT, rows, required)
            errors.extend(oracle_errors)
            if selected_mode == 'qualification' and separate_oracles:
                errors.append('QUALIFICATION_HISTORICAL_ORACLES_NOT_RUN')
        if args.mixed_declarations:
            streams='\n'.join(row['stdout']+'\n'+row['stderr'] for row in rows)
            for marker in ('view_declaration_mode=proposal cached_work=', 'view_declaration_mode=replay cached_work=', 'view_declaration_mode=inspection cached_work='):
                if marker not in streams:errors.append('MISSING_NATIVE_METER_ORACLE:'+marker)
            if args.registered_targets and 'registered_target_cached_work=' not in streams:errors.append('MISSING_REGISTERED_TARGET_METER_ORACLE')
            if args.time_axes and 'time_axis_complete_work=' not in streams:errors.append('MISSING_TIME_AXIS_METER_ORACLE')
            if args.time_invocation and ('typed_time=true' not in streams or 'time_invocation_resolution_work=' not in streams):errors.append('MISSING_TIME_INVOCATION_PERMISSION_METER_ORACLE')
            if args.typed_membership and 'membership_history_complete_work=' not in streams:errors.append('MISSING_MEMBERSHIP_HISTORY_METER_ORACLE')
            if args.accepted_coverage and 'accepted_coverage_complete_work=' not in streams:errors.append('MISSING_ACCEPTED_COVERAGE_COMPLETE_METER_ORACLE')
            if args.time_windows and 'time_window_complete_work=' not in streams:errors.append('MISSING_TIME_WINDOW_COMPLETE_METER_ORACLE')
        errors += completeness_errors(rows)
    out.mkdir(parents=True);raw=[]
    for number,row in enumerate(rows):
        for stream in ('stdout','stderr'):
            path=out/f'{number:02d}-{stream}.log';path.write_text(row[stream]);ref=dict(path=path.name,sha256=sha(path),size_bytes=path.stat().st_size);raw.append(ref);row[stream]=ref
    (out/'source-manifest.json').write_text(json.dumps(source,indent=2)+'\n');(out/'observations.json').write_text(json.dumps(rows,indent=2)+'\n')
    manifests=[dict(path=name,sha256=sha(out/name),size_bytes=(out/name).stat().st_size) for name in ('source-manifest.json','observations.json')]
    errors.extend(error for item in native_inputs if (error := item.drift_error()))
    passed=not errors and all(row['exit_code']==0 for row in rows)
    receipt=dict(task_id='LF-T011',scope='DIRTY_SOURCE_NATIVE_GRAPH_PROGRESS',checks_passed=passed,slice_complete=False,whole_Q07_qualified=False,executed_at=datetime.now(timezone.utc).isoformat(),source_revision=revision,source_sha256=hashlib.sha256(json.dumps(source,sort_keys=True).encode()).hexdigest(),source_files=len(source),index_sha256=index,toolchain=toolchain,python=sys.version,platform=platform.platform(),raw=raw,binaries=artifacts,authoring_source_bytes=(ROOT/'python/flow_sdk/authoring.py').stat().st_size,sdk_transport='SEALED_BUNDLE_V1',unchanged_control_frame_ceiling=16384,errors=errors,focused=args.focused,limitations=['Implementing-agent self-review only','One exploratory profile; full familiar graph/output/branch/provenance/parity/registry and release remain open'])
    receipt.update(manifests=manifests,provenance=args.provenance,diagnostics=args.diagnostics,cycles=args.cycles,contracts=args.contracts,sequences=args.sequences,optional_outputs=args.optional_outputs,named_outputs=args.named_outputs,sdk_bundle=args.sdk_bundle,output_sets=args.output_sets)
    receipt['developer_suite_timeout_seconds']=args.developer_suite_timeout
    receipt.update(historical_replay=args.historical_replay,
                   historical_oracles_not_run=separate_oracles,
                   unavailable_required_oracles=[error.removeprefix(UNAVAILABLE_ORACLE_ERROR)
                       for error in errors if error.startswith(UNAVAILABLE_ORACLE_ERROR)],
                   inventory_input=dict(path=args.inventory,sha256=inventory_sha256))
    if args.mixed_declarations:
        receipt.update(mixed_declarations=True,whole_LF_DX007_qualified=False,
            executable_preflight='qualification/progress/LF-DX007/mixed-declarations-v1/executable-preflight-v2.json')
        if args.view_declarations:receipt.update(view_declarations=True,executable_preflight='qualification/progress/LF-DX007/view-declarations-v1/executable-preflight.json')
        if args.registered_targets:receipt.update(registered_targets=True,executable_preflight='qualification/progress/LF-DX007/registered-targets-v1/executable-preflight.json')
        if args.time_axes:receipt.update(time_axes=True,contributes_to_task='LF-DX008',whole_LF_DX008_qualified=False,
            executable_preflight='qualification/progress/LF-DX008/time-axes-v1/executable-preflight.json')
        if args.time_invocation:receipt.update(time_invocation=True,contributes_to_task='LF-DX008',whole_LF_DX008_qualified=False,
            executable_preflight='qualification/progress/LF-DX008/time-invocation-v1/executable-preflight.json')
        if args.typed_membership:receipt.update(typed_membership=True,contributes_to_task='LF-DX008',whole_LF_DX008_qualified=False,
            executable_preflight='qualification/progress/LF-DX008/membership-v1/executable-preflight.json')
        if args.accepted_coverage:receipt.update(accepted_coverage=True,contributes_to_task='LF-DX008',whole_LF_DX008_qualified=False,
            executable_preflight='qualification/progress/LF-DX008/completeness-v1/executable-preflight.json')
        if args.time_windows:receipt.update(time_windows=True)
        if args.mapped_inputs:
            receipt.update(mapped_inputs=True, scope='NATIVE_MAPPED_DATA_DEVELOPMENT_PROGRESS', contributes_to_task='LF-DX008',
                whole_LF_DX008_qualified=False,
                additional_executable_preflights=[MAPPED_PREFLIGHT],
                limitations=['Source-bound mapped DATA integration packet; independent increment review still required',
                              'Pair-authorized inputs do not prove whole-window required-set coverage; predecessor, support/capacity and task/release exits remain open'])
        if args.required_windows:
            receipt.update(required_windows=True, scope='NATIVE_REQUIRED_WINDOW_DEVELOPMENT_PROGRESS',
                additional_executable_preflights=[MAPPED_PREFLIGHT, WINDOW_PREFLIGHT],
                limitations=['Source-bound required-window integration packet; independent increment review still required',
                             'Predecessor, calendar/support capacity and real LF-DX008 and release exits remain open'])
        if args.future_calendars:
            receipt.update(future_calendars=True, scope='NATIVE_FUTURE_CALENDAR_DEVELOPMENT_PROGRESS',
                additional_executable_preflights=[MAPPED_PREFLIGHT, WINDOW_PREFLIGHT, FUTURE_PREFLIGHT],
                limitations=['Source-bound finite future-calendar integration; independent actual-packet review still required',
                             'Python and prepared-YAML thin-SDK two-history witnesses establish only their recorded finite fixture/profile capacity',
                             'Bounded predecessor state, support/capacity and LF-DX008 and release exits remain open'])
    if args.native_checks:
        receipt.update(native_checks=True,scope='NATIVE_ASSET_CHECK_FOUNDATION_PROGRESS',
            whole_LF_DX006_qualified=False,whole_LF_DX011_qualified=False,
            limitations=['Implementing-agent self-review only',
                         'Local full-value native checks; no asset acceptance, SQL/schema/time-validity, reuse or full task qualification'])
    if args.publication:
        receipt.update(publication=True,scope='PUBLIC_NATIVE_PUBLICATION_DEVELOPMENT_PROGRESS',whole_LF_DX013_qualified=False,
            limitations=['Implementing-agent progress packet; current publication still needs independent qualification review',
                          'Local JSON results, workspace-scoped authorized source runs, exact checks and parent fencing; full G2/profile/GC/scale/release gates remain open'])
    if args.parallel_execution:
        receipt.update(parallel_execution=True, scope='BOUNDED_PARALLEL_EXECUTION_DEVELOPMENT_PROGRESS',
            whole_G2_qualified=False,
            limitations=['One local native scheduler and fenced writer; affected development verification, not clean qualification',
                         'No parallel performance/profile approval, full graph-scale, remote lifecycle or release exit'])
    if args.asset_authoring:
        receipt.update(asset_authoring=True, scope='SHARED_ASSET_AUTHORING_DEVELOPMENT_PROGRESS',
            whole_G2_qualified=False, whole_LF_DX007_qualified=False,
            limitations=['Explicit local Python/YAML preparation and the shared native producer graph; affected development verification',
                         'Coarse retained-generated-source mapping, not precise YAML producer locations; full graph-backed/external/virtual, partition, reuse/repair and release gates remain open'])
    if args.partition_invocation:
        receipt.update(partition_invocation=True, scope='PINNED_STATIC_PARTITION_INVOCATION_DEVELOPMENT_PROGRESS',
            whole_LF_DX008_qualified=False,
            limitations=['One explicitly pinned static coordinate across the existing finite native workflow; affected development verification',
                          'No full typed time/dynamic axes, calendar/DST, mapping composition, partition-driven selective reuse/repair, full G2/profile/performance/release qualification'])
    if args.partition_mapping:
        receipt.update(partition_mapping=True, registered_partition_relations=True,
            scope='REGISTERED_PARTITION_RELATIONS_DEVELOPMENT_PROGRESS',
            whole_G2_qualified=False, whole_LF_DX008_qualified=False,
            limitations=['Immutable registered declarations, metered exact-revision composition and passive forward/inverse preview; affected development verification, not clean qualification',
                         'Pure finite TZif prototype refuses nonempty future-rule footers and leap seconds; no native calendar/typed-axis authoring or admission binding',
                         'No registered mapping dependency authority, selective reuse/repair, full task/profile/performance or release approval'])
    if args.dependency_inspection:
        receipt.update(dependency_inspection=True, scope='OBSERVED_NATIVE_DEPENDENCY_INSPECTION_DEVELOPMENT_PROGRESS',
            limitations=['Source-free exact direct consumed-output proofs and whole-producing-task precision; affected SOURCE/file/driver/partition/publication regression, not clean qualification',
                         'Store-boundary synthetic process/SDK budget fixture is separate from actual worker controls; no exact native final-preparation seam claim',
                         'No registered-relation-bound impact/repair, selective execution/reuse, full task/G2/profile/performance or release approval'])
    if args.observed_impact:
        receipt.update(observed_impact=True, scope='OBSERVED_NATIVE_IMPACT_INSPECTION_DEVELOPMENT_PROGRESS',
            limitations=['Exact direct observed registered-materialization consumers at one cut, with optional registered-relation comparison; affected development evidence, not clean qualification',
                         'Relations annotate included/excluded/revision-mismatched observed edges and confer no repair/execution/reuse authority; no cross-coordinate execution or transitive impact claim',
                         'Native cardinality controls isolate reduced row projections from ordinary enclosing cache capacity; measured one-short/zero work controls retain their aggregate-operation meaning',
                         'No selective execution/reuse, full task/G2/profile/performance or release approval'])
    if args.workflow_selection:
        receipt.update(workflow_selection=True, scope='NATIVE_WORKFLOW_SELECTION_DEVELOPMENT_PROGRESS',
            limitations=['Native explicit task/port roots with DATA/CONTROL ancestor closure and whole-task sibling/resource/effect footprints; Python/YAML/SDK affected development evidence, not clean qualification',
                         'Required workflow-selection:1 and explicit TASK_ANCESTOR_CLOSED producer capture; no SQL migration or implicit cross-coordinate inputs',
                         'Synthetic controller fixture establishes exact/one-short prewrite preparation budget for that fixture, not final-response exactness or general capacity',
                         'Opaque tasks remain NONCACHEABLE; no selective reuse/repair, general graph-backed authoring, full task/G2/profile/performance or release approval'])
    if args.selection_correction:
        receipt.update(selection_correction=True,scope='NATIVE_SELECTION_LIFECYCLE_CORRECTION_DEVELOPMENT_PROGRESS',
            limitations=['Verified deterministic selector rejection/correction/replay and literal CLI option values; source-rejection:1 retains genuine uncertain-operation fences',
                         'Journal metadata moves avoid redundant sizing; bounded capacity observation improves20to32 but doesnotrestore70 orqualifyscale; LF-T044/LF-DX027 retain the exit obligation',
                          'No numerical-limit increase, store migration, opaque reuse, whole G2/task/profile/performance or release approval'])
    if args.workflow_reuse:
        receipt.update(workflow_reuse=True,scope='NATIVE_PURE_JSON_GROUP_REUSE_DEVELOPMENT_PROGRESS',
            limitations=['Explicit trusted pure JSON whole-selected-group replacement; exact full-definition/environment/source/coordinate/request key, original execution provenance and current authorization/availability checks',
                         'Seven-request same-workspace regression and enclosing pre-workflow refusal/correction/replay/subsequent-use controls; finite operation limits remain capacity boundaries',
                         'Opaque tasks remain NONCACHEABLE; no partial per-output incremental repair, whole G2/task/profile/performance or release approval',
                         'LF-T044/LF-DX027 publication70/history/cache-pressure obligation remains open independently'])
    if args.graph_assets:
        receipt.update(graph_assets=True,scope='NATIVE_SINGLE_EXPORT_GRAPH_ASSET_DEVELOPMENT_PROGRESS',
            limitations=['LF-DX007 bounded composition via existing native task/asset IR; Python/prepared YAML factories export one existing task output, retaining all added ancestor calls, control effects and terminal siblings',
                         'Caught construction refusal rolls back declaration state and invalidates leaked concrete references; uncaught builder/native graph rejection remains recovery-fenced, not generally corrected by a fresh request',
                         'Single export only; transparent nested re-export, graph-level transitive logical lineage and graph-entry barriers remain outside this increment',
                         'No repair/typed-axis/fine-grained reuse, whole LF-DX007/G2/task/profile/release or publication70 capacity approval'])
    if args.builder_recovery:
        receipt.update(builder_recovery=True,scope='OBSERVED_NATIVE_BUILDER_REJECTION_RECOVERY_DEVELOPMENT_PROGRESS',
            limitations=['Qualified public builder/native validation rejection plus successful normal supervisor exit; immutable failed SOURCE construction disposition, not successful Definition or arbitrary crash recovery',
                         'Missing EOF/nonzero or unclassified exit/protocol failure/pending output/active work/stale ownership remain fenced; external construction effects stay NOT_RECONCILED',
                         'Required builder-rejection:1 matched readers, no SQL migration or retroactive retirement of old unfinished operations; finite retirement budgets can still refuse',
                         'LF-T044/LF-DX027 publication70 and full G2/task/profile/platform/release obligations remain open'])
    if args.graph_multi_assets:
        receipt.update(graph_multi_assets=True,scope='NATIVE_SHARED_TERMINAL_MULTI_ASSET_GRAPH_DEVELOPMENT_PROGRESS',
            limitations=['LF-DX007 bounded named exports of distinct ports of one real terminal computation; existing native sibling/ancestor/effect footprints, no multi-terminal execution-group selection',
                         'Public Python/prepared YAML lowering, exact capture, existing eligible reuse and observed-rejection lifecycle; no recovery widening or native/schema/profile/accounting change',
                         'Original4146-byte prepared CONTROL project legitimately exceeds4096source capture; retained pre-admission refusal/continued-use control doesnotqualify that input as executable',
                         'Terminal logical-lineage/ordering and all LF-T044/LF-DX027 publication70, repair, typed-axis, fine-grained reuse, full-task/G2/platform/release gates remain open'])
    if args.virtual_resolution:
        receipt.update(virtual_resolution=True,scope='REGISTERED_VIRTUAL_BINDING_RESOLUTION_DEVELOPMENT_PROGRESS',
            limitations=['LF-DX006 passive exact registered binding/alias meaning at one snapshot; DECLARATION_ONLY, no latest materialization, expression evaluation, external I/O or fabricated result',
                         'Coordinates remain explicitly declared at every hop; partition translation, expiry and physical availability are NOT_EVALUATED, not inferred equivalence or current data validation',
                         'Full closure/owner/cut/deadline/inherited work/final response bounds retained; no new record semantic, SQL, numerical limit or recovery policy',
                         'LF-T044/LF-DX027 publication70/history capacity, external/virtual authoring/execution, repair, typed axes, fine-grained reuse and full project/task/release gates remain open'])
    if args.alias_declaration:
        receipt.update(alias_declaration=True,scope='NATIVE_EXACT_BINDING_ALIAS_DECLARATION_DEVELOPMENT_PROGRESS',
            limitations=['LF-DX006 fixed four ordinary registry registrations, independently fenced and metered; interruption can retain legitimate metadata prefixes',
                         'Key-only prefix does not reserve target; definition binds exact target. Successful replay validates original receipt and immutable births without opening a writer',
                         'Inherited scope/coordinate, no materialization, execution, check, publication, remote read or view evaluation authority',
                         'General SDK/YAML virtual authoring/execution, publication70/history capacity and full task/G2/profile/platform/release gates remain open'])
    if args.sdk_asset_client:
        receipt.update(sdk_asset_client=True,scope='THIN_SDK_NATIVE_ASSET_METADATA_DEVELOPMENT_PROGRESS',
            limitations=['LF-DX006 thin installed/bundled Python exact alias declaration and passive binding resolution over existing native commands; one literal-argv invocation, no retries or client validation/publication authority',
                         'Private temporary JSON transport is cleaned on every outcome; timeout may leave native committed prefixes and caller-supplied parent intent enables deliberate resume',
                         'Envelope invocation ID differs from durable receipt intent; native failures remain unchanged and malformed/mismatched responses raise INVALID_NATIVE_RESPONSE',
                         'General external/virtual Python/YAML authoring/execution, publication70/history capacity and full task/G2/profile/platform/release gates remain open'])
    if args.command_result_contract:
        receipt.update(command_result_contract=True,scope='NATIVE_COMMAND_RESULT_CONTRACT_RECONCILIATION_PROGRESS',
            limitations=['Existing wire-schema reconciliation only: run/FAILED/EXECUTION_FAILED with execution FAILED may retain object domain data; ordinary errors retain null data and successful inspection preserves domain outcomes independently',
                         'Actual failed-run/correction/source-free inspect/replay/collision and retained full-envelope corpus controls; no native/runtime/SDK/SQL/profile/pin/limit change',
                         'Schema-focused affected integration, not a rerun of unchanged native suites, clean qualification, full task/G2/profile/platform/release or publication70 capacity approval'])
    if args.external_declaration:
        receipt.update(external_declaration=True,scope='NATIVE_EXTERNAL_ASSET_DECLARATION_DEVELOPMENT_PROGRESS',
            limitations=['LF-DX006 derives four ordinary immutable registry records with explicit ExternalDataRef strengths and prewrite scope/native-Result/partition membership checks; no external read, provider operation, Result or materialization creation',
                         'Shared fixed-four preparation preserves alias API/child identity/birth and receipt proof; independently fenced registrations may retain legitimate prefixes, with coordinate values unreserved until binding commit',
                         'Schema/observation/read-contract IDs retain existing model-level checks, not stronger registered evidence or physical pinning proof; availability/expiry/checks/publication remain unevaluated or not run',
                         'General external/virtual Python/YAML authoring/execution, repair/typed axes/fine-grained reuse, publication70/history capacity and full task/G2/platform/release gates remain open'])
    if args.sdk_external_client:
        receipt.update(sdk_external_client=True,scope='THIN_SDK_NATIVE_EXTERNAL_DECLARATION_DEVELOPMENT_PROGRESS',
            limitations=['LF-DX006 thin Python external declaration over existing native command, shared one-invocation transport/receipt checks with alias, no retries or client registry/credential/read authority',
                         'Reference fields pass through without nested defaults; native validates scope/reference/partition/native-Result meaning. Correlation uses actual serialized submission, not caller dictionaries after invocation',
                         'Private transport cleanup covers native failure, malformed response, process-start failure, timeout and serialization errors; caller-supplied intent supports deliberate native prefix resume',
                         'General external/virtual Python/YAML graph authoring/execution, qualified physical reads/checks, repair/typed axes/fine-grained reuse, publication70 capacity and full task/G2/profile/platform/release gates remain open'])
    if args.task_failure_diagnostics:
        receipt.update(task_failure_diagnostics=True,scope='RF_A08_A29_FAILURE_DIAGNOSTICS_AND_FRONTEND_PARITY_PROGRESS',
            limitations=['Original RF-A08 scoped closure: bounded ordinary worker-reported builtin exception label/callable-module coordinates, source-free inspect/replay, contract/protocol distinction and credential-context fixed suppression; no arbitrary exception text/tracebacks/locals',
                         'Native runtime and store validate privacy/source/shape before completion digest/persistence; required task-completion:3, matched readers, no SQL migration or fabricated recovery',
                         'Dependency-selected worker/SOURCE/privacy/output/prepared/sealed-SDK/store/import integration and native suites, not an automatically accumulated feature campaign',
                         'Joined RF-A29 task-only/asset-backed Python/YAML matrix compares native Plans/dependencies/check verdicts/failures/source-free explanations under one profile; source/request/expiry identities and verified birth sequences retain their own provenance',
                         'G2 remaining original finding witnesses and explicit publication70 obligation stay open; whole-task/project/profile/platform/legal/distribution/release completion is separate'])
    if args.ordinary_external_operations:
        receipt.update(ordinary_external_operations=True,scope='RF_A10_ORDINARY_HTTP_AND_SQL_CONFORMANCE',
            unchanged_product_baseline='qualification/progress/LF-T011/task-failure-and-frontend-parity-development-v1/source-manifest.json',
            limitations=['Original RF-A10 ordinary prepared urllib HTTP retrieval and sqlite3 read-only aggregation through unchanged generic model/store/scheduler; no provider descriptor, catalogue, registry, special controller or alternate executor',
                         'Actual503/read-only UPDATE failures, corrected native results, unavailable-input/service/database replay, private grant/policy boundaries and honest pending-SOURCE fence; no external immutable snapshot or reconciled effects claim',
                         'Product is byte-identical to accepted native baseline; dependency-selected native integration/prepared/private/sealedSDK checks, not repeated unchanged Rust or accumulated feature campaigns',
                         'RF-A24 bounded archive/owned-path evidence is separately reviewed; other original G2 dispositions and publication70/history/capacity remain intact; no release or whole-task completion'])
    if args.provider_frontend_mechanism:
        receipt.update(provider_frontend_mechanism=True,scope='RF_A11_EXPLICIT_PROVIDER_FRONTEND_AND_INSPECTION_CONFORMANCE',
            unchanged_product_baseline='qualification/progress/LF-T011/task-failure-and-frontend-parity-development-v1/source-manifest.json',
            limitations=['Original RF-A11 Python/YAML public graph factory normalizes to the same actual provider terminal and retains its complete ports/implementation identities; factory is construction-only, not an ordinary execution disguise',
                         'Public source-free inspection correlates selected resource descriptor ABI/artifact/executor with provider observation; reserved ordinary module/callable names grant no provider authority',
                         'Existing optional provider, graph, prepared SDK and native frontend paths only; unchanged product, no new grammar/catalogue/controller/dispatch and no repeated unchanged Rust suites',
                          'Provider reports stay opaque/unverified and are not native validation/publication; remaining G2 findings and publication70 retain their scope, no whole-task/release completion'])
    if args.verification_cost:
        receipt.update(verification_cost=True,scope='RF_A16_STREAMING_IMAGE_VERIFICATION_AFFECTED_PROGRESS',
            limitations=['Prepared Linux native image streaming correction; complete byte verification, original cap and permission/descriptor checks retained without a cache',
                          'Allocation/read/build/startup measurements live in the separately source-bound observer experiment; this packet verifies affected execution and substitution/stale-owner gates',
                          'Remaining original G2, publication70, whole-task/profile/platform/performance and release obligations remain separate'])
    if args.authoring_budget:
        receipt.update(authoring_budget=True,scope='RF_A17_PROFILE_BOUND_AUTHORING_PREREQUISITE_PROGRESS',
            limitations=['Native-selected invocation graph budget is installed before project execution; standalone1024 defaults and all unrelated numeric bounds remain',
                          'Small real native exact/refusal/replay, aggregate draft accounting and independent native over-limit refusal; above1024 unit case is construction-only',
                          'No transfer/frame/total/store/profile limit increased; fullscale public transfer/dense-output/store witnesses remain RF-A17 OPEN',
                          'No whole-task/G2/scale/platform/profile/performance or release qualification'])
    if args.candidate_overflow:
        receipt.update(candidate_overflow=True,scope='RF_A17_KNOWN_CANDIDATE_CAPACITY_REFUSAL_PROGRESS',
            limitations=['Existing numerical preflight capacity failures use the existing bound authoring rejection; actual sends, arbitrary protocol errors and incomplete/nonzero exits do not qualify recovery',
                          'Exact/refusal validator/frame/aggregate and actual overflow/correction/source-free replay/continued-use controls; observed construction side effects stay NOT_RECONCILED',
                          'No native writer/SQL/schema/semantic/profile/numerical-limit change; candidate transfer and store capacity/full-scale RF-A17 remain OPEN',
                          'Copied observer computes representation sizes before original refusal; measured store expression is conservative preflight, not physical writes or minimum required storage'])
    if args.candidate_slot:
        receipt.update(candidate_slot=True,scope='RF_A17_NATIVE_OWNED_CANDIDATE_SLOT_PROGRESS',
            limitations=['Native-owned sealed output slot carries complete candidate payload under independently derived profile bytes/depth/key-inclusive nodes/integer bounds; inline control caps unchanged',
                          'Payload bytes use a separately admitted bulk lane, not the control aggregate; memory/8 is an admission heuristic, not hard memory containment or qualified RSS',
                          'Public12/16/100 and prepared candidates reach native validation then existing store refusal; cycle and integrity negatives exercise distinct native gates',
                          'Descriptor-disabled inline controls are compile-only at live_descriptors1; genuine bulk overflow retains corrected-run/source-free replay/ordinary-use journey',
                          'Store representation/commit capacity, full-scale RF-A17, whole task/G2/profile/platform/performance/release remain OPEN'])
    if args.construction_members:
        receipt.update(construction_members=True,scope='RF_A17_CONSTRUCTION_MEMBER_REFERENCES_PROGRESS',
            limitations=['Required construction-members:1; three compact durable copies plus unchanged full logical row and existing immutable members in one transaction; SQL and numerical limits unchanged',
                          'Exact/one-short transaction and late-row abort, projection/history/member/receipt corruption and expanded-copy work controls; public8/12/16 and dense128 commit/source-free replay',
                          'Matched previous/current readers and stores with symmetric crossed-contract refusal; old binary is reused from its SHA-bound accepted archive, no migration/reseal',
                          '100tasks and full-scale public transfer/commit/inspection still hit retained limits; no whole-task/G2/clean/profile/performance or release qualification'])
    if args.store_phases:
        receipt.update(store_phases=True,scope='RF_A03_CRITICAL_STORE_PHASE_AND_STAGE_FAULT_PROGRESS',
            limitations=['Local chronological phase annotations and named reached-stage map; no transaction/receipt/SQL/limit/semantic production behavior change',
                          'Own-child syscall EIO/ENOSPC and process death are development faults, not power-loss/device-full/profile qualification',
                          'Native source/completion late-SQL fixtures use controller-synthetic process evidence; actual post-install producer/WAL/ACK controls are separate',
                          'Postcommit errors may leave durable receipts; capability drop closes descriptors and does not delete orphan/staged evidence',
                          'Original finding review, whole owning-task/G2, publication70/platform/performance/release obligations remain separate'])
    if args.typed_frontier:
        receipt.update(typed_frontier=True,scope='RF_A02_VALIDATED_COMPLETION_AND_GOAL_PRESENCE_PREREQUISITES',
            limitations=['Private typed terminal completion and dependency projection precedes pure frontier transitions; it is not provenance or permission authority',
                          'Valid SUCCEEDED/FAILED/REUSED and COMPLETE/MISSING/NOT_RUN states retained, explicit PRESENTnull/ABSENT, malformed missing/null fields refuse',
                          'Added proportional completion admission work remains inside unchanged inherited limits; wire/storage/reason semantics unchanged for valid inputs',
                           'RF-A02 remains PARTIAL on runtime progress/remaining-command/scope/finalization/planning seams; no whole-task/G2/profile/performance/release closure'])
    if args.dispatch_references:
        receipt.update(dispatch_references=True,scope='RF_A02_VALIDATED_RUNTIME_DISPATCH_REFERENCES_PREREQUISITE')
        receipt['limitations'] += [
            'Borrowed input-reference projection runs after resource fit and before environment observation/admission; store owns Result grammar/provenance/permission',
            'Canonical binding preflight allocates under representation limits before the runtime-local work debit; allowance resets per dispatch and is not inherited store accounting',
            'Nonempty Result references are not full identifier/provenance proofs; no hard memory/deadline interruption or fully typed progress claim']
    if args.finalization_summary:
        receipt.update(finalization_summary=True,scope='RF_A02_TYPED_FRONTIER_FINALIZATION_SUMMARY_PREREQUISITE')
        receipt['limitations'] += [
            'Immutable FrontierSummary derives all supplied completion success during existing admission, not selected-task coverage or workflow success authority',
            'Store retains reservation/sequence/task-count/blocked/requested-port/provenance checks; empty or partial successful maps alone do not permit finalization',
            'Tuple APIs move the same vectors without reparse or added charge stream; transaction-byte boundary evidence remains distinct from parser-work controls']
    if args.rf_a02_closure:
        receipt.update(rf_a02_closure_candidate=True,scope='RF_A02_INTEGRATED_ORIGINAL_CRITERION_CLOSURE_CANDIDATE')
        receipt['limitations'] += [
            'Native planning and reconstruction consume borrowed typed units/dependencies/reasons/resolution; legacy raw callback is passive validated emission only',
            'Closure requires independent review of the finite transition inventory, public wire/reason/outcome witnesses and predecessor capacity evidence; helper PASS alone is insufficient',
            'rf-a02-capacity-v2 compares 16 finite public configurations plus fixed-input work and a local parser boundary, not general usable capacity/profile/performance qualification']
    if args.prepared_native:
        receipt.update(prepared_native=True,scope='RF_A06_PREPARED_NATIVE_DEVELOPMENT_CANDIDATE',
            native_fixture=[item.receipt_record() for item in native_inputs],
            limitations=['Prepared Linux/x86-64 4KiB-page CPython dependency-module subset; source/member/default ceilings unchanged, explicit candidate source profile recorded by native suite',
                         'Native controller admits metadata/count/digests/descriptors; post-permission Python checks runtime ELF mappings and standard loading, not arbitrary native-code safety',
                         'Local derivative wheel from RECORD-verified third-party bytes is not the upstream ZIP, production dependency pin or distribution clearance',
                         'Explicit offline dependency installation and prepared-source/interpreter-alias relocation are not full OS runtime relocation or product distributable-installer qualification',
                         'Framework descriptor admission and process-exit cleanup are not OS-wide descriptor ceilings or context-exit native unload',
                         'prepared-python:2 explicitly fences unmatched readers; no SQL migration or silent record/workspace format reinterpretation',
                         'RF-A06 closure requires original-criterion independent source/evidence review; no whole-task/G2/profile/performance/release closure'])
    if args.frontier_scaling:
        directory=ROOT/'qualification/progress/LF-T014/frontier-scaling-v3'
        receipt.update(frontier_scaling=True,scope='RF_A14_FRONTIER_SCALING_DEVELOPMENT_CANDIDATE',
            scaling_evidence=[dict(path=str(path.relative_to(ROOT)),sha256=sha(path),size_bytes=path.stat().st_size)
                              for path in (directory/'receipt.json',directory/'analysis.json',directory/'inheritance.json')],
            limitations=['Shipping product unchanged from accepted A06; owned observation copies count structural work, uninstrumented release function supplies per-call timing',
                         'Small selection grows input task indexing with E=0; full-input scans and repeated invocation reconstruction are not delta-only scheduling',
                         'Plan reasons are the exposed selection contract, not invented frontier blocked-cause reasons; public selected execution controls are separate from passive Plan probes',
                         'V2 timing source/profile/CPU0/calibration/dispersion are retained; V3 later host-load metadata is not contemporaneous timing metadata',
                         'Finite qualified local timing is not profile promotion, p95, whole-engine latency scaling or whole-task/G2/release qualification'])
    if args.algorithm_tradeoffs:
        directory=ROOT/'qualification/progress/LF-DX012/algorithm-tradeoffs-v1'
        receipt.update(algorithm_tradeoffs=True,scope='RF_A20_ALGORITHM_REFERENCE_ORIGINAL_CRITERION_CANDIDATE',
            reference_evidence=[dict(path=str(path.relative_to(ROOT)),sha256=sha(path),size_bytes=path.stat().st_size)
                                for path in (directory/'receipt.json',directory/'analysis.json',directory/'complete-output-verification.json')],
            limitations=['Current native algorithms compared with independent complete references plus analytical alternatives; no new production algorithm or competing authority',
                         'Map preparation stats are not full native publication cost; h may reach K-1 and comb update can exceed flat-value bytes',
                         'Sparse relation correction impact scans all E and can have quadratic vector movement; preview/observed impact is not repair authorization',
                         'PinnedCalendar preserves known-empty versus horizon/unspecified refusal; no temporal truth/readiness/completeness engine is claimed',
                         'Shared invariant uses actual native publication CAS/check/membership consumer, not pure arithmetic alone; shared PostgreSQL remains separate',
                         'Publication70/history/current-proof/cache-pressure remains OPEN; no inherited historical measurement is silently promoted to current capacity',
                         'Original RF-A20 closure requires independent source/evidence review; no whole-task/G2/profile/performance/release qualification'])
    if args.credential_contracts:
        receipt.update(credential_contracts=True,scope='TRUSTED_CREDENTIAL_DRIVER_INTEGRATION_PROGRESS',whole_LF_DX005_qualified=False,
            limitations=['Native trusted HTTP version-read integration with controller-attested private screening; hostile native controller code is outside this assurance boundary',
                         'No real-provider/HTTPS, full allocator/TLS/aggregate-memory qualification, general secret-taint detection or clean task/release exit'])
    if args.sdk_bundle:
        receipt.update(scope='SDK_BUNDLE_MODEL_LOADER_HANDLE_PROGRESS',whole_LF_DX003_qualified=False,
            limitations=['Package loader/handle and public native builder/task candidate; complete task/support qualification and independent exit review remain incomplete',
                         'One Linux sealed-handle candidate, not a portable profile or release qualification'])
    if args.output_sets:
        receipt.update(scope='SHARED_OUTPUT_SET_PROGRESS',whole_LF_DX004_qualified=False,
            limitations=['Shared scalar/file projection, multi-scalar/file/optional and zero-output execution; complete task-exit qualification remains open',
                        'One local candidate; no task-exit or whole joined-workload/release qualification'])
    if args.g1_recovery:
        receipt.update(g1_recovery=True, scope='SDK_FIRST_G1_FOUNDATION_VERIFICATION',
                       limitations=['Prepared Linux/Python pure-Python/ZIP-compatible candidate; broader native-extension, namespace and installation profiles remain open',
                                    'Independent critical review and G1 readiness are separate from recorder checks; full LF-T011/LF-DX005/workload/release exits are not implied',
                                    'Trusted ordinary-Python policy is not arbitrary-code non-exfiltration or complete allocator/aggregate-memory qualification'])
    if args.input_scopes:
        receipt.update(schema_version=2,input_scopes_version=source['schema_version'],run_mode=selected_mode,
            source_files=len(set().union(*(source[scope]['files'] for scope in ('product','verification','control')))),
            input_scope_sha256={scope:source[scope]['sha256'] for scope in ('product','verification','control')},
            source_drift=source_drift, final_git_identity=final_identity,
            clean_build_directory=selected_mode!='developer',cargo_incremental=selected_mode=='developer',
            initial_source_status=initial_status,final_source_status=final_status,
            clean_git_qualification=selected_mode=='qualification' and passed)
        if selected_mode=='qualification':receipt['scope']='CLEAN_SOURCE_NATIVE_GRAPH_VERIFICATION'
    (out/'receipt.json').write_text(json.dumps(receipt,indent=2)+'\n');print(json.dumps(dict(out=str(out.relative_to(ROOT)),checks_passed=passed,source_sha256=receipt['source_sha256'])));return 0 if passed else 1


if __name__=='__main__':raise SystemExit(main())
