"""Input routing for the exact native controls selected by project.py."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile


NATIVE2 = ('INDEPENDENT_NATIVE2_FIXTURE', 'INDEPENDENT_NATIVE2_PROFILE')
LAUNCH = ('LAUNCH_CONTROL_FIXTURE', 'LAUNCH_CONTROL_PROFILE')
ARCHIVE = ('FLOW_ARCHIVE_TEST_PYTHON',)
TASK_LOG_V1 = ('FLOW_TASK_LOGS_V1_READER', 'FLOW_TASK_LOGS_V1_WORKSPACE')
ARCHIVE_100K = ('FLOW_ARCHIVE_100K_FIXTURE',)
COMPLETENESS_100K = ('FLOW_COMPLETENESS_100K_FIXTURE',)
REPAIR = ('FLOW_REPAIR_FIXTURE',)
CASES: dict[str, tuple[str, ...]] = {}
SPECIALIZED_TARGETS: dict[str, tuple[str, str]] = {}


def register(module: str, inputs: tuple[str, ...], methods: str) -> None:
    for method in methods.split():
        case = f'workspace::{module}::{method}'
        if case in CASES:
            raise ValueError(f'Duplicate native case: {case}')
        CASES[case] = inputs


register('independent_native2_controls', NATIVE2, '''
    dependency_current_exact_native_selection dependency_all_effective_profile_fields
    dependency_connection_and_later_operation dependency_rollback_same_cut_changes
    dependency_external_data_version_same_cut dependency_native_selected_command_substitution
    public_exact_receipt public_absent_after_full_proof public_later_allocation_slot_wrong_workflow
    public_binding_wrong_cohort held_selected_membership_late_slot_promotion_barrier
    held_same_size_mutation held_content_replacement held_truncation fresh_samebytes_replacement
''')
register('independent_native2_controls', (*NATIVE2, 'INDEPENDENT_NATIVE2_OTHER_ROOT'),
         'dependency_actual_other_root_database')
register('runtime_admissions::independent_launch_controls', LAUNCH, '''
    historical_pristine_reload_exact_body persisted_admission_copy_and_metadata_matrix
    persisted_launch_request_digest_join persisted_resource_copy_mismatch
    admitted_history_origin_same_id_offered_profile admitted_history_origin_sql_rollback
    historical_reload_physical_same_size_mutation historical_reload_physical_secure_replacement
    historical_reload_physical_truncation historical_reload_physical_fresh_same_bytes
''')
register('runtime_admissions::independent_launch_controls', (*LAUNCH, 'LAUNCH_CONTROL_OTHER_ROOT'),
         'admitted_history_origin_root_connection_finished_operation')
register('runtime_admissions::handoff_controls', LAUNCH, '''
    native_admission_handoff_binds_every_token_field_and_full_profile
    native_admission_handoff_rejects_same_cut_rollback_and_finished_operation
    native_raw_admission_handoff_preserves_data_debits_and_origin_refusals
    native_file_launch_lookup_reports_same_operation_work_cost
''')
register('runtime_admissions::finish_controls', LAUNCH,
         'native_mapped_completion_uses_raw_direct_finish_and_preserves_exact_receipt')
register('runtime_workers::raw_read::tests', LAUNCH,
         'native_worker_raw_and_value_reads_share_sql_and_permission_gates')
register('author_launch_derivation_controls', LAUNCH, 'native_construction_derivation_compares_callable_and_outputs')
register('archive_inventory::tests', ARCHIVE, '''
    running_cut_ignores_later_terminal_and_refuses_corrupt_old_reference
    existing_200k_profile_preserves_running_cut_and_guard_lifetime
''')
register('archive_inventory::tests', ('FLOW_ARCHIVE_INVENTORY_FIXTURE',),
         'composed_archive_inventory_requires_fact_projection_and_record_closure')
register('task_logs::tests', TASK_LOG_V1,
         'native_v1_compatibility_v2_binding_duplicates_stale_inventory_and_shared_quota')


def register_fixture(prefix, inputs, methods, target='store'):
    for method in methods.split():
        case = f'{prefix}::{method}'
        if case in CASES:
            raise ValueError(f'Duplicate native case: {case}')
        CASES[case] = inputs
        SPECIALIZED_TARGETS[case] = (target, method if target == 'inspect' else case)


register_fixture('archive', ARCHIVE_100K, '''
    mismatched_frame_size_refuses_before_member_validation
    closed_scope_refuses_branch_effect_expansion_reuse_and_absent_null_fields
    every_declared_record_domain_has_closed_payload_semantics
    injected_enospc_and_interruption_never_leave_a_complete_transport
    mandatory_metadata_and_reproduction_claims_are_checked_before_output
    resealed_required_receipt_semantics_reject_at_portable_gates
    retained_native_fixture_roundtrips_and_regenerates_escaped_report
''', 'inspect')
register_fixture('archive::portable::accounting_tests', ARCHIVE_100K, '''
    constructed_plan_keeps_envelope_and_semantic_gates
    portable_scope_never_flattens_blueprint_proof_or_ignores_required_references
    individually_valid_small_records_exhaust_one_shared_archive_gate
    retained_fixture_reports_actual_composed_portable_work
''', 'model')
register_fixture('protected_publication::tests', ARCHIVE_100K, '''
    both_formats_keep_early_open_create_callback_seal_and_sync_failures_private_with_exact_100k_archive
    whole_directory_publication_preserves_exact_bytes_and_validated_inodes_with_exact_100k_archive
    preexisting_and_last_barrier_colliders_are_never_adopted_or_removed_with_exact_100k_archive
    public_replacement_before_sync_error_preserves_replacement_and_complete_orphan_with_exact_100k_archive
''')
register_fixture('workspace::publication::completeness_tests', COMPLETENESS_100K, '''
    diagnose_complete_accepted_coverage_operation_cost
    diagnose_accepted_coverage_unrelated_history_scaling
    diagnose_accepted_coverage_publication_ancestry_scaling
''')
register_fixture('workspace::publication::repair_tests', REPAIR, '''
    accepted_member_observed_edge_cut_proof_and_joint_budget
''')

WORKSPACES = {'INDEPENDENT_NATIVE2_FIXTURE', 'INDEPENDENT_NATIVE2_OTHER_ROOT',
              'LAUNCH_CONTROL_FIXTURE', 'LAUNCH_CONTROL_OTHER_ROOT', 'FLOW_ARCHIVE_INVENTORY_FIXTURE'}
ROUTED_ENV = {name for names in CASES.values() for name in names} | {
    'FLOW_ARCHIVE_TEST_BINARY', 'FLOW_ARCHIVE_TEST_OUTPUT_ROOT', 'FLOW_REPAIR_CLI',
}
SCOPE = 'EXACT_NATIVE_FIXTURE_CONTROLS'


def resolve_inputs(required: set[str], specifications: list[str]) -> dict[str, Path]:
    artifacts = {}
    for spec in specifications:
        name, sep, path = spec.partition('=')
        if not sep or not path or name not in required or name in artifacts:
            raise ValueError(f'Unexpected, malformed or repeated native input {spec!r}')
        # Do not resolve the interpreter symlink: a venv uses its invoked path.
        artifacts[name] = Path(os.path.abspath(path))
    if missing := required - artifacts.keys():
        raise ValueError('Missing native inputs: ' + ', '.join('--input ' + name + '=PATH' for name in sorted(missing)))
    for name, path in artifacts.items():
        if name in WORKSPACES or name == 'FLOW_TASK_LOGS_V1_WORKSPACE':
            if (not path.is_dir() or path.is_symlink() or
                    any(not (path / member).is_file() or (path / member).is_symlink()
                        for member in ('format.json', 'metadata.sqlite'))):
                raise ValueError(f'{name}: expected a native workspace with format.json and metadata.sqlite: {path}')
        elif name in REPAIR:
            if (not path.is_dir() or path.is_symlink() or
                    any(not (path / member).is_file() or (path / member).is_symlink()
                        for member in ('fixture.json', 'workspace/format.json', 'workspace/metadata.sqlite'))):
                raise ValueError(f'{name}: expected a generated repair fixture directory: {path}')
        elif name in ARCHIVE:
            if not path.is_file() or not os.access(path, os.X_OK):
                raise ValueError(f'{name}: expected an executable interpreter: {path}')
        elif name == 'FLOW_TASK_LOGS_V1_READER':
            if not path.is_file() or not os.access(path, os.X_OK):
                raise ValueError(f'{name}: expected an executable predecessor reader: {path}')
        elif name in (*ARCHIVE_100K, *COMPLETENESS_100K):
            if not path.is_file() or path.is_symlink() or not os.access(path, os.R_OK):
                raise ValueError(f'{name}: expected a readable regular fixture file: {path}')
        elif not path.is_file() or not os.access(path, os.R_OK):
            raise ValueError(f'{name}: expected a readable profile file: {path}')
    for fixture, other in (('INDEPENDENT_NATIVE2_FIXTURE', 'INDEPENDENT_NATIVE2_OTHER_ROOT'),
                           ('LAUNCH_CONTROL_FIXTURE', 'LAUNCH_CONTROL_OTHER_ROOT')):
        if other in artifacts and artifacts[other].samefile(artifacts[fixture]):
            raise ValueError(f'{other}: supply a different source workspace from {fixture}')
    return artifacts


def check_workspace_members(directory: str, names: list[str]) -> set[str]:
    for name in names:
        member = Path(directory) / name
        mode = member.lstat().st_mode
        if not (stat.S_ISREG(mode) or stat.S_ISDIR(mode)):
            raise ValueError(f'Native workspace contains a symlink or special file: {member}')
    return set()


def case_environment(case: str, artifacts: dict[str, Path], scratch: Path, cli: Path | None) -> dict[str, str]:
    env = {name: value for name, value in os.environ.items() if name not in ROUTED_ENV}
    for name in CASES[case]:
        source = artifacts[name]
        target = scratch / name
        if name in WORKSPACES or name in REPAIR:
            if scratch.resolve().is_relative_to(source.resolve()):
                raise ValueError(f'{name}: temporary directory must be outside {source}')
            # Require a frozen tree of only regular files and directories.
            # copytree makes independent copies, including any WAL sidecars.
            shutil.copytree(source, target, symlinks=True, ignore=check_workspace_members)
        elif name in (*ARCHIVE, *TASK_LOG_V1, *ARCHIVE_100K, *COMPLETENESS_100K):
            # The v1 test hashes its predecessor and copies only its own
            # named, hash-bound members, not an entire historical tree.
            target = source
        else:
            shutil.copy2(source, target)
        env[name] = str(target)
    if 'FLOW_ARCHIVE_TEST_PYTHON' in CASES[case]:
        assert cli is not None
        env['FLOW_ARCHIVE_TEST_BINARY'] = str(cli)
        env['FLOW_ARCHIVE_TEST_OUTPUT_ROOT'] = str(scratch)
    if 'FLOW_REPAIR_FIXTURE' in CASES[case]:
        assert cli is not None
        env['FLOW_REPAIR_CLI'] = str(cli)
        env['FLOW_NATIVE_TEST_FIXTURE_ROOT'] = str(scratch)
    return env


def cargo_executable(root: Path, *, harness: str, flags: list[str]) -> Path:
    test = harness != 'flow'
    if harness == 'store':
        command = ['test', '-p', 'flow-store', '--lib', '--no-run']
        kind, name, source = 'lib', 'flow_store', 'crates/flow-store/src/lib.rs'
    elif harness == 'model':
        command = ['test', '-p', 'flow-model', '--lib', '--no-run']
        kind, name, source = 'lib', 'flow_model', 'crates/flow-model/src/lib.rs'
    elif harness == 'inspect':
        command = ['test', '-p', 'flow-inspect', '--test', 'archive', '--no-run']
        kind, name, source = 'test', 'archive', 'crates/flow-inspect/tests/archive.rs'
    elif harness == 'flow':
        command = ['build', '-p', 'flow-cli', '--bin', 'rflow']
        kind, name, source = 'bin', 'rflow', 'crates/flow-cli/src/main.rs'
    else:
        raise ValueError(f'Unknown native Cargo target: {harness}')
    build = subprocess.run(['cargo', *command, '--locked', '--message-format=json-render-diagnostics', *flags],
                           cwd=root, stdout=subprocess.PIPE, text=True)
    executables = []
    for line in build.stdout.splitlines():
        event = json.loads(line)
        if event['reason'] == 'compiler-message':
            print(event['message']['rendered'] or '', end='', file=sys.stderr)
        if build.returncode:
            continue
        if event['reason'] != 'compiler-artifact' or not event.get('executable'):
            continue
        target = event['target']
        if (target['kind'] == [kind] and target['name'] == name and event['profile']['test'] == test
                and Path(target['src_path']).resolve() == (root / source).resolve()):
            executables.append(Path(event['executable']).resolve(strict=True))
    if build.returncode:
        raise ValueError(f'Native build failed (exit {build.returncode}): cargo {" ".join(command + flags)}')
    if len(executables) != 1 or not os.access(executables[0], os.X_OK):
        raise ValueError(f'Expected exactly one executable from current Cargo target {source}')
    return executables[0]


def executable_identity(path: Path) -> dict[str, str]:
    with path.open('rb') as stream:
        return {'path': str(path), 'sha256': hashlib.file_digest(stream, 'sha256').hexdigest()}


def run_native_cases(root: Path, args) -> int:
    cases = args.case or (sorted(CASES) if args.list else [])
    if not cases or len(set(cases)) != len(cases):
        raise ValueError('Select exact unique native tests with --case (see test-native --list)')
    if unknown := set(cases) - CASES.keys():
        raise ValueError('Unknown exact native case: ' + ', '.join(sorted(unknown)))
    if args.list:
        if args.input:
            raise ValueError('--list does not accept --input')
        print(json.dumps({'scope': SCOPE, 'cases': {case: CASES[case] for case in cases},
                          'product_qualification': 'NOT_RUN'}, indent=2))
        return 0

    required = {name for case in cases for name in CASES[case]}
    artifacts = resolve_inputs(required, args.input)
    flags = [flag for flag, enabled in (('--offline', args.offline), ('--release', args.release)) if enabled]
    routes = {case: SPECIALIZED_TARGETS.get(case, ('store', case)) for case in cases}
    harnesses = {target: cargo_executable(root, harness=target, flags=flags)
                 for target in sorted({target for target, _ in routes.values()})}
    cli = cargo_executable(root, harness='flow', flags=flags) if required.intersection((*ARCHIVE, *REPAIR)) else None
    if required.intersection(REPAIR):
        assert cli is not None
        try:
            expected = json.loads((artifacts['FLOW_REPAIR_FIXTURE'] / 'fixture.json').read_bytes())['cli_sha256']
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise ValueError('FLOW_REPAIR_FIXTURE: invalid source-binding manifest') from error
        if not isinstance(expected, str) or expected != executable_identity(cli)['sha256']:
            raise ValueError('FLOW_REPAIR_FIXTURE: generating CLI does not match current Cargo CLI')
    print(json.dumps({'scope': SCOPE, 'cases': cases, 'cargo_flags': flags,
                      'harnesses': {name: executable_identity(path) for name, path in harnesses.items()},
                      'flow': executable_identity(cli) if cli else None,
                      'inputs': {name: str(path) for name, path in artifacts.items()},
                      'product_qualification': 'NOT_RUN'}, indent=2), flush=True)

    passed = 0
    for case in cases:
        with tempfile.TemporaryDirectory(prefix='rustflow-native-case-') as folder:
            env = case_environment(case, artifacts, Path(folder), cli)
            target, selector = routes[case]
            command = [str(harnesses[target]), '--exact', selector, '--include-ignored',
                       '--format', 'pretty', '--color', 'never']
            if case in SPECIALIZED_TARGETS:
                command.append('--show-output')
            result = subprocess.run(command, cwd=root, env=env, capture_output=True, text=True, errors='replace')
        print(result.stdout, end='', flush=True)
        print(result.stderr, end='', file=sys.stderr)
        if exact_pass(selector, result):
            passed += 1
        else:
            print(f'Native case did not pass exactly once (exit {result.returncode}): {case}', file=sys.stderr)
    print(json.dumps({'scope': SCOPE, 'status': 'PASS' if passed == len(cases) else 'INCOMPLETE_OR_FAILED',
                      'passed': passed, 'selected': len(cases), 'product_qualification': 'NOT_RUN'}))
    return 0 if passed == len(cases) else 2


def exact_pass(case: str, result: subprocess.CompletedProcess) -> bool:
    lines = result.stdout.splitlines()
    return (result.returncode == 0 and lines.count('running 1 test') == 1
            and lines.count(f'test {case} ... ok') == 1
            and re.search(r'^test result: ok\. 1 passed; 0 failed; 0 ignored;', result.stdout, re.MULTILINE) is not None)
