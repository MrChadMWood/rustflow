#!/usr/bin/env python3
"""Capture implemented slice checks with exact source binding, not whole-case PASS."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys

from dependencies import sha
from project import local_path
from record_support import historical_exit

ROOT = Path(__file__).resolve().parents[1]
SLICE_TESTS = {'LF-T003': 'test_identity_cli.py', 'LF-T004': 'test_history_cli.py', 'LF-T005': 'test_store_cli.py',
               'LF-T006': 'crates/flow-runtime/tests/ipc.rs','LF-T007':'test_managed_output.py','LF-T008':'test_source_cli.py','LF-T009':'test_config_cli.py','LF-T010':'test_frontend_cli.py'}
GATE_BINARIES=('gated_command','python_bootstrap','trusted_builder','task_context','sibling_workers',
    'environment_registry','plan_context','source_capture','compile_approval','execution_policy')
GATE_PACKETS={'gate_boundaries':'RUSTFLOW_GATE_EVIDENCE','store_boundaries':'RUSTFLOW_TEST_EVIDENCE',
    'environment_metadata_boundaries':'RUSTFLOW_ENVIRONMENT_EVIDENCE','plan_context_boundaries':'RUSTFLOW_PLAN_EVIDENCE',
    'source_capture_boundaries':'RUSTFLOW_SOURCE_EVIDENCE','trusted_builder_boundaries':'RUSTFLOW_BUILDER_EVIDENCE',
    'execution_policy_boundaries':'RUSTFLOW_POLICY_EVIDENCE'}
# Recorded-cut inputs: the current fixed runtime pin is not historical evidence.
GATE_INPUTS=('qualification/candidates/native-startup/workspace-inventory.json','docs/dependencies/native-policy.json',
    'profiles/candidates/builder-linux.json','profiles/candidates/gate-linux.json','contracts/namespace-helper.json',
    'contracts/python-bootstrap-interpreter.json','contracts/python-bootstrap-location.json','contracts/python-builder-interpreter.json',
    'tools/tests/test_gate.py','tools/tests/test_trusted_builder.py','crates/flow-runtime/tests/ipc.rs',
    'qualification/reviews/LF-T006/candidate-slice-review.md','qualification/reviews/LF-T006/frame-budget-review.md',
    'qualification/reviews/LF-T006/literal-task-frame-review.md','qualification/reviews/LF-T006/task-exit-audit.md')
GATE_REQUIRED_CASES={
    'test_no_body_before_committed_permission_then_literal_argv',
    'test_owner_death_in_spawn_registration_gap_never_runs_body',
    'test_owner_death_before_permission_never_runs_body',
    'test_owner_death_after_release_stops_entire_live_tree',
    'test_isolated_interpreter_skips_real_startup_hooks',
    'test_native_python_accept_is_not_task_permission_and_owner_loss_stops_worker',
    'test_real_sibling_forgery_cannot_complete_the_other_workers_task',
    'test_unobserved_log_quiescence_reports_unresolved_and_retains_reservation',
    'test_native_builder_partial_frame_budget_prevents_source_import',
    'test_literal_task_oversized_partial_header_rejects_without_waiting_for_body'}


def gate_packet_errors(packets,suite):
    errors=['MISSING_NATIVE_PACKET:'+name for name in GATE_PACKETS if name not in packets]
    if (not isinstance(suite,dict) or suite.get('status')!='PASS'
        or type(suite.get('tests_run')) is not int or suite['tests_run']<=0
        or any(type(suite.get(name)) is not int or suite[name]!=0 for name in ('failures','errors','skips'))):
        errors.append('NATIVE_SUITE_NOT_COMPLETE')
    cases=set()
    def collect(value):
        if isinstance(value,dict):
            if isinstance(value.get('case'),str):cases.add(value['case'].rsplit('.',1)[-1])
            for item in value.values():collect(item)
        elif isinstance(value,list):
            for item in value:collect(item)
    for packet in packets.values():collect(packet)
    errors.extend('MISSING_SLICE_ORACLE:'+name for name in sorted(GATE_REQUIRED_CASES-cases))
    return errors


def unexpected_entries(entries,allow_untracked_loop_state):
    # Deliberately retain the existing strict clean-source rule. In particular,
    # staged/tracked loop files are not exempted by the untracked-only option.
    return [entry for entry in entries if not (allow_untracked_loop_state and entry.startswith('?? .opencode/opencode-loop/'))]


def prepare_target(root):
    target=local_path(root,'target')
    target.mkdir(mode=0o700,exist_ok=True)
    return target


def gate_exit_recipe(revision):
    commands=[
        [sys.executable,'-B','tools/dependencies.py','check',GATE_INPUTS[0],'--manifest','Cargo.toml','--policy','docs/dependencies/native-policy.json'],
        ['cargo','fmt','--all','--','--check'],
        ['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','tools/project.py','test-tools'],
        [sys.executable,'-B','tools/project.py','test-baseline'],
        [sys.executable,'-B','tools/project.py','verify']]
    return {'profile_path':'profiles/candidates/builder-linux.json','inventory_path':GATE_INPUTS[0],
        'profile_name':'literal-task-linux-candidate','commands':commands,
        'out_path':f'qualification/tasks/LF-T006/{revision[:12]}/literal-task-linux-candidate',
        'required_binaries':list(GATE_BINARIES),'required_native_packets':list(GATE_PACKETS),
        'required_slice_oracles':sorted(GATE_REQUIRED_CASES)}


def gate_exit_readiness(revision,entries,allow_untracked_loop_state):
    plan=gate_exit_recipe(revision);references=[];errors=[]
    for name in GATE_INPUTS:
        path=local_path(ROOT,name)
        if not path.is_file():errors.append('MISSING_INPUT:'+name);continue
        references.append({'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size})
    if (ROOT/plan['out_path']).exists():errors.append('EXIT_EVIDENCE_ALREADY_EXISTS')
    unexpected=unexpected_entries(entries,allow_untracked_loop_state)
    return dict(plan,scope='TASK_EXIT_READINESS_ONLY',task_id='LF-T006',source_revision=revision,
        status='BLOCKED' if unexpected or errors else 'READY_TO_EXECUTE_CHECKS',
        task_exit_recorded=False,product_qualification=False,input_errors=errors,inputs=references,
        unexpected_tree_entries=unexpected[:32],unexpected_tree_entry_count=len(unexpected),
        tree_entries_truncated=len(unexpected)>32,
        unexpected_tree_entries_sha256=hashlib.sha256(json.dumps(unexpected,separators=(',',':')).encode()).hexdigest())


def archive_binary(binary, name='flow'):
    binary = local_path(ROOT, binary.relative_to(ROOT).as_posix())
    digest = sha(binary)
    destination = local_path(ROOT, f'qualification/raw/builds/{digest}/{name}')
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists():
        shutil.copyfile(binary, destination)
    if sha(destination) != digest:
        raise ValueError('Retained binary differs from its content identity')
    return {'path': destination.relative_to(ROOT).as_posix(), 'sha256': digest,
            'size_bytes': destination.stat().st_size}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('task', choices=SLICE_TESTS)
    parser.add_argument('--allow-untracked-loop-state', action='store_true',
                         help='record and exclude only untracked .opencode/opencode-loop/ state, never product changes')
    parser.add_argument('--task-exit',action='store_true',help='LF-T006 through LF-T010 complete candidate slice recipe; requires a clean source checkpoint')
    parser.add_argument('--plan',action='store_true',help='read-only --task-exit readiness, never execute tests or write a receipt')
    args = parser.parse_args()
    if args.task_exit and args.task not in ('LF-T006','LF-T007','LF-T008','LF-T009','LF-T010') or args.plan and not args.task_exit:
        parser.error('--task-exit applies only to LF-T006 through LF-T010; --plan requires --task-exit')
    if args.task=='LF-T007' and not args.task_exit:parser.error('LF-T007 requires --task-exit')
    if args.task=='LF-T008' and not args.task_exit:parser.error('LF-T008 requires --task-exit')
    if args.task=='LF-T009' and not args.task_exit:parser.error('LF-T009 requires --task-exit')
    if args.task=='LF-T009' and args.allow_untracked_loop_state:parser.error('LF-T009 requires a fully clean source including untracked harness state')
    if args.task=='LF-T010' and (not args.task_exit or args.allow_untracked_loop_state):parser.error('LF-T010 requires --task-exit and fully clean source, including harness state')
    return historical_exit(args.task)


if __name__ == '__main__':
    raise SystemExit(main())
