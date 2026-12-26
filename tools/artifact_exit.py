"""Clean LF-T007 slice recipe/admission. Not whole-case or release qualification."""
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
from dependencies import sha
from project import local_path
from record_slice import unexpected_entries
from record_support import historical_exit

ROOT=Path(__file__).resolve().parents[1]
PACKETS={'artifact_boundaries':'RUSTFLOW_ARTIFACT_EVIDENCE','output_boundaries':'RUSTFLOW_OUTPUT_EVIDENCE'}
BINARIES={'managed_blob':'debug/examples/managed_blob','managed_output':'debug/examples/managed_output','flow':'debug/rflow',
    'managed_output-release':'release/examples/managed_output','flow-release':'release/rflow'}
REQUIRED_CASES={
    'test_final_writer_mutation_cannot_install_under_the_early_digest','test_no_install_before_real_writer_quiescence',
    'test_unequal_existing_object_is_never_overwritten','test_path_symlink_replacement_after_exit_cannot_read_or_install_outside_bytes',
    'test_owner_death_after_output_intent_before_stage_retains_only_pending_metadata',
    'test_exclusive_stage_create_enospc_never_releases_producer','test_death_at_stage_create_exit_before_directory_sync_retains_unbound_file',
    'test_owner_death_during_stream_stops_detached_stage_writer','test_output_permission_requires_registered_stage_identity',
    'test_early_digest_with_live_detached_writer_cannot_commit_before_quiescence',
    'test_final_verification_read_eio_cannot_commit_output','test_file_sync_syscall_error_cannot_commit_output',
    'test_noreplace_install_syscall_error_cannot_commit_output','test_post_install_directory_sync_syscall_error_cannot_commit_output',
    'test_process_death_after_successful_noreplace_install_has_no_output_reference',
    'test_equal_object_stage_unlink_error_preserves_original_result',
    'test_metadata_failure_rolls_back_result_availability_and_completion_together',
    'test_lost_ack_replays_original_result_without_producer_or_python_path','test_content_changed_after_install_cannot_use_an_old_install_capability',
    'test_stale_owner_cannot_commit_durable_content','test_corrupt_blob_blocks_passive_read_without_rewriting_old_receipt',
    'test_producer_cannot_write_one_byte_past_the_committed_file_size_bound',
    'test_quarantine_retains_stage_and_replays_without_clearing_output_barrier',
    'test_quarantine_refuses_reader_guard_and_releases_owner_on_refusal','test_quarantine_preserves_existing_shared_blob_and_original_result',
    'test_quarantine_death_at_rename_exit_before_directory_sync_recovers_same_intent','test_quarantine_closes_sqlite_before_releasing_either_lock',
    'test_partial_nonzero_producer_can_be_retained_without_rewriting_failure','test_changed_failed_exit_receipt_invalidates_prepared_retention',
}
REVIEWS=('task-exit-audit.md','managed-blob-foundation-review.md','output-commit-review.md','producer-file-limit-review.md',
    'durability-syscall-review.md','durability-process-death-review.md','equal-object-durability-review.md','early-output-crash-review.md',
    'verification-read-review.md','pending-output-inspection-review.md','stage-registration-review.md','stage-quarantine-review.md',
    'quarantine-syscall-review.md','failed-producer-retention-review.md')
INPUTS=('qualification/candidates/native-startup/workspace-inventory.json','docs/dependencies/native-policy.json',
    'profiles/candidates/builder-linux.json','contracts/namespace-helper.json','crates/flow-store/src/schema.sql',
    'tools/native_output_sizes.py','tools/artifact_faults.py','tools/tests/test_managed_blob.py','tools/tests/test_managed_output.py',
    'tests/fixtures/artifacts/blob_producer.py','docs/formats/file-output-candidate.md','docs/formats/stage-quarantine-candidate.md',
    'docs/runbooks/managed-output-slice-exit.md',
    'qualification/tasks/LF-T005/6f45771a7d7b/linux-x86_64-btrfs-store/receipt.json',
    'qualification/tasks/LF-T006/fee040151ea9/literal-task-linux-candidate/receipt.json')+tuple('qualification/reviews/LF-T007/'+name for name in REVIEWS)
EXPECTED={1048576:'sha256:9bc1b2a288b26af7257a36277ae3816a7d4f16e89c1e7e77d0a5c48bad62b360',
    5368709120:'sha256:58209ffbbdecf43d7140fe7e7c570fd0c71758a6bace32fc82a6e2ce7b7a6132'}


def recipe(revision):
    """Historical command identities for retained LF-T007 packet admission."""
    commands=[
        [sys.executable,'-B','tools/dependencies.py','check',INPUTS[0],'--manifest','Cargo.toml','--policy',INPUTS[1]],
        ['cargo','fmt','--all','--','--check'],['cargo','clippy','--workspace','--all-targets','--locked','--offline','--','-D','warnings'],
        ['cargo','test','--workspace','--locked','--offline'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_managed_blob.py','-v'],
        [sys.executable,'-B','-m','unittest','discover','-s','tools/tests','-p','test_managed_output.py','-v'],
        [sys.executable,'-B','tools/project.py','test-tools'],[sys.executable,'-B','tools/project.py','test-baseline'],
        [sys.executable,'-B','tools/project.py','verify'],
        ['cargo','build','--release','--locked','--offline','-p','flow-runtime','--example','managed_output','-p','flow-cli','--bin', 'rflow']]
    return {'profile_path':'profiles/candidates/builder-linux.json','inventory_path':INPUTS[0],
        'profile_name':'managed-output-linux-candidate','out_path':f'qualification/tasks/LF-T007/{revision[:12]}/managed-output-linux-candidate',
        'commands':commands,'required_binaries':list(BINARIES),'required_native_packets':list(PACKETS),
        'required_slice_oracles':sorted(REQUIRED_CASES),'mandatory_payloads_bytes':list(EXPECTED),
        'size_probe':'tools/native_output_sizes.py:run; fresh release binaries, retained actual files, native no-Python reopen'}


def readiness(revision,entries,allow_untracked_loop_state=False):
    plan=recipe(revision);references=[];errors=['HISTORICAL_RECIPE_REQUIRES_RECORDED_CUT']
    for name in INPUTS:
        path=local_path(ROOT,name)
        if not path.is_file():errors.append('MISSING_INPUT:'+name);continue
        references.append({'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size})
    if (ROOT/plan['out_path']).exists():errors.append('EXIT_EVIDENCE_ALREADY_EXISTS')
    unexpected=unexpected_entries(entries,allow_untracked_loop_state)
    return dict(plan,scope='TASK_EXIT_READINESS_ONLY',task_id='LF-T007',source_revision=revision,
        status='BLOCKED' if unexpected or errors else 'READY_TO_EXECUTE_CHECKS',task_exit_recorded=False,product_qualification=False,
        inputs=references,input_errors=errors,unexpected_tree_entries=unexpected[:32],unexpected_tree_entry_count=len(unexpected),
        tree_entries_truncated=len(unexpected)>32,unexpected_tree_entries_sha256=hashlib.sha256(json.dumps(unexpected,separators=(',',':')).encode()).hexdigest())


def packet_errors(packets,suite):
    errors=['MISSING_NATIVE_PACKET:'+name for name in PACKETS if name not in packets]
    if (not isinstance(suite,dict) or suite.get('status')!='PASS' or type(suite.get('tests_run')) is not int or suite['tests_run']<=0
        or any(type(suite.get(name)) is not int or suite[name]!=0 for name in ('failures','errors','skips'))):errors.append('NATIVE_SUITE_NOT_COMPLETE')
    cases=set()
    def collect(value):
        if isinstance(value,dict):
            for field in ('case','test'):
                if isinstance(value.get(field),str):cases.add(value[field].rsplit('.',1)[-1])
            for child in value.values():collect(child)
        elif isinstance(value,list):
            for child in value:collect(child)
    for packet in packets.values():collect(packet)
    errors.extend('MISSING_SLICE_ORACLE:'+name for name in sorted(REQUIRED_CASES-cases))
    return errors


def rust_suite_errors(text):
    rows=re.findall(r'test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;',text)
    if not rows or sum(int(row[1]) for row in rows)<=0 or any(row[0]!='ok' or any(int(value)!=0 for value in row[2:]) for row in rows):
        return ['RUST_SUITE_NOT_COMPLETE']
    return []


def size_probe_errors(probe,binaries):
    if not isinstance(probe,dict):return ['SIZE_PROBE_MISSING']
    errors=[]
    if probe.get('checks_passed') is not True or probe.get('errors')!=[] or probe.get('build_profile')!='release':errors.append('SIZE_PROBE_FAILED')
    if probe.get('committed_workspaces_retained') is not True:errors.append('COMMITTED_SIZE_FILES_NOT_RETAINED')
    if any(probe.get(field) is not False for field in ('coordinator_rss_qualified','ipc_byte_trace_qualified','power_loss_qualified','performance_qualified')):
        errors.append('UNSUPPORTED_SIZE_PROBE_CLAIM')
    for field,name in [('binary_sha256','managed_output-release'),('flow_sha256','flow-release')]:
        if not binaries.get(name) or probe.get(field)!=binaries[name].get('sha256'):errors.append('SIZE_PROBE_BINARY_BINDING:'+name)
    rows=probe.get('cases')
    if not isinstance(rows,list) or len(rows)!=2:return errors+['MANDATORY_SIZE_CASES_MISSING']
    sizes=[row.get('size_bytes') for row in rows if isinstance(row,dict)]
    if len(sizes)!=2 or any(type(size) is not int for size in sizes) or set(sizes)!=set(EXPECTED):return errors+['MANDATORY_SIZE_CASES_MISSING']
    try:
        profile=probe['profile'];path=local_path(ROOT,profile['path'])
        if profile['approved'] is not False or sha(path)!=profile['sha256']:errors.append('SIZE_PROFILE_BINDING')
    except (KeyError,TypeError,ValueError,OSError):errors.append('SIZE_PROFILE_BINDING')
    for row in rows:
        size=row['size_bytes']
        try:
            for phase in ('initialization','execution','native_reopen'):
                if type(row[phase].get('exit_code')) is not int or row[phase]['exit_code']!=0:raise ValueError('Failed phase')
            expected=row['independent_expected_digest'];data=json.loads(row['execution']['stdout']);reopened=json.loads(row['native_reopen']['stdout'])
            receipt=data['receipt'];payload=receipt['result']['payload'];retained=row['retained_blob']
            if (expected['digest']!=EXPECTED[size] or expected['bytes_hashed']!=size or expected['buffer_bytes']!=65536
                or payload['blob_digest']!=EXPECTED[size] or payload['byte_count']!=str(size)
                or receipt['output_commit']!='COMMITTED' or receipt['producer_file_size_limit_bytes']!=str(size)
                or data['process_result']['quiescent'] is not True or reopened['receipt']!=receipt
                or data['blob']['final_bytes_hashed']!=str(size) or data['blob']['buffer_bytes']!='65536'
                or retained['digest']!=EXPECTED[size] or retained['size_bytes']!=size or retained['retained_committed_result'] is not True):raise ValueError('Mismatch')
            workspace=local_path(ROOT,row['workspace']);blob=local_path(ROOT,retained['path']);info=blob.stat()
            if (not workspace.is_relative_to(ROOT/'qualification/raw/output-size-pilots') or blob!=workspace/('blob-'+EXPECTED[size][7:])
                or not stat.S_ISREG(info.st_mode) or info.st_size!=size or info.st_nlink!=1 or info.st_uid!=os.getuid()
                or info.st_mode&0o777!=0o600 or (workspace/'artifact.stage.pending').exists()):raise ValueError('Retained bytes missing/unsafe')
        except (KeyError,TypeError,ValueError,OSError):errors.append('INVALID_SIZE_CASE:'+str(size))
    return errors


def execute(revision,entries,allow_untracked_loop_state=False):
    return historical_exit('LF-T007')
