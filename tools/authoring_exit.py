"""LF-T008 clean-source slice exit admission; not whole-case qualification."""
import hashlib
import json
from pathlib import Path
import re
from dependencies import sha
from project import local_path
from record_slice import unexpected_entries

ROOT=Path(__file__).resolve().parents[1]
# Recorded-cut inputs, not substitutable with current admission contracts.
INPUTS=('qualification/candidates/native-startup/workspace-inventory.json','docs/dependencies/native-policy.json',
    'profiles/candidates/builder-linux.json','contracts/namespace-helper.json','contracts/python-bootstrap-location.json',
    'contracts/python-bootstrap-interpreter.json','contracts/python-builder-interpreter.json','crates/flow-store/src/schema.sql',
    'qualification/tasks/LF-T006/fee040151ea9/literal-task-linux-candidate/receipt.json',
    'qualification/tasks/LF-T007/0d39ca3ac808/managed-output-linux-candidate/receipt.json',
    'qualification/reviews/LF-T008/task-exit-audit.md','docs/runbooks/python-workflow-slice-exit.md',
    'qualification/reviews/LF-T008/public-source-review.md','qualification/reviews/LF-T008/file-data-review.md',
    'docs/formats/public-source-command-candidate.md','tools/record_authoring_progress.py','tools/tests/test_source_cli.py',
    'tools/tests/test_python_workflow.py','tools/tests/test_python_context.py','tools/tests/test_python_file.py',
    'tools/tests/test_python_file_workflow.py')
PROFILE_NAME='prepared-python-linux-candidate'


def recipe(revision):
    return {'task_id':'LF-T008','source_revision':revision,'profile_name':PROFILE_NAME,
        'profile_path':'profiles/candidates/builder-linux.json',
        'out_path':f'qualification/tasks/LF-T008/{revision[:12]}/{PROFILE_NAME}',
        'scope':'TASK_EXIT_READINESS_ONLY','task_exit_recorded':False,'product_qualification':False,
        'executor':'tools/record_authoring_progress.py --scope source --task-exit',
        'mandatory_batches':['dependency-policy','fmt','clippy','rust-workspace','trusted-builder','native-workflow',
            'typed-context','managed-file','file-data','public-source','all-developer-native','reference','verify'],
        'required_native_packets':['builder','workflow','context','file','file-data','source-command'],
        'limitations':['One exploratory Linux/prepared-interpreter profile; no supported-target or performance approval',
            'Full Q07/Q10/Q12/parity/installed-native-extension closure/recovery/release remain open']}


def readiness(revision,entries,allow_untracked_loop_state=False):
    result=recipe(revision);errors=[];inputs=[]
    for name in INPUTS:
        path=local_path(ROOT,name)
        if not path.is_file():errors.append('MISSING_INPUT:'+name);continue
        inputs.append({'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size})
    if (ROOT/result['out_path']).exists():errors.append('EXIT_EVIDENCE_ALREADY_EXISTS')
    unexpected=unexpected_entries(entries,allow_untracked_loop_state)
    result.update(status='BLOCKED' if errors or unexpected else 'READY_TO_EXECUTE_CHECKS',inputs=inputs,input_errors=errors,
        unexpected_tree_entries=unexpected[:32],unexpected_tree_entry_count=len(unexpected),tree_entries_truncated=len(unexpected)>32,
        unexpected_tree_entries_sha256=hashlib.sha256(json.dumps(unexpected,separators=(',',':')).encode()).hexdigest())
    return result


def completion_errors(rows,binaries,initial_entries,final_entries,allow_untracked_loop_state=False):
    errors=[]
    if unexpected_entries(initial_entries,allow_untracked_loop_state):errors.append('INITIAL_SOURCE_NOT_CLEAN')
    if unexpected_entries(final_entries,allow_untracked_loop_state):errors.append('FINAL_SOURCE_NOT_CLEAN')
    required={'trusted_builder','flow','task_context','python_workflow'}
    errors.extend('NATIVE_BINARY_MISSING:'+name for name in sorted(required-{item.get('name') for item in binaries}))
    rust=[row for row in rows if row['argv'][:2]==['cargo','test']]
    if len(rust)!=1:errors.append('RUST_SUITE_NOT_COMPLETE')
    else:
        matches=re.findall(r'test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;',rust[0]['stdout'])
        if not matches or sum(int(row[1]) for row in matches)==0 or any(row[0]!='ok' or any(int(n)!=0 for n in row[2:]) for row in matches):errors.append('RUST_SUITE_NOT_COMPLETE')
    for name,label in [('test-tools','DEVELOPER'),('test-baseline','REFERENCE')]:
        suites=[row for row in rows if row['argv'][-1]==name]
        if len(suites)!=1:errors.append(label+'_SUITE_NOT_COMPLETE')
        else:
            try:suite=json.loads(suites[0]['stdout'])
            except (TypeError,ValueError):suite={}
            if suite.get('status')!='PASS' or type(suite.get('tests_run')) is not int or suite['tests_run']<=0 or any(type(suite.get(k)) is not int or suite[k]!=0 for k in ('failures','errors','skips')):errors.append(label+'_SUITE_NOT_COMPLETE')
    return errors
