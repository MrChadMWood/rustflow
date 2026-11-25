"""LF-T009 clean-source exit admission; never whole joined-case qualification."""
import hashlib
import json
from pathlib import Path
from authoring_exit import completion_errors as common_completion_errors
from dependencies import sha
from project import local_path

ROOT=Path(__file__).resolve().parents[1]
PROFILE_NAME='cfg1-bindings-linux-candidate'
PREDECESSOR='qualification/tasks/LF-T008/d2a27aed2c28/prepared-python-linux-candidate/receipt.json'
# Recorded-cut inputs, not substitutable with current admission contracts.
INPUTS=('qualification/candidates/task-config/workspace-inventory.json','docs/dependencies/native-policy.json',
    'profiles/candidates/builder-linux.json','contracts/namespace-helper.json','contracts/python-bootstrap-location.json',
    'contracts/python-bootstrap-interpreter.json','contracts/python-builder-interpreter.json','crates/flow-store/src/schema.sql',
    PREDECESSOR,'qualification/reviews/LF-T009/task-exit-audit.md','docs/runbooks/configuration-slice-exit.md',
    'qualification/reviews/LF-T009/schema-default-review.md','qualification/reviews/LF-T009/secret-worker-review.md',
    'docs/formats/literal-config-candidate.md','docs/formats/typed-binding-candidate.md',
    'docs/formats/fenced-runtime-context-candidate.md','docs/formats/scoped-secret-worker-candidate.md',
    'docs/formats/layered-task-config-candidate.md','docs/formats/schema-default-lowering-candidate.md',
    'schemas/config-request.schema.json','schemas/binding-request.schema.json','schemas/secret-input-frame.schema.json',
    'tools/config_exit.py','tools/record_config_progress.py','tools/tests/test_config_exit.py',
    'tools/tests/test_config_cli.py','tools/tests/test_binding_cli.py','tools/tests/test_parameter_worker.py',
    'tools/tests/test_runtime_context_worker.py','tools/tests/test_secret_worker.py',
    'tools/tests/test_layered_config_worker.py','tools/tests/test_config_defaults.py')
BINARIES=('flow','trusted_builder','task_context','python_workflow','execution_policy')


def recipe(revision):
    return {'task_id':'LF-T009','source_revision':revision,'profile_name':PROFILE_NAME,
        'profile_path':'profiles/candidates/builder-linux.json',
        'out_path':f'qualification/tasks/LF-T009/{revision[:12]}/{PROFILE_NAME}',
        'scope':'TASK_EXIT_READINESS_ONLY','task_exit_recorded':False,'product_qualification':False,
        'executor':'tools/record_config_progress.py --bindings --runtime-context --secrets --layered-config --schema-defaults --task-exit',
        'mandatory_batches':['dependency-policy','fmt','clippy','rust-workspace','literal-cfg1','binding-phases',
            'native-parameters','fenced-context','scoped-secrets','layered-config','schema-defaults',
            'all-developer-native','reference','verify'],
        'required_native_packets':['config','binding','parameter','runtime-context','secret','layered-config','schema-default','default-worker'],
        'required_binaries':list(BINARIES),
        'limitations':['One exploratory Linux/prepared-interpreter profile; no supported-target or performance approval',
            'Full portable schema/YAML parity, scheduled context, registered origins, reuse/effects/log redaction and release remain open']}


def readiness(revision,entries):
    result=recipe(revision);errors=[];inputs=[]
    for name in INPUTS:
        path=local_path(ROOT,name)
        if not path.is_file():errors.append('MISSING_INPUT:'+name);continue
        inputs.append({'path':name,'sha256':sha(path),'size_bytes':path.stat().st_size})
    predecessor=ROOT/PREDECESSOR
    if predecessor.is_file():
        try:prior=json.loads(predecessor.read_text())
        except (OSError,ValueError):prior={}
        if (prior.get('task_id')!='LF-T008' or prior.get('slice_complete') is not True
            or prior.get('checks_passed') is not True or prior.get('evidence_level')!='E2'
            or prior.get('source_revision')!='d2a27aed2c288e6f8fc63746db240e8c7579523f'):
            errors.append('PREDECESSOR_SLICE_NOT_COMPLETE')
    if (ROOT/result['out_path']).exists():errors.append('EXIT_EVIDENCE_ALREADY_EXISTS')
    unexpected=list(entries)
    result.update(status='BLOCKED' if errors or unexpected else 'READY_TO_EXECUTE_CHECKS',inputs=inputs,input_errors=errors,
        unexpected_tree_entries=unexpected[:32],unexpected_tree_entry_count=len(unexpected),tree_entries_truncated=len(unexpected)>32,
        unexpected_tree_entries_sha256=hashlib.sha256(json.dumps(unexpected,separators=(',',':')).encode()).hexdigest())
    return result


def completion_errors(rows,binaries,initial_entries,final_entries):
    errors=common_completion_errors(rows,binaries,initial_entries,final_entries)
    available={row.get('name') for row in binaries}
    errors.extend('NATIVE_BINARY_MISSING:'+name for name in sorted(set(BINARIES)-available) if 'NATIVE_BINARY_MISSING:'+name not in errors)
    if any(row.get('exit_code')!=0 for row in rows):errors.append('MANDATORY_COMMAND_FAILED')
    return errors
