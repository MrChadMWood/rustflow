"""LF-T010 exit predicates; retained native packets are not clean-exit approval."""
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
import copy
import shutil
import tempfile
import hashlib
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools'))
import frontend_exit as gate
from record_gate_progress import snapshot
from dependencies import sha


class FrontendExit(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.retained=ROOT/'qualification/progress/LF-T010/public-corpus-promotion'
        cls.original=gate.load_rows(ROOT,cls.retained)

    def rows(self):return copy.deepcopy(self.original)

    def batch(self,rows,name):return next(row for row in rows if gate.identify(row)==name)

    def test_public_exit_plan_reports_dirty_source_block_without_running_checks(self):
        before=subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT)
        dirty=subprocess.check_output(['git','status','--porcelain','-z','--untracked-files=all'],cwd=ROOT).strip(b'\0')
        result=subprocess.run([sys.executable,'-B','tools/record_slice.py','LF-T010','--task-exit','--plan'],cwd=ROOT,capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,4 if dirty else 0,result.stdout+result.stderr)
        plan=json.loads(result.stdout);self.assertEqual(plan['status'],'BLOCKED' if dirty else 'READY_TO_EXECUTE_CHECKS')
        self.assertFalse(plan['task_exit_recorded']);self.assertFalse(plan['product_qualification'])
        if dirty:self.assertGreater(plan['unexpected_tree_entry_count'],0)
        self.assertEqual(subprocess.check_output(['git','ls-files','--stage','-z'],cwd=ROOT),before)

    def test_actual_retained_packets_validate_as_component_data_not_exit_approval(self):
        self.assertEqual(gate.packet_errors(self.rows()),[])

    def test_same_prepared_interpreter_identity_survives_worktree_path_relocation(self):
        rows=self.rows()
        for row in rows:
            if row['argv'][0]!= 'cargo':row['argv'][0]=str(Path(sys.executable).resolve())
        self.assertEqual(gate.packet_errors(rows),[])
        rows=self.rows();self.batch(rows,'native-access')['argv'][0]='/unqualified/python'
        self.assertIn('MISSING_NATIVE_PACKET:native-access',gate.packet_errors(rows))

    def test_missing_or_duplicated_packet_batch_cannot_be_hidden_by_counts(self):
        rows=[row for row in self.rows() if gate.identify(row)!='native-access']
        self.assertIn('MISSING_NATIVE_PACKET:native-access',gate.packet_errors(rows))
        rows=self.rows();rows.append(copy.deepcopy(self.batch(rows,'native-lifecycle')))
        self.assertIn('DUPLICATE_PACKET_BATCH:native-lifecycle',gate.packet_errors(rows))

    def test_forged_native_eof_and_parent_death_evidence_is_refused(self):
        rows=self.rows();packet=self.batch(rows,'native-lifecycle')['frontend_lifecycle_observations']['observations']
        subject=next(item['report'] for item in packet if item['report'].get('mode')=='hold-helper' and item['report'].get('boundary')=='input')
        subject['native_parent_control_eof']=False
        self.assertIn('NATIVE_REAP_OR_EOF_MISSING',gate.packet_errors(rows))
        rows=self.rows();packet=self.batch(rows,'native-lifecycle')['frontend_lifecycle_observations']['observations']
        subject=next(item['report'] for item in packet if item['report'].get('mode')=='kill-parent' and item['report'].get('boundary')=='input')
        subject['signals'].append(dict(pid=subject['helper_pid'],reason='OBSERVER_FAILURE_CLEANUP'))
        self.assertIn('PARENT_DEATH_NOT_INDEPENDENT',gate.packet_errors(rows))

    def test_reference_probe_relabel_and_boolean_counter_do_not_become_native_evidence(self):
        rows=self.rows();packet=self.batch(rows,'native-access')['frontend_io_observations']['observations']
        native=next(item['report'] for item in packet if item['report']['subject_kind']=='NATIVE_FRONTEND')
        native['access']['unapproved_network_or_ipc_attempts']=False
        self.assertIn('FORBIDDEN_NATIVE_ACCESS:unapproved_network_or_ipc_attempts',gate.packet_errors(rows))
        rows=self.rows();packet=self.batch(rows,'native-access')['frontend_io_observations']['observations']
        reference=next(item['report'] for item in packet if item['report']['subject_kind']=='REFERENCE_PROBE')
        reference['subject_kind']='NATIVE_FRONTEND'
        self.assertIn('ACCESS_CORPUS_COVERAGE',gate.packet_errors(rows))

    def test_tampered_corpus_oracle_value_and_source_geometry_are_refused(self):
        for family,expected in [('scalar','CORPUS_TYPED_VALUE_MISMATCH'),('lexical','CORPUS_SOURCE_GEOMETRY_CHANGED')]:
            rows=self.rows();packet=self.batch(rows,'native-published-corpus')['frontend_corpus_observations']['observations']
            row=next(item for item in packet if item['family']==family and item.get('expected_error') is None)
            envelope=json.loads(row['stdout'])
            if family=='scalar':envelope['data']['value']['entries']['parameters']['entries']['v']={'tag':'text','value':'forged'}
            else:
                point=next(item for item in envelope['data']['scalar_sources'] if item['pointer'].startswith('/parameters/'))
                point['source']['start_byte']+=1
            row['stdout']=json.dumps(envelope)
            self.assertIn(expected,gate.packet_errors(rows))
        rows=self.rows();packet=self.batch(rows,'native-published-corpus')['frontend_corpus_observations']['observations']
        row=next(item for item in packet if item['family']=='schema' and item['fixture']=='enum_invalid');row['expected_error']=None
        self.assertIn('CORPUS_ORACLE_RECLASSIFIED',gate.packet_errors(rows))

    def test_absent_corpus_case_and_forged_profile_success_are_refused(self):
        rows=self.rows();packet=self.batch(rows,'native-published-corpus')['frontend_corpus_observations']['observations'];packet.pop()
        self.assertIn('CORPUS_COVERAGE_INCOMPLETE',gate.packet_errors(rows))
        rows=self.rows();packet=self.batch(rows,'native-frontends')['frontend_observations']['observations']
        row=next(item for item in packet if item.get('exit_code')==0 and 'stdout' in item)
        body=json.loads(row['stdout']);body['data']['apply_authorized']=True;row['stdout']=json.dumps(body)
        self.assertIn('INVALID_NATIVE_ENVELOPE',gate.packet_errors(rows))

    def test_skipped_filtered_failed_and_missing_mandatory_batches_block_completion(self):
        rows=self.rows();rust=self.batch(rows,'rust-workspace');rust['stdout']=rust['stdout'].replace('0 filtered out','1 filtered out',1)
        binary=json.loads((self.retained/'receipt.json').read_text())['binary']
        self.assertIn('RUST_SUITE_NOT_COMPLETE:rust-workspace',gate.completion_errors(rows,binary,[],[]))
        rows=self.rows();suite=self.batch(rows,'developer-native');summary=json.loads(suite['stdout']);summary['skips']=1;suite['stdout']=json.dumps(summary)
        self.assertIn('SUITE_NOT_COMPLETE:developer-native',gate.completion_errors(rows,binary,[],[]))
        rows=[row for row in self.rows() if gate.identify(row)!='clippy']
        self.assertIn('MANDATORY_BATCH_MISSING:clippy',gate.completion_errors(rows,binary,[],[]))
        rows=self.rows();self.batch(rows,'fmt')['exit_code']=1
        self.assertIn('MANDATORY_COMMAND_FAILED:fmt',gate.completion_errors(rows,binary,[],[]))

    def test_dirty_source_including_harness_and_stale_binary_block_exit(self):
        revision=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
        for entry in (' M Cargo.lock','AM .opencode/opencode-loop/loop.log','?? .opencode/opencode-loop/new.json'):
            plan=gate.readiness(revision,[entry]);self.assertEqual(plan['status'],'BLOCKED');self.assertEqual(plan['unexpected_tree_entry_count'],1)
        rows=self.rows();binary=json.loads((self.retained/'receipt.json').read_text())['binary']
        errors=gate.completion_errors(rows,binary,[' M Cargo.toml'],[' M todo.md'])
        self.assertIn('INITIAL_SOURCE_NOT_CLEAN',errors);self.assertIn('FINAL_SOURCE_NOT_CLEAN',errors)
        row=self.batch(rows,'native-access');row['native_binary']=dict(sha256='0'*64,size_bytes=1)
        self.assertIn('PACKET_BINARY_NOT_BOUND:native-access',gate.completion_errors(rows,binary,[],[]))

    def test_actual_focused_image_binding_keeps_pre_exec_negative_distinct(self):
        out=ROOT/'qualification/progress/LF-T010/exit-packet-admission-focused'
        rows=gate.load_rows(ROOT,out);binary=json.loads((out/'receipt.json').read_text())['binary']
        errors=gate.completion_errors(rows,binary,[],[],require_clean=False)
        self.assertFalse(any(error.startswith('RUNTIME_IMAGE_BINDING_CHANGED:') for error in errors))
        self.assertIn('MANDATORY_BATCH_MISSING:rust-workspace',errors)
        self.batch(rows,'native-lifecycle')['native_binary']['inode']+=1
        self.assertIn('RUNTIME_IMAGE_BINDING_CHANGED:native-lifecycle',gate.completion_errors(rows,binary,[],[],require_clean=False))

    def copied(self):
        temporary=tempfile.TemporaryDirectory(prefix='frontend-exit-mutation-',dir=ROOT/'target');self.addCleanup(temporary.cleanup)
        out=Path(temporary.name)/'evidence';shutil.copytree(self.retained,out);return out

    def test_old_progress_cannot_be_relabelled_as_a_clean_exit(self):
        out=self.copied();path=out/'receipt.json';receipt=json.loads(path.read_text());receipt.update(scope='NATIVE_STRICT_OFFLINE_FRONTENDS_SLICE_EXIT',slice_complete=True,evidence_level='E2',initial_tree_entries=[],final_tree_entries=[])
        path.write_text(json.dumps(receipt));revision=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
        errors=gate.evidence_errors(ROOT,out,snapshot(),revision,require_exit=True)
        self.assertIn('CURRENT_SOURCE_CHANGED',errors)
        self.assertIn('MANIFEST_RECEIPT_BINDING_MISSING:observations.json',errors)
        self.assertIn('MANDATORY_BATCH_MISSING:exit-admission-controls',errors)

    def test_raw_mutation_missing_receipt_and_evidence_symlink_fail_closed(self):
        revision=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
        out=self.copied();row=json.loads((out/'observations.json').read_text())[0];path=out/row['stdout']['path'];path.write_bytes(path.read_bytes()+b'tampered')
        self.assertIn('EVIDENCE_UNREADABLE_OR_UNSAFE',gate.evidence_errors(ROOT,out,snapshot(),revision))
        out=self.copied();(out/'receipt.json').unlink()
        self.assertIn('EVIDENCE_UNREADABLE_OR_UNSAFE',gate.evidence_errors(ROOT,out,snapshot(),revision))
        out=self.copied();path=out/'source-manifest.json';path.unlink();path.symlink_to(self.retained/'source-manifest.json')
        self.assertIn('EVIDENCE_UNREADABLE_OR_UNSAFE',gate.evidence_errors(ROOT,out,snapshot(),revision))

    def test_stale_revision_and_self_resealed_source_manifest_remain_blocked(self):
        revision=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
        out=self.copied();path=out/'receipt.json';receipt=json.loads(path.read_text());receipt['source_revision']='0'*40;path.write_text(json.dumps(receipt))
        self.assertIn('SOURCE_REVISION_CHANGED',gate.evidence_errors(ROOT,out,snapshot(),revision))
        out=self.copied();manifest=out/'source-manifest.json';document=json.loads(manifest.read_text());document['Cargo.lock']='0'*64;manifest.write_text(json.dumps(document))
        path=out/'receipt.json';receipt=json.loads(path.read_text())
        receipt['source_sha256']=hashlib.sha256(json.dumps(document,sort_keys=True).encode()).hexdigest();path.write_text(json.dumps(receipt))
        self.assertIn('CURRENT_SOURCE_CHANGED',gate.evidence_errors(ROOT,out,snapshot(),revision))
