"""Real-file PB-14 reference integrity controls, not native durable handoff."""
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]


class HandoffFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec=importlib.util.spec_from_file_location('handoff_reference',ROOT/'benchmarks/artifacts/reference.py')
        cls.reference=importlib.util.module_from_spec(spec);spec.loader.exec_module(cls.reference)
        cls.observations=[]

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_HANDOFF_FIXTURE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep handoff packets inside target')
            with path.open('x') as stream:json.dump({'scope':'REAL_REFERENCE_FILES_NOT_NATIVE_HANDOFF',
                'observations':cls.observations},stream,indent=2);stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='handoff-reference-',dir=ROOT/'target')
        self.addCleanup(self.temporary.cleanup);self.root=Path(self.temporary.name);self.path=self.root/'payload.bin'

    def prepare(self,size=131072,purpose='CONTROL'):
        result=self.reference.generate(self.path,size,purpose)
        self.assertEqual(result['status'],'GENERATED',result)
        return result

    def check(self,generated):
        return self.reference.verify(self.path,generated['size_bytes'],generated['sha256'],generated['purpose'])

    def test_final_writer_mutation_is_not_accepted_using_the_early_digest(self):
        generated=self.prepare()
        witness=subprocess.run([sys.executable,'-B',str(ROOT/'tests/fixtures/process_tree/handoff_mutator.py'),str(self.path)],
            capture_output=True,text=True,timeout=5)
        self.assertEqual(witness.returncode,0,witness.stderr);self.assertEqual(witness.stdout,'FINAL_BYTE_MUTATED\n')
        checked=self.check(generated)
        self.assertEqual(checked['status'],'REJECTED');self.assertEqual(checked['error'],'PAYLOAD_PATTERN_MISMATCH')
        self.assertEqual(checked['bytes_read'],131072);self.assertFalse(checked['native_handoff_qualified'])
        self.observations.append({'test':self.id(),'generated':generated,'writer_exit':witness.returncode,
            'writer_reaped_and_output_eof':True,'verification':checked})

    def test_actual_one_mib_bytes_match_independent_pattern_and_full_digest(self):
        generated=self.prepare(1048576,'REFERENCE_FIXTURE');checked=self.check(generated)
        raw=self.path.read_bytes()
        expected=b''.join(hashlib.sha256(b'rustflow-pb14-reference-v1\0'+struct.pack('<Q',index)).digest()*2048 for index in range(16))
        self.assertEqual(raw,expected);self.assertEqual(generated['sha256'],hashlib.sha256(expected).hexdigest())
        self.assertEqual(checked['status'],'VERIFIED_REFERENCE_BYTES',checked)
        self.assertEqual(checked['bytes_read'],1048576);self.assertEqual(checked['payload_bytes_hashed'],1048576)
        self.assertEqual(generated['bytes_written'],1048576);self.assertEqual(generated['file_fsyncs'],1)
        self.assertEqual(generated['directory_fsyncs'],1)
        secondary=self.reference.reread(self.path,generated)
        self.assertTrue(secondary['matches']);self.assertEqual(secondary['bytes_read'],1048576)
        self.assertFalse(checked['native_metadata_committed']);self.assertFalse(checked['performance_qualified'])
        cleanup=self.reference.remove_created(self.path,generated);self.assertFalse(self.path.exists())
        self.observations.append({'test':self.id(),'generated':generated,'verification':checked,'secondary':secondary,'cleanup':cleanup})

    def test_truncated_and_extended_files_reject_before_payload_read(self):
        generated=self.prepare()
        for size in (131071,131073):
            with self.path.open('r+b') as stream:stream.truncate(size)
            checked=self.check(generated)
            self.assertEqual(checked['error'],'PAYLOAD_SIZE_MISMATCH');self.assertEqual(checked['bytes_read'],0)

    def test_reordered_equal_length_blocks_reject_even_with_a_rehashed_digest(self):
        generated=self.prepare();raw=self.path.read_bytes();changed=raw[65536:]+raw[:65536];self.path.write_bytes(changed)
        generated['sha256']=hashlib.sha256(changed).hexdigest()
        checked=self.check(generated)
        self.assertEqual(checked['error'],'PAYLOAD_PATTERN_MISMATCH');self.assertEqual(checked['bytes_read'],65536)
        self.observations.append({'test':self.id(),'verification':checked})

    def test_valid_pattern_with_wrong_expected_digest_is_not_accepted(self):
        generated=self.prepare();generated['sha256']='0'*64
        checked=self.check(generated);self.assertEqual(checked['error'],'PAYLOAD_DIGEST_MISMATCH')
        self.assertEqual(checked['bytes_read'],131072)
        secondary=self.reference.reread(self.path,generated)
        self.assertFalse(secondary['matches']);self.assertEqual(secondary['error'],'PAYLOAD_SECONDARY_DIGEST_MISMATCH')
        self.assertEqual(secondary['bytes_read'],131072)

    def test_existing_object_race_refuses_overwrite_and_preserves_winner_bytes(self):
        # Two actual concurrent create-only writers compete for this same name.
        source=f"import importlib.util,json; s=importlib.util.spec_from_file_location('r',{str(ROOT/'benchmarks/artifacts/reference.py')!r}); m=importlib.util.module_from_spec(s); s.loader.exec_module(m); print(json.dumps(m.generate({str(self.path)!r},131072,'CONTROL')))"
        children=[subprocess.Popen([sys.executable,'-B','-c',source],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) for _ in range(2)]
        rows=[]
        try:
            for child in children:
                stdout,stderr=child.communicate(timeout=5);self.assertEqual(child.returncode,0,stderr);rows.append(json.loads(stdout))
        finally:
            for child in children:
                if child.poll() is None:child.kill()
                child.wait(timeout=5)
                child.stdout.close();child.stderr.close()
        self.assertEqual(sorted(row['status'] for row in rows),['FAILED','GENERATED'])
        failed=next(row for row in rows if row['status']=='FAILED');winner=next(row for row in rows if row['status']=='GENERATED')
        self.assertEqual(failed['error'],'PAYLOAD_DESTINATION_EXISTS');self.assertEqual(failed['bytes_written'],0)
        checked=self.check(winner);self.assertEqual(checked['status'],'VERIFIED_REFERENCE_BYTES')
        self.observations.append({'test':self.id(),'writers':rows,'verification':checked,'all_writers_reaped_and_eof':True})

    def test_unsafe_links_fifo_and_directory_reject_without_blocking_or_fd_leak(self):
        generated=self.prepare();before=set(os.listdir('/proc/self/fd'))
        target=self.root/'target.bin';self.path.rename(target)
        self.path.symlink_to(target.name);self.assertEqual(self.check(generated)['status'],'REJECTED');self.path.unlink()
        os.link(target,self.path);self.assertEqual(self.check(generated)['error'],'PAYLOAD_UNSAFE_FILE');self.path.unlink()
        os.mkfifo(self.path,0o600);self.assertEqual(self.check(generated)['error'],'PAYLOAD_UNSAFE_FILE');self.path.unlink()
        self.path.mkdir();self.assertEqual(self.check(generated)['error'],'PAYLOAD_UNSAFE_FILE');self.path.rmdir()
        self.assertEqual(before,set(os.listdir('/proc/self/fd')))

    def test_cleanup_refuses_replaced_or_mutated_file(self):
        generated=self.prepare();self.path.write_bytes(b'changed')
        with self.assertRaisesRegex(ValueError,'PAYLOAD_CLEANUP_IDENTITY_CHANGED'):self.reference.remove_created(self.path,generated)
        self.assertEqual(self.path.read_bytes(),b'changed')

    def test_size_purpose_and_expected_digest_bounds_do_not_create_files(self):
        for size,purpose in ((True,'CONTROL'),(0,'CONTROL'),(-1,'CONTROL'),(5368709121,'REFERENCE_FIXTURE'),
            (131072,'REFERENCE_FIXTURE'),(262145,'CONTROL'),(1,'CONFIRMATION')):
            with self.subTest(size=size,purpose=purpose),self.assertRaises(ValueError):self.reference.generate(self.path,size,purpose)
        for digest in ('0'*63,'G'*64,True):
            with self.assertRaises(ValueError):self.reference.verify(self.path,1,digest,'CONTROL')
        self.assertFalse(self.path.exists())

    def test_control_tail_is_exact_and_private_scratch_is_required(self):
        generated=self.prepare(65537);checked=self.check(generated)
        self.assertEqual(checked['status'],'VERIFIED_REFERENCE_BYTES');self.assertEqual(checked['bytes_read'],65537)
        self.root.chmod(0o755)
        try:
            with self.assertRaisesRegex(ValueError,'PAYLOAD_PRIVATE_PARENT'):self.check(generated)
        finally:self.root.chmod(0o700)

    def test_high_block_ordinals_use_full_little_endian_u64_not_a_wrapped_counter(self):
        for ordinal in (65535,65536,81919):
            expected=hashlib.sha256(b'rustflow-pb14-reference-v1\0'+ordinal.to_bytes(8,'little')).digest()
            self.assertEqual(self.reference.block(ordinal),expected*2048)
        self.assertNotEqual(self.reference.block(0),self.reference.block(65536))

    def test_shipped_source_definition_is_current_and_cannot_claim_native_handoff(self):
        spec=importlib.util.spec_from_file_location('handoff_preparation',ROOT/'tools/prepare_handoff_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        value=module.manifest()
        self.assertEqual(json.loads((ROOT/'benchmarks/fixtures/handoff-v1.json').read_text()),value)
        self.assertEqual(value['definition']['sizes_bytes'],[1048576,5368709120])
        self.assertEqual(value['definition']['native_durable_reference'],'NOT_RUN')
        self.assertFalse(value['native_handoff_qualified']);self.assertFalse(value['performance_qualified'])


if __name__=='__main__':unittest.main()
