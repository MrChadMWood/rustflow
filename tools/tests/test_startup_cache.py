"""Real Linux file-page residency controls; not warm/cold performance acceptance."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import subprocess
import unittest
from unittest.mock import patch
import time

ROOT=Path(__file__).resolve().parents[2]


class StartupCache(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.observations=[]
        result=subprocess.run(['cargo','build','--locked','--offline','-p','flow-cli'],cwd=ROOT,
            env=dict(os.environ,CARGO_HOME=str(ROOT/'.cargo-home')),capture_output=True,text=True)
        if result.returncode:raise AssertionError(result.stderr)
        cls.binary=Path(os.environ.get('RUSTFLOW_STARTUP_TEST_BINARY',str(ROOT/os.environ.get('CARGO_TARGET_DIR','target')/'debug/flow'))).resolve(strict=True)

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_STARTUP_CACHE_OBSERVATIONS')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Keep cache packets inside target')
            with path.open('x') as stream:
                json.dump({'scope':'LOCAL_LINUX_SELECTED_FILE_PAGE_CACHE_SNAPSHOTS','observations':cls.observations},stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory(prefix='startup-cache-',dir=ROOT/'target');self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)

    def module(self):
        spec=importlib.util.spec_from_file_location('rustflow_startup_cache',ROOT/'benchmarks/startup/warm_cache.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        return module

    def test_owned_file_is_read_verified_and_resident_without_a_warm_performance_claim(self):
        raw=bytes(range(256))*257;path=self.root/'owned.bin';path.write_bytes(raw)
        entry={'path':str(path),'sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)}
        report=self.module().prepare([entry])
        self.observations.append({'test':self.id(),**report})
        self.assertEqual(report['status'],'OBSERVED_SELECTED_FILE_PAGES')
        self.assertTrue(report['selected_file_page_residency_verified'])
        self.assertFalse(report['warm_regime_qualified']);self.assertFalse(report['cold_regime_qualified'])
        self.assertEqual(report['preparation_bytes_read'],len(raw))
        self.assertTrue(report['cleanup']['all_mappings_closed']);self.assertTrue(report['cleanup']['all_descriptors_closed'])
        self.assertEqual(path.read_bytes(),raw)

    def entry(self,path):
        raw=path.read_bytes();return {'path':str(path),'sha256':hashlib.sha256(raw).hexdigest(),'size_bytes':len(raw)}

    def test_nonowned_readonly_file_never_uses_possibly_masked_bits_as_warm_proof(self):
        module=self.module();library=Path('/lib64/libc.so.6').resolve(strict=True)
        self.assertNotEqual(library.stat().st_uid,os.geteuid(),'Selected unprivileged lane is required to exercise masking conservatism')
        report=module.prepare([self.entry(library)])
        self.observations.append({'test':self.id(),**report})
        self.assertFalse(report['selected_file_page_residency_verified'])
        self.assertEqual(report['files'][0]['status'],'UNVERIFIABLE_PERMISSION_MASKING')
        self.assertIsNone(report['files'][0]['after']['observable_resident_pages'])
        self.assertFalse(report['warm_regime_qualified'])

    def test_wrong_digest_cannot_be_prepared_into_a_valid_source_binding(self):
        path=self.root/'owned.bin';path.write_bytes(b'a'*8193);entry=self.entry(path);entry['sha256']='0'*64
        report=self.module().prepare([entry]);self.observations.append({'test':self.id(),**report})
        self.assertEqual(report['status'],'FAILED')
        self.assertEqual(report['files'][0]['error'],'CACHE_FILE_IDENTITY_MISMATCH')
        self.assertTrue(report['cleanup']['all_mappings_closed']);self.assertTrue(report['cleanup']['all_descriptors_closed'])

    def test_bad_types_aliases_and_profiles_do_not_block_or_allocate_from_false_sizes(self):
        module=self.module();path=self.root/'owned.bin';path.write_bytes(b'x'*4096);entry=self.entry(path)
        with self.assertRaisesRegex(ValueError,'CACHE_TOTAL_LIMIT'):module.prepare([entry],total_bytes=1)
        with self.assertRaisesRegex(ValueError,'INVALID_CACHE_PROFILE'):module.prepare([entry],timeout=True)
        with self.assertRaisesRegex(ValueError,'INVALID_CACHE_PATH'):module.prepare([entry,entry])
        alias=self.root/'alias';alias.symlink_to(path.name)
        report=module.prepare([dict(entry,path=str(alias))]);self.assertEqual(report['files'][0]['error'],'CACHE_PATH_NOT_CANONICAL')
        fifo=self.root/'fifo';os.mkfifo(fifo)
        report=module.prepare([dict(entry,path=str(fifo))]);self.assertEqual(report['files'][0]['error'],'CACHE_FILE_TYPE_OR_SIZE_MISMATCH')
        self.observations.append({'test':self.id(),**report})

    def test_descriptor_mapping_cleanup_and_deadline_outcomes_are_observed(self):
        path=self.root/'owned.bin';path.write_bytes(b'x'*8192);module=self.module()
        before=set(Path('/proc/self/fd').iterdir())
        for _ in range(3):
            report=module.prepare([self.entry(path)])
            self.assertTrue(report['cleanup']['all_mappings_closed']);self.assertTrue(report['cleanup']['all_descriptors_closed'])
        self.assertEqual(set(Path('/proc/self/fd').iterdir()),before)
        report=module.prepare([self.entry(path)],timeout=0.000000001)
        self.observations.append({'test':self.id(),**report})
        self.assertEqual(report['status'],'FAILED');self.assertEqual(report['files'][0]['error'],'CACHE_PREPARATION_DEADLINE')

    def test_real_native_closure_includes_kernel_loaded_interpreter_and_keeps_cache_scope_narrow(self):
        spec=importlib.util.spec_from_file_location('cache_test_trace',ROOT/'benchmarks/startup/linux_trace.py')
        trace_module=importlib.util.module_from_spec(spec);spec.loader.exec_module(trace_module)
        trace=trace_module.observe([str(self.binary),'--version'],cwd=self.root,env={'PATH':'/nonexistent','HOME':str(self.root)},protected_root=self.root)
        self.assertEqual(trace['status'],'OBSERVED',trace)
        self.assertTrue(trace['cleanup']['all_known_pids_reaped']);self.assertTrue(trace['cleanup']['output_eof'])
        module=self.module();closure=module.closure(self.binary,trace)
        self.assertIn(str(self.binary.resolve()),{row['path'] for row in closure['entries']})
        self.assertIsNotNone(closure['interpreter'])
        self.assertIn(closure['interpreter'],{row['path'] for row in closure['entries']})
        report=module.prepare(closure['entries'])
        self.observations.append({'test':self.id(),'closure':closure,**report})
        self.assertFalse(report['warm_regime_qualified']);self.assertFalse(report['cold_regime_qualified'])
        self.assertTrue(report['cleanup']['all_mappings_closed']);self.assertTrue(report['cleanup']['all_descriptors_closed'])

    def test_non_elf_or_unsuccessful_trace_is_not_a_cache_closure(self):
        path=self.root/'not-elf';path.write_bytes(b'not an ELF executable')
        with self.assertRaisesRegex(ValueError,'UNSUPPORTED_STARTUP_ELF'):self.module().elf_interpreter(path)
        with self.assertRaisesRegex(ValueError,'UNQUALIFIED_TRACE_FOR_CACHE_DISCOVERY'):self.module().closure(self.binary,{'status':'FAILED'})

    def test_nonwarming_snapshots_use_metadata_binding_without_content_reads(self):
        module=self.module();path=self.root/'pages';path.write_bytes(b'x'*8193)
        prepared=module.prepare([self.entry(path)])
        before=set(Path('/proc/self/fd').iterdir())
        with patch.object(module.os,'pread',side_effect=AssertionError('Snapshot must not warm by reading')):
            result=module.observe(prepared,deadline_ns=time.perf_counter_ns()+1_000_000_000)
        self.assertEqual(result['status'],'OBSERVED_SELECTED_FILE_PAGES',result)
        self.assertEqual(result['file_content_bytes_read'],0)
        self.assertEqual(set(Path('/proc/self/fd').iterdir()),before)
        self.observations.append({'test':self.id(),**result})

    def test_nonwarming_snapshot_rejects_changed_identity_fifo_and_expired_deadline(self):
        module=self.module();path=self.root/'pages';path.write_bytes(b'x'*8193)
        prepared=module.prepare([self.entry(path)])
        path.write_bytes(b'y'*8193)
        result=module.observe(prepared,deadline_ns=time.perf_counter_ns()+1_000_000_000)
        self.assertEqual(result['files'][0]['error'],'CACHE_FILE_IDENTITY_MISMATCH')
        path.unlink();os.mkfifo(path)
        result=module.observe(prepared,deadline_ns=time.perf_counter_ns()+1_000_000_000)
        self.assertEqual(result['files'][0]['error'],'CACHE_FILE_IDENTITY_MISMATCH')
        result=module.observe(prepared,deadline_ns=time.perf_counter_ns()-1)
        self.assertEqual(result['files'][0]['error'],'CACHE_OBSERVATION_DEADLINE')
        self.observations.append({'test':self.id(),**result})

    def test_nonwarming_snapshot_preserves_permission_mask_uncertainty(self):
        module=self.module();library=Path('/lib64/libc.so.6').resolve(strict=True)
        self.assertNotEqual(library.stat().st_uid,os.geteuid())
        prepared=module.prepare([self.entry(library)])
        result=module.observe(prepared,deadline_ns=time.perf_counter_ns()+1_000_000_000)
        self.assertEqual(result['status'],'UNVERIFIABLE_OR_INCOMPLETE_RESIDENCY')
        self.assertIsNone(result['files'][0]['observable_resident_pages'])
        self.assertFalse(result['warm_regime_qualified'])
