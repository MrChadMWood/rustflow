"""Real modified-external source controls; mutate only disposable copies."""
import copy
import json
from pathlib import Path
import shutil
import tempfile
import unittest
import sys
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'tools'))
import external_sources


class ExternalSources(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory(prefix='external-attestation-',dir=ROOT/'target');self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name);self.policy=json.loads((ROOT/'docs/dependencies/native-policy.json').read_text())
        self.entry=self.policy['external_paths']['saphyr-parser@0.2.2']
        self.package=dict(name='saphyr-parser',version='0.2.2',manifest_path=str(self.root/self.entry['path']/'Cargo.toml'))
        self.vendor=self.root/self.entry['path'];self.vendor.parent.mkdir()
        shutil.copytree(ROOT/self.entry['path'],self.vendor)
        for name in ('provenance','patch'):shutil.copy2(ROOT/self.entry[name],self.root/self.entry[name])
        proof=json.loads((self.root/self.entry['provenance']).read_text());archive=self.root/proof['upstream_archive']
        # The pristine upstream crate: never in the ambient Cargo cache (the
        # workspace patches it), so only a populated in-checkout Cargo home.
        upstream=ROOT/proof['upstream_archive']
        if not upstream.is_file():self.skipTest(f'needs the pristine upstream archive {proof["upstream_archive"]}')
        archive.parent.mkdir(parents=True);shutil.copy2(upstream,archive)

    def verify(self):return external_sources.verify(self.package,self.entry,self.root)

    def test_exact_attributed_copy_passes(self):self.assertEqual(self.verify(),[])

    def test_changed_scanner_does_not_pass_on_local_source_null(self):
        path=self.vendor/'src/scanner.rs';path.write_bytes(path.read_bytes()+b'\n// changed\n')
        self.assertTrue(any(code.startswith('EXTERNAL_SOURCE_CHANGED') for code in self.verify()))

    def test_missing_upstream_license_rejects(self):
        (self.vendor/'.licenses/ChenYuheng-MIT').unlink()
        self.assertIn('EXTERNAL_FILE_SET_CHANGED:saphyr-parser',self.verify())

    def test_extra_source_rejects(self):
        (self.vendor/'extra.rs').write_text('fn hidden() {}')
        self.assertIn('EXTERNAL_FILE_SET_CHANGED:saphyr-parser',self.verify())

    def test_symlink_substitution_rejects(self):
        path=self.vendor/'src/scanner.rs';original=self.root/'scanner-copy';path.rename(original);path.symlink_to(original)
        with self.assertRaisesRegex(ValueError,'EXTERNAL_SOURCE_SYMLINK'):self.verify()

    def test_self_resealed_source_provenance_rejects(self):
        path=self.root/self.entry['provenance'];proof=json.loads(path.read_text());proof['files']['src/scanner.rs']['corrected_sha256']='0'*64
        path.write_text(json.dumps(proof))
        with self.assertRaisesRegex(ValueError,'EXTERNAL_REVIEW_BINDING_CHANGED'):self.verify()

    def test_changed_reviewed_patch_rejects(self):
        (self.root/self.entry['patch']).write_text('')
        with self.assertRaisesRegex(ValueError,'EXTERNAL_REVIEW_BINDING_CHANGED'):self.verify()

    def test_hidden_local_package_cannot_claim_product_ownership(self):
        package=dict(name='flow-hidden',id='hidden',manifest_path=str(self.root/'third_party/flow-hidden/Cargo.toml'))
        self.assertFalse(external_sources.owned(package,dict(workspace_members=['hidden']),self.root/'Cargo.toml',self.root))

    def test_approved_name_at_different_path_is_not_approved(self):
        package=copy.deepcopy(self.package);package['manifest_path']=str(self.root/'other/Cargo.toml')
        with self.assertRaisesRegex(ValueError,'EXTERNAL_PATH_IDENTITY_CHANGED'):external_sources.external_entry(package,self.policy,self.root)
