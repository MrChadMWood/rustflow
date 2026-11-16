#!/usr/bin/env python3
"""Prepare an explicitly attributed local parser correction; never alter registry sources."""
import difflib
import hashlib
import json
import subprocess
from pathlib import Path
import tarfile
from dependencies import ROOT,sha,verify_local_sources

BASE=ROOT/'qualification/candidates/yaml-parsers'
DEST=ROOT/'qualification/candidates/yaml-range-correction'
OLD='        let mut line_buffer = String::with_capacity(100);\n        let start_mark = self.mark;\n'
NEW='        let mut line_buffer = String::with_capacity(100);\n        // Rustflow range correction: keep the header marker captured above.\n'


def main():
    report=json.loads((BASE/'inventory-reviewed.json').read_text());policy=json.loads((BASE/'policy-reviewed.json').read_text())
    errors=verify_local_sources(report,policy,BASE/'Cargo.toml')
    if errors:raise SystemExit(repr(errors))
    if DEST.exists():raise SystemExit('Refuse to replace a correction candidate')
    package=next(row for row in report['packages'] if row['name']=='saphyr-parser' and row['version']=='0.2.2')
    archives=list((ROOT/'.cargo-home/registry/cache').glob('*/saphyr-parser-0.2.2.crate'))
    if len(archives)!=1 or sha(archives[0])!=package['sha256']:raise SystemExit('Original archive identity differs')
    review=ROOT/'qualification/reviews/LF-T010/range-correction-input-review.md'
    if not review.is_file():raise SystemExit('Missing explicit correction review')
    vendor=DEST/'vendor/saphyr-parser';vendor.mkdir(parents=True)
    original={}
    with tarfile.open(archives[0],'r:gz') as archive:
        for member in archive:
            if member.isdir():continue
            path=Path(member.name)
            if not member.isfile() or path.is_absolute() or '..' in path.parts or path.parts[0]!='saphyr-parser-0.2.2':raise SystemExit('Unsafe source archive member')
            relative=Path(*path.parts[1:]);data=archive.extractfile(member).read();target=vendor/relative
            target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data);original[str(relative)]=hashlib.sha256(data).hexdigest()
    scanner=vendor/'src/scanner.rs';before=scanner.read_text()
    if before.count(OLD)!=1:raise SystemExit('Reviewed scanner context differs')
    after=before.replace(OLD,NEW,1);scanner.write_text(after)
    patch=''.join(difflib.unified_diff(before.splitlines(True),after.splitlines(True),fromfile='a/src/scanner.rs',tofile='b/src/scanner.rs'))
    patch_path=DEST/'scanner-range.patch';patch_path.write_text(patch)
    owned={}
    for name in ('policy.rs','probe.rs','scalar_locations.rs','span_probe.rs'):
        data=(BASE/name).read_text();transformed=data
        if name=='scalar_locations.rs':
            first='if raw.value.is_empty() && (raw.style == "Literal" || raw.style == "Folded") {'
            second='let form = if raw.style == "Literal" || raw.style == "Folded" {'
            if data.count(first)!=1 or data.count(second)!=1:raise SystemExit('Owned adapter context differs')
            transformed=data.replace(first,'if matches!(backend, Backend::YamlRust2) && raw.value.is_empty() && (raw.style == "Literal" || raw.style == "Folded") {',1)
            transformed=transformed.replace(second,'let form = if matches!(backend, Backend::YamlRust2) && (raw.style == "Literal" || raw.style == "Folded") {',1)
        (DEST/name).write_text(transformed)
        if transformed!=data:subprocess.run(['rustfmt','--edition','2024',str(DEST/name)],check=True)
        owned[name]=dict(baseline_path=str((BASE/name).relative_to(ROOT)),baseline_sha256=sha(BASE/name),corrected_sha256=sha(DEST/name))
    manifest=(BASE/'Cargo.toml').read_text().replace('[workspace]','[workspace]\nexclude = ["vendor/saphyr-parser"]',1)
    manifest+='\n[patch.crates-io]\nsaphyr-parser = { path = "vendor/saphyr-parser" }\n'
    (DEST/'Cargo.toml').write_text(manifest)
    files={name:dict(original_sha256=digest,corrected_sha256=sha(vendor/name)) for name,digest in original.items()}
    provenance=dict(schema_version=1,variant='saphyr-parser-0.2.2+rustflow-scalar-range-1',scope='ISOLATED_CORRECTION_INTERNAL_BUILD_ONLY',
        upstream_name='saphyr-parser',upstream_version='0.2.2',upstream_archive=str(archives[0].relative_to(ROOT)),upstream_archive_sha256=package['sha256'],
        baseline_manifest=str((BASE/'Cargo.toml').relative_to(ROOT)),baseline_inventory=str((BASE/'inventory-reviewed.json').relative_to(ROOT)),baseline_inventory_sha256=sha(BASE/'inventory-reviewed.json'),
        policy=str((BASE/'policy-reviewed.json').relative_to(ROOT)),policy_sha256=sha(BASE/'policy-reviewed.json'),review=str(review.relative_to(ROOT)),review_sha256=sha(review),
        patch='scanner-range.patch',patch_sha256=sha(patch_path),modified_files=['src/scanner.rs'],vendor_path='vendor/saphyr-parser',files=files,owned_adaptations=owned,
        advisory_scope='Retained exact upstream version observation; no advisory clearance renewal or unknown local-code assurance',product_incorporated=False)
    (DEST/'provenance.json').write_text(json.dumps(provenance,indent=2)+'\n')
    print(json.dumps(dict(candidate=str(DEST.relative_to(ROOT)),original_files=len(files),modified_third_party_files=provenance['modified_files'],registry_modified=False,product_incorporated=False)))


if __name__=='__main__':main()
