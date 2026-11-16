#!/usr/bin/env python3
"""Create owned typed-scalar experiments without resealing the prior range candidate."""
import json
from pathlib import Path
import subprocess
from dependencies import ROOT,sha
from verify_yaml_range_correction import CANDIDATE,check

DEST=ROOT/'qualification/candidates/yaml-typed-scalars'


def main():
    errors=check()
    if errors:raise SystemExit(repr(errors))
    if DEST.exists():raise SystemExit('Refuse to replace typed candidate')
    DEST.mkdir();files={}
    for name in ('policy.rs','scalar_locations.rs','probe.rs','span_probe.rs'):
        original=(CANDIDATE/name).read_text();data=original
        if name=='policy.rs':
            old='|| raw.parse::<f64>().is_ok_and(|v| !v.is_finite())'
            if data.count(old)!=1:raise SystemExit('Expected preliminary numeric guard differs')
            data=data.replace(old,'|| ((raw.contains(\'.\') || raw.contains(\'e\') || raw.contains(\'E\')) && raw.parse::<f64>().is_ok_and(|v| !v.is_finite()))',1)
            data=data.replace('pub mod scalar_locations;','pub mod scalar_locations;\npub mod typed_scalar;',1)
            # The native shared gate already toggled its map state: false now
            # means the scalar was a key, rather than a value.
            data=data.replace('start: at,','is_key: gate.frames.last().is_some_and(|frame| frame.mapping && !frame.wants_key),\nstart: at,')
        elif name=='scalar_locations.rs':
            data=data.replace('pub struct RawScalar {','pub struct RawScalar {\n    pub is_key: bool,',1)
            start='    let mut rows = Vec::new();\n    let report = inspect_capture(backend, source, limits, Some(&mut rows))?;'
            if data.count(start)!=1:raise SystemExit('Expected source-budget boundary differs')
            data=data.replace(start,'    source_scalars_with_work(backend,source,limits).map(|(rows,_)|rows)\n}\npub fn source_scalars_with_work(backend:Backend,source:&str,limits:Limits)->Result<(Vec<SourceScalar>,usize),Rejection>{\n'+start,1)
            data=data.replace('    Ok(output)\n}', '    Ok((output,coordinates.remaining))\n}',1)
        (DEST/name).write_text(data)
    (DEST/'typed_scalar.rs').write_text('//! Owned scalar implementation profile.\npub const PROFILE: &str = "YAML1_STRICT_SCALARS_CANDIDATE_1";\n')
    subprocess.run(['rustfmt','--edition','2024',str(DEST/'policy.rs')],check=True)
    for name in ('policy.rs','scalar_locations.rs','probe.rs','span_probe.rs'):
        files[name]=dict(ancestor_sha256=sha(CANDIDATE/name),typed_sha256=sha(DEST/name))
    manifest=(CANDIDATE/'Cargo.toml').read_text().replace('exclude = ["vendor/saphyr-parser"]','exclude = []').replace('path = "vendor/saphyr-parser"','path = "../yaml-range-correction/vendor/saphyr-parser"')
    manifest+='\n[[bin]]\nname = "yaml-scalar-probe"\npath = "scalar_probe.rs"\n'
    (DEST/'Cargo.toml').write_text(manifest)
    proof=dict(schema_version=1,scope='OWNED_TYPED_SCALAR_CANDIDATE_ONLY',range_ancestor=str(CANDIDATE.relative_to(ROOT)),range_provenance_sha256=sha(CANDIDATE/'provenance.json'),
        inherited_files=files,owned_change_review='qualification/reviews/LF-T010/typed-scalar-input-review.md',
        foreign_source='Shared explicitly attested saphyr-parser range correction; not owned or resealed',product_incorporated=False)
    (DEST/'ancestry.json').write_text(json.dumps(proof,indent=2)+'\n')
    print(json.dumps(dict(candidate=str(DEST.relative_to(ROOT)),prior_candidate_modified=False,foreign_source_copied_or_changed=False,product_incorporated=False)))


if __name__=='__main__':main()
