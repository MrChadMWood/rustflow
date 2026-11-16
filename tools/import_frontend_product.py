#!/usr/bin/env python3
"""Import reviewed pure frontend code and attributed external source, create-only."""
import json
from pathlib import Path
import shutil
from dependencies import ROOT,sha
from verify_yaml_typed_candidate import check,CANDIDATE


def main():
    errors=check()
    if errors:raise SystemExit(repr(errors))
    destination=ROOT/'crates/flow-frontends/src';external=ROOT/'third_party/saphyr-parser'
    if destination.parent.exists() or external.exists():raise SystemExit('Refuse to replace a product import')
    destination.mkdir(parents=True);external.parent.mkdir(parents=True,exist_ok=True)
    ancestor=ROOT/'qualification/candidates/yaml-range-correction';shutil.copytree(ancestor/'vendor/saphyr-parser',external)
    proof=json.loads((ancestor/'provenance.json').read_text())
    proof.update(product_path='third_party/saphyr-parser',origin_provenance='qualification/candidates/yaml-range-correction/provenance.json',origin_provenance_sha256=sha(ancestor/'provenance.json'),classification='MODIFIED_EXTERNAL_SOURCE_NOT_OWNED')
    (external.parent/'saphyr-parser.provenance.json').write_text(json.dumps(proof,indent=2)+'\n')
    shutil.copy2(ancestor/'scanner-range.patch',external.parent/'saphyr-parser-range.patch')
    shutil.copy2(ancestor/'MODIFICATION_NOTICE.md',external.parent/'SAPHYR_MODIFICATION_NOTICE.md')
    imported={}
    for name,target in [('policy.rs','yaml.rs'),('scalar_locations.rs','scalar_locations.rs'),('typed_scalar.rs','typed_scalar.rs'),('document.rs','document.rs'),('portable_schema.rs','schema.rs'),('schema_number.rs','schema_number.rs')]:
        source=CANDIDATE/name;text=source.read_text().replace('rustflow_yaml_policy_probe::','crate::')
        if name=='policy.rs':
            text=text.replace('    YamlRust2,\n','',1)
            start=text.index('        Backend::YamlRust2 => {');end=text.index('        Backend::Saphyr => {',start);text=text[:start]+text[end:]
            text=text[:text.index('#[cfg(test)]')]
            text=text.replace('pub mod scalar_locations;\n','').replace('pub mod typed_scalar;\n','')
            text=text.replace('scalar_locations::RawScalar','crate::scalar_locations::RawScalar')
        elif name=='scalar_locations.rs':
            start=text.index('        if matches!(backend, Backend::YamlRust2)');end=text.index('        if raw.value.is_empty() && raw.style == "Plain"',start);text=text[:start]+text[end:]
            start=text.index('        let form = if matches!(backend, Backend::YamlRust2)');end=text.index('        output.push(SourceScalar {',start)
            text=text[:start]+'        if end_byte.is_none() { return Err(crate::fail("SOURCE_COORDINATE_UNQUALIFIED",raw.start)); }\n        let form = "CANDIDATE_RANGE";\n'+text[end:]
            text=text.replace('[Backend::YamlRust2, Backend::Saphyr]','[Backend::Saphyr]')
        elif name=='portable_schema.rs':
            # Preserve arbitrary numeric schema JSON exactly without changing the
            # shared serde_json feature graph: export it as a checked JSON string.
            start=text.index('    plain(checked.schema, &mut out)?;')
            text=text[:start]+'    let mut editor=Writer::new(bytes);plain(checked.schema,&mut editor)?;out.quote(&editor.text)?;'+text[start+len('    plain(checked.schema, &mut out)?;'):]
            text=text.replace('\\"editor_schema\\"','\\"editor_schema_json\\"')
        (destination/target).write_text(text);imported[target]=dict(candidate_path=str(source.relative_to(ROOT)),candidate_sha256=sha(source),import_sha256=sha(destination/target))
    (destination.parent/'import-provenance.json').write_text(json.dumps(dict(source='qualified LF-T010 candidate semantic code; owned import with explicit single-backend/API/export adaptations',files=imported,external_provenance='third_party/saphyr-parser.provenance.json',parser_selected='saphyr-parser-0.2.2+rustflow-scalar-range-1',product_qualification=False),indent=2)+'\n')
    print(json.dumps(dict(frontend_path='crates/flow-frontends',external_files=len(proof['files']),registry_modified=False,source_scope='PRODUCT_IMPORT_NOT_YET_QUALIFIED')))


if __name__=='__main__':main()
