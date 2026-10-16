#!/usr/bin/env python3
"""Read-only verification of retained source archives and exact authority copies."""
import argparse,hashlib,json,sys,zipfile
from pathlib import Path,PurePosixPath

def sha(b):return hashlib.sha256(b).hexdigest()
def verify(root):
    errors=[];counts={};archives={}
    identity=json.loads((root/'supporting/input_identity.json').read_text())
    for record in identity['inputs']:
        data=(root/record['retained_path']).read_bytes()
        if sha(data)!=record['sha256'] or len(data)!=record['size_bytes']:errors.append('input identity mismatch: '+record['retained_path'])
    for key,name,prefix in [('trs','TRS_FINAL_ORIGINAL.zip','LocalFlow_TRS_FINAL_2026-10-14/'),('architecture','ARCHITECTURE_FINAL_ORIGINAL.zip','LocalFlow_Architecture_FINAL_2026-10-14/')]:
        with zipfile.ZipFile(root/'inputs'/name) as z:
            names=z.namelist()
            if len(names)!=len(set(names)):errors.append(key+': duplicate archive paths')
            if any(PurePosixPath(p).is_absolute() or '..' in PurePosixPath(p).parts for p in names):errors.append(key+': unsafe archive member path')
            if z.testzip() is not None:errors.append(key+': ZIP integrity error')
            members={p[len(prefix):]:z.read(p) for p in names if p.startswith(prefix) and not p.endswith('/')}
        archives[key]=members
        lines=members['MANIFEST.sha256'].decode().splitlines();n=0
        for line in lines:
            expected,path=line.split('  ',1)
            if path not in members or sha(members[path])!=expected:errors.append(key+': source manifest mismatch '+path)
            n+=1
        counts[key+'_source_manifest_entries']=n
        copies=0
        for p in (root/'authority'/key).rglob('*'):
            if not p.is_file():continue
            rel=p.relative_to(root/'authority'/key).as_posix()
            if rel not in members or p.read_bytes()!=members[rel]:errors.append(key+': authority snapshot mismatch '+rel)
            copies+=1
        counts[key+'_authority_copies']=copies
    for rel,data in archives['trs'].items():
        if archives['architecture'].get('inputs/TRS_FINAL/'+rel)!=data:errors.append('TRS mirror mismatch '+rel)
    counts['trs_mirror_members']=len(archives['trs'])
    # The later performance/operator files are also exact source views, not rewrites.
    with zipfile.ZipFile(root/'inputs/PERFORMANCE_SUPPLEMENT_ORIGINAL.zip') as z:
        if z.testzip() is not None:errors.append('performance: ZIP integrity error')
        base='Rustflow_Performance_Design_2026-10-15/'
        refs={'01_OPERATOR_DECISIONS.md','02_ADR_EMBEDDED_STORAGE.md','03_ADR_OPENLINEAGE.md','04_TDD_IMPLEMENTATION_DELTA.md'}
        count=0
        for p in (root/'authority/performance').iterdir():
            if p.is_file():
                member=base+('reference_baseline/' if p.name in refs else '')+p.name
                if p.read_bytes()!=z.read(member):errors.append('performance: authority snapshot mismatch '+p.name)
                count+=1
        counts['performance_authority_copies']=count
    with zipfile.ZipFile(root/'inputs/TDD_CANDIDATE_ORIGINAL.zip') as z:
        if z.testzip() is not None:errors.append('candidate: ZIP integrity error')
        counts['candidate_archive_members']=len(z.namelist())
    return {'evidence_level':'E0_SOURCE_PACKAGE_INTEGRITY','status':'PASS' if not errors else 'FAIL','counts':counts,'failure_count':len(errors),'failures':errors,'product_qualification':'NOT_RUN'}
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--root',type=Path,default=Path(__file__).resolve().parents[1]);ap.add_argument('--json-out',type=Path);args=ap.parse_args()
    try:report=verify(args.root.resolve())
    except (OSError,ValueError,KeyError,zipfile.BadZipFile) as e:report={'status':'FAIL','failures':[str(e)]}
    text=json.dumps(report,indent=2)+'\n'
    if args.json_out:args.json_out.write_text(text)
    print(text,end='');return 0 if report['status']=='PASS' else 1
if __name__=='__main__':sys.exit(main())
