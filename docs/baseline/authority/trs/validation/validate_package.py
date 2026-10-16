#!/usr/bin/env python3
"""Check this requirements package, not the implemented product or semantic truth.

Standard library only. Operates on a trusted local snapshot. No project code or
network source is executed. Run after extracting the archive to a writable or
read-only directory; output is printed unless --output is explicitly selected.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import io
import json
import re
import sys
import zipfile
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

REQUIRED = ['TRS_FINAL.md','requirements_FINAL.csv','references_FINAL.md',
    'decisions-and-assumptions_FINAL.md','TRS_REVIEW_REPORT.md',
    'TRS_HANDOFF_FINAL.md','VALIDATION_REPORT_FINAL.md','verification-cases_FINAL.csv','README.md']
EXPECTED_COUNTS = {'total':236,'active':228,'r1':225,'conditional':3,'proposed':6,'retired':2,'added':20}
ALLOWED_FACT_STATUS = {'CURRENT_VERIFIED','HISTORICAL_CONTEXT','CANDIDATE_NOT_QUALIFIED',
    'UNVERIFIED_CURRENT','SUPERSEDED','NOT_APPLICABLE'}


def sha(path: Path) -> str:
    h=hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024), b''): h.update(block)
    return h.hexdigest()


def split(value: str) -> list[str]:
    return [v.strip() for v in value.split(';') if v.strip()]


def read_csv(path: Path) -> list[dict[str,str]]:
    with path.open(encoding='utf-8',newline='') as f: return list(csv.DictReader(f))


def slug(value: str) -> str:
    value=re.sub(r'<[^>]+>', '', value)
    value=re.sub(r'[`*_]', '', value).lower().strip()
    return re.sub(r'[^\w\- ]', '', value).replace(' ','-')


def inspect_package(root: Path, *, verify_manifest: bool=False) -> dict:
    root=root.resolve()
    checks=[]
    def check(name: str, errors: list[str], detail: str='') -> None:
        checks.append({'check':name,'status':'PASS' if not errors else 'FAIL','detail':detail,'errors':errors})
    def load(name: str): return json.loads((root/'validation'/name).read_text())
    missing=[name for name in REQUIRED if not (root/name).is_file()]
    check('required_deliverables',missing,f'{len(REQUIRED)} named reading/registry files')
    if missing:
        return finish(checks,verify_manifest)
    rows=read_csv(root/'requirements_FINAL.csv'); by_id={r['requirement_id']:r for r in rows}
    active={k:v for k,v in by_id.items() if v['priority']=='MANDATORY'}
    counts={'total':len(rows),'active':len(active),'r1':sum(r['scope']=='R1' for r in active.values()),
            'conditional':sum(r['scope']!='R1' for r in active.values()),
            'proposed':sum(r['priority']=='PROPOSED' for r in rows),
            'retired':sum(r['priority']=='RETIRED' for r in rows),
            'added':sum(r['introduced_revision']=='1.1-final' for r in rows)}
    errors=[]
    if len(rows)!=len(by_id): errors.append('duplicate requirement IDs')
    if counts!=EXPECTED_COUNTS: errors.append(f'count mismatch:{counts}')
    recorded=load('counts.json')
    if any(recorded.get(k)!=v for k,v in counts.items()): errors.append('counts.json mismatch')
    if rows!=load('requirements_FINAL.json'): errors.append('CSV/JSON projection mismatch')
    required_fields=['requirement_id','title','category','classification','normative_text','parent_goals','source_needs',
        'source_references','rationale','verification_method','verification_case','pass_criterion','expected_evidence',
        'owner_role','scope','status','verification_status','introduced_revision','change_history','priority',
        'trs_section','authority_basis','source_locator','applicability','profile_ids','review_findings']
    combinations={('MANDATORY','SPECIFIED_NOT_IMPLEMENTED','NOT_EXECUTED_PRODUCT'),
                  ('PROPOSED','PROPOSED_AMENDMENT','NOT_RUN_PROPOSAL'),('RETIRED','RETIRED_MERGED','NOT_APPLICABLE_RETIRED')}
    for r in rows:
        k=r['requirement_id']
        if not re.fullmatch(r'LF-[A-Z]{3}-\d{3}',k): errors.append(f'invalid ID:{k}')
        for field in required_fields:
            if not isinstance(r.get(field),str) or not r[field].strip(): errors.append(f'empty field:{k}:{field}')
        if (r['priority'],r['status'],r['verification_status']) not in combinations: errors.append(f'invalid statuses:{k}')
        if r['classification']!='DERIVED': errors.append(f'unapproved authority label:{k}')
        if r['priority']=='MANDATORY' and ' SHALL ' not in r['normative_text']: errors.append(f'no principal SHALL:{k}')
        if r['verification_case'] != k.replace('LF-','VT-',1): errors.append(f'case ID mismatch:{k}')
        if r['expected_evidence']!=f'qualification/{r["verification_case"]}.json': errors.append(f'evidence path mismatch:{k}')
        if (root/r['expected_evidence']).exists(): errors.append(f'unexpected product evidence file:{k}')
        if r['priority']=='RETIRED' and r['superseded_by'] not in active: errors.append(f'bad replacement:{k}')
    check('registry_identity_fields_status_and_counts',errors,str(counts))

    cases=read_csv(root/'verification-cases_FINAL.csv'); cases_by={c['requirement_id']:c for c in cases}; errors=[]
    if set(cases_by)!=set(active) or len(cases)!=len(active): errors.append('missing/duplicate/orphan active case')
    for k,c in cases_by.items():
        if k not in by_id: continue
        for key,val in c.items():
            if by_id[k].get(key)!=val: errors.append(f'case/registry mismatch:{k}:{key}')
    check('verification_case_reconciliation',errors,f'{len(cases)} records; no product execution evidence')

    trs=(root/'TRS_FINAL.md').read_text(); blocks={}
    matches=list(re.finditer(r'^#### (LF-[A-Z]{3}-\d{3}) — (.+)$',trs,re.M))
    for i,m in enumerate(matches): blocks[m.group(1)]=trs[m.end():matches[i+1].start() if i+1<len(matches) else trs.index('## 16.')]
    errors=[]
    if len(matches)!=len(rows) or set(blocks)!=set(by_id): errors.append('catalog missing/duplicate/orphan ID')
    labels={'priority':'Priority','scope':'Scope','status':'Status','applicability':'Applicability',
        'normative_text':'Obligation','pass_criterion':'Pass criterion','verification_method':'Verification method',
        'verification_case':'Verification case','verification_status':'Verification status','owner_role':'Owner',
        'parent_goals':'Goals','source_needs':'Source needs','source_references':'Sources','profile_ids':'Profiles','rationale':'Rationale'}
    for m in matches:
        k=m.group(1); r=by_id.get(k)
        if not r: continue
        if m.group(2)!=r['title']: errors.append(f'catalog title mismatch:{k}')
        body=blocks[k]
        for field,label in labels.items():
            found=re.search(r'^\*\*'+re.escape(label)+r':\*\* (.+)$',body,re.M)
            if not found or found.group(1).strip()!=r[field]: errors.append(f'catalog mismatch:{k}:{field}')
        if f'**Expected evidence:** `{r["expected_evidence"]}` (planned, not supplied)' not in body:
            errors.append(f'catalog evidence mismatch:{k}')
        if r['blocker_ids'] and f'**Blocked decisions:** {r["blocker_ids"]}' not in body:
            errors.append(f'catalog blocker mismatch:{k}')
        if r['superseded_by'] and f'**Superseded by:** {r["superseded_by"]}' not in body:
            errors.append(f'catalog supersession mismatch:{k}')
    unknown=set(re.findall(r'\bLF-[A-Z]{3}-\d{3}\b',trs))-set(by_id)
    if unknown: errors.append(f'unknown TRS references:{sorted(unknown)}')
    check('exact_prose_registry_reconciliation',errors,f'{len(matches)} exact ID/title/obligation/criterion/metadata records')

    pre=load('pre-rewrite-audit.json'); findings={f['finding_id'] for f in pre['findings']}; ledger=load('material-change-ledger.json')
    goals=load('goals-and-needs.json'); local=load('local-source-register.json'); sources=load('source-register_FINAL.json')
    source_ids={s['source_id'] for s in local+sources}; profiles=load('profile-traceability.json'); profs={p['profile_id']:p for p in profiles}
    blockers=load('blockers.json'); block_by={b['id']:b for b in blockers}; errors=[]
    universes={'parent_goals':set(goals['goals']),'source_needs':set(goals['needs']),'source_references':source_ids,
               'profile_ids':set(profs),'blocker_ids':set(block_by),'review_findings':findings}
    for r in rows:
        for field,valid in universes.items():
            bad=set(split(r[field]))-valid
            if bad: errors.append(f'orphan {field}:{r["requirement_id"]}:{sorted(bad)}')
    for field in ['parent_goals','source_needs']:
        used={v for r in active.values() for v in split(r[field])}
        if universes[field]-used: errors.append(f'unmapped {field}:{universes[field]-used}')
    for b in blockers:
        actual={r['requirement_id'] for r in rows if b['id'] in split(r['blocker_ids'])}
        if actual!=set(b['requirements']): errors.append(f'blocker reverse join:{b["id"]}')
    if {p['pass_number'] for p in pre['pass_records']}!=set(range(1,13)): errors.append('missing audit pass')
    if len(pre['findings'])!=28: errors.append('finding count changed')
    if any(p['status']!='PERFORMED_BEFORE_REWRITE' for p in pre['pass_records']): errors.append('audit phase not recorded')
    if len(ledger)!=recorded['material_requirement_change_entries']: errors.append('ledger count mismatch')
    if len({c['change_id'] for c in ledger})!=len(ledger): errors.append('duplicate change IDs')
    covered=set()
    for c in ledger:
        if c['finding_id'] not in findings: errors.append(f'unknown ledger finding:{c["change_id"]}')
        covered.add(c['finding_id'])
        if set(c['requirement_ids'])-set(by_id): errors.append(f'unknown ledger requirement:{c["change_id"]}')
    # Authority/missing-input findings can be resolved at document level without inventing a product requirement change.
    report=(root/'TRS_REVIEW_REPORT.md').read_text()
    if any(f not in report for f in findings): errors.append('review report missing finding disposition')
    check('goal_need_source_profile_blocker_and_audit_joins',errors,'10 goals; 14 needs; 12 passes; 28 findings')

    errors=[]; units=[]
    for p in profiles:
        ids=set(p['incorporating_requirement_ids'])
        if not ids or ids-set(active): errors.append(f'nonactive profile incorporation:{p["profile_id"]}')
        reverse={r['requirement_id'] for r in active.values() if p['profile_id'] in split(r['profile_ids'])}
        if ids!=reverse: errors.append(f'profile reverse join:{p["profile_id"]}')
        for rule in p['rules']:
            units.append(rule['rule_id']); mapped=set(rule['active_requirement_ids'])
            if not mapped or mapped-set(active) or mapped-ids: errors.append(f'bad clause mapping:{rule["rule_id"]}')
            if rule['text'] not in trs: errors.append(f'profile text absent:{rule["rule_id"]}')
            if hashlib.sha256(rule['text'].encode()).hexdigest()!=rule['text_sha256']: errors.append(f'profile digest:{rule["rule_id"]}')
            if rule.get('governing_decision_gate') and rule['governing_decision_gate'] not in block_by: errors.append('unknown profile gate')
    if len(profiles)!=18 or len(units)!=78 or len(set(units))!=78: errors.append('profile/rule count or uniqueness mismatch')
    check('profile_clause_text_and_traceability',errors,'18 profiles; 78 digested units; mappings checked structurally, not a proof of semantic completeness')

    errors=[]; observations=load('web-review-observations.json'); obs={x['source_id']:x for x in observations}
    if len(sources)!=39 or {s['source_id'] for s in sources}!=set(obs): errors.append('source/observation coverage')
    for s in sources:
        if s['verification_status'] not in ALLOWED_FACT_STATUS: errors.append(f'invalid freshness status:{s["source_id"]}')
        if s.get('dependency_status')!='CANDIDATE_NOT_QUALIFIED': errors.append(f'unsupported dependency qualification:{s["source_id"]}')
        if s['check_date']!='2026-10-14': errors.append(f'unexpected check date:{s["source_id"]}')
        o=obs.get(s['source_id'],{})
        if o.get('url')!=s['url'] or o.get('check_date')!=s['check_date'] or o.get('status')!=s['verification_status']:
            errors.append(f'observation mismatch:{s["source_id"]}')
        if not s.get('limitations') or not s.get('reviewed_section'): errors.append(f'missing source limitation:{s["source_id"]}')
    for s in local:
        f=root/s['path']
        if not f.is_file() or sha(f)!=s['sha256']: errors.append(f'local source digest:{s["source_id"]}')
    check('source_freshness_records_and_local_digests',errors,'Point-in-time recorded review; no network re-fetch or upstream package qualification in this checker')

    errors=[]
    archive=root/'candidate/LocalFlow_TRS_v1.0_2026-10-14_ORIGINAL.zip'
    with zipfile.ZipFile(archive) as z:
        if z.testzip() is not None: errors.append('candidate ZIP CRC failure')
        entry=next(n for n in z.namelist() if n.endswith('/MANIFEST.sha256')); prefix=entry.rsplit('/',1)[0]+'/'
        manifest=z.read(entry).decode().splitlines()
        for line in manifest:
            h,rel=line.split('  ',1)
            if hashlib.sha256(z.read(prefix+rel)).hexdigest()!=h: errors.append(f'candidate manifest:{rel}')
        original=list(csv.DictReader(io.StringIO(z.read(prefix+'requirements.csv').decode())))
    before={r['requirement_id']:r for r in original}; diffs=load('requirement-diff.json'); diff_by={x['requirement_id']:x for x in diffs}
    if len(before)!=216 or not set(before)<=set(by_id): errors.append('original stable IDs lost')
    if len(manifest)!=60: errors.append('candidate manifest count')
    if set(diff_by)!=set(by_id) or len(diffs)!=len(rows): errors.append('diff missing/orphan/duplicate')
    for k,r in by_id.items():
        old=before.get(k,{})
        expected={field:{'before':old.get(field),'after':r.get(field)} for field in set(old)|set(r) if old.get(field)!=r.get(field)}
        d=diff_by.get(k,{})
        kind='ADDED' if k not in before else ('MODIFIED' if expected else 'UNCHANGED')
        if d.get('kind')!=kind or d.get('fields')!=expected: errors.append(f'fieldwise diff mismatch:{k}')
    check('candidate_history_crc_manifest_and_exact_diff',errors,'216 original IDs; 60 original hash entries; full fieldwise change audit')

    errors=[]; link_count=0
    for f in sorted(root.rglob('*.md')):
        if 'candidate' in f.parts or 'inputs' in f.parts: continue  # preserved history is not rewritten to final links
        body=f.read_text()
        for target in re.findall(r'!?\[[^\]\n]*\]\(([^)\n]+)\)',body):
            target=target.strip().split(' "',1)[0]
            u=urlsplit(target)
            if u.scheme or u.netloc: continue
            rel=unquote(u.path); dest=(f.parent/rel).resolve() if rel else f
            if not dest.is_relative_to(root) or not dest.is_file(): errors.append(f'broken local link:{f.name}:{target}'); continue
            link_count+=1
            if u.fragment and dest.suffix.lower()=='.md':
                content=dest.read_text(); anchors=set(re.findall(r'<a\s+id="([^"]+)"',content))
                anchors|={slug(h) for h in re.findall(r'^#{1,6} (.+)$',content,re.M)}
                if unquote(u.fragment) not in anchors: errors.append(f'broken anchor:{f.name}:{target}')
    check('relative_markdown_links_and_anchors',errors,f'{link_count} local links checked; preserved historical inputs excluded')

    errors=[]; diagram_index=json.loads((root/'diagrams/index.json').read_text())
    if len(diagram_index)!=7: errors.append('diagram count')
    for d in diagram_index:
        for field in ['source','svg','preview']:
            if not (root/'diagrams'/d[field]).is_file(): errors.append(f'missing diagram:{d[field]}')
        tree=ET.parse(root/'diagrams'/d['svg'])
        if tree.getroot().tag!='{http://www.w3.org/2000/svg}svg': errors.append(f'invalid SVG:{d["svg"]}')
        if any(el.tag.split('}')[-1] in ('script','foreignObject') for el in tree.iter()): errors.append(f'active SVG:{d["svg"]}')
        data=(root/'diagrams'/d['preview']).read_bytes()
        if data[:8]!=b'\x89PNG\r\n\x1a\n' or data[12:16]!=b'IHDR': errors.append(f'PNG header:{d["preview"]}')
    check('diagram_artifacts',errors,'7 DOT sources + 7 parseable SVGs + 7 PNG previews; informative only')

    if verify_manifest:
        errors=[]; mfile=root/'MANIFEST.sha256'; inventory=root/'artifact-manifest.json'
        if not mfile.is_file() or not inventory.is_file(): errors.append('final manifests absent')
        else:
            bound=set()
            for line in mfile.read_text().splitlines():
                h,rel=line.split('  ',1); dest=(root/rel).resolve()
                if not dest.is_relative_to(root) or not dest.is_file() or sha(dest)!=h: errors.append(f'final checksum:{rel}')
                if rel in bound: errors.append(f'duplicate manifest entry:{rel}')
                bound.add(rel)
            current={f.relative_to(root).as_posix() for f in root.rglob('*') if f.is_file() and '__pycache__' not in f.parts and f.name!='MANIFEST.sha256'}
            if bound!=current: errors.append(f'manifest coverage mismatch:missing={sorted(current-bound)},extra={sorted(bound-current)}')
            data=json.loads(inventory.read_text())
            items=data['artifacts']; paths={x['path'] for x in items}
            if paths!=bound-{'artifact-manifest.json'}: errors.append('JSON/SHA manifest coverage mismatch')
            for x in items:
                f=root/x['path']
                if not f.is_file() or f.stat().st_size!=x['size_bytes'] or sha(f)!=x['sha256']: errors.append(f'JSON manifest:{x["path"]}')
        check('final_checksum_manifest_and_coverage',errors,'SHA manifest excludes itself; JSON manifest excludes both manifests; transient __pycache__ excluded')
    return finish(checks,verify_manifest)


def finish(checks: list[dict], verify_manifest: bool) -> dict:
    return {'schema_version':'1.0','checked_at_utc':datetime.now(timezone.utc).isoformat(),
            'kind':'DOCUMENT_STRUCTURAL_VALIDATION','product_qualification':False,
            'manifest_checked':verify_manifest,'passed_checks':sum(c['status']=='PASS' for c in checks),
            'failed_checks':sum(c['status']=='FAIL' for c in checks),
            'error_count':sum(len(c['errors']) for c in checks),'checks':checks,
            'limitations':['Not formal proof of no contradictions or complete requirements.',
                           'No product implementation, runtime tests, hardware performance, or dependency qualification executed.',
                           'Source observation records are checked, not re-fetched.']}


def main() -> int:
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root',nargs='?',type=Path,default=Path(__file__).resolve().parent.parent)
    parser.add_argument('--verify-manifest',action='store_true')
    parser.add_argument('--output',type=Path,help='Optional output; writing inside a sealed package invalidates its manifest')
    args=parser.parse_args()
    try: result=inspect_package(args.root,verify_manifest=args.verify_manifest)
    except (OSError,ValueError,KeyError,TypeError,zipfile.BadZipFile,ET.ParseError) as exc:
        print(json.dumps({'error':str(exc),'product_qualification':False}),file=sys.stderr);return 2
    text=json.dumps(result,indent=2)
    if args.output: args.output.write_text(text+'\n')
    print(text)
    return 0 if not result['failed_checks'] else 1


if __name__=='__main__': raise SystemExit(main())
