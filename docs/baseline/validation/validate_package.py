#!/usr/bin/env python3
"""Fail-closed E0 design-package validator. Never certifies a product build.

Source CSV rows are immutable evidence. Derived joins and statuses must agree in
both directions. Hash verification is required for a sealed delivery; changing
these files invalidates its seal. No arbitrary source code or URLs are executed.
"""
from __future__ import annotations
import argparse,csv,hashlib,json,re,sys
from pathlib import Path
REQUIRED=['TDD_FINAL.md','todo_FINAL.md','traceability_FINAL.csv','acceptance_tests_FINAL.csv',
'risk_register_FINAL.csv','ADR_INDEX_FINAL.md','STATUS_FINAL.md','IMPLEMENTATION_HANDOFF_FINAL.md',
'TDD_REVIEW_REPORT.md','TDD_VALIDATION_REPORT_FINAL.md','benchmark_catalog_FINAL.csv',
'performance_traceability_FINAL.csv','supporting/decision_register_FINAL.json',
'schemas/observation-storage.schema.json','schemas/read-model-candidate.sql']

def rows(p:Path)->list[dict]:
    with p.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def split(value):return [v for v in re.split(r'[;\s]+',value or '') if v]
def source_hash(row):return hashlib.sha256(json.dumps(row,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()
def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
    return h.hexdigest()
def load_model(root:Path|str)->dict:
    root=Path(root)
    def j(p):return json.loads((root/p).read_text())
    decisions=j('supporting/decision_register_FINAL.json')['decisions'] if (root/'supporting/decision_register_FINAL.json').exists() else []
    return {'requirements':rows(root/'authority/trs/requirements_FINAL.csv'),
      'source_cases':rows(root/'authority/trs/verification-cases_FINAL.csv'),
      'source_spikes':rows(root/'authority/architecture/supporting/qualification_spikes_FINAL.csv'),
      'source_profiles':rows(root/'authority/architecture/supporting/profile_clause_coverage_FINAL.csv'),
      'performance_source':rows(root/'authority/performance/performance_requirements.csv'),
      'benchmark_source':rows(root/'authority/performance/benchmark_catalog.csv'),
      'performance_trace':rows(root/'performance_traceability_FINAL.csv'),
      'benchmarks':rows(root/'benchmark_catalog_FINAL.csv'),
      'trace':rows(root/'traceability_FINAL.csv'),'acceptance':rows(root/'acceptance_tests_FINAL.csv'),
      'tasks':j('supporting/work_item_contracts.json')['tasks'],
      'profiles':rows(root/'supporting/profile_clause_traceability_FINAL.csv'),
      'components':j('supporting/component_contracts.json')['components'],
      'limits':j('supporting/limit_catalog.json')['parameters'],
      'sources':rows(root/'supporting/current_sources.csv'),'risks':rows(root/'risk_register_FINAL.csv'),
      'decisions':decisions,'todo':(root/'todo_FINAL.md').read_text(),'tdd':(root/'TDD_FINAL.md').read_text()}

def audit_model(m:dict)->list[dict]:
    errors=[]
    def check(ok,code,detail):
        if not ok:errors.append({'code':code,'detail':detail})
    def index(rs,key,code):
        d={r[key]:r for r in rs};check(len(d)==len(rs),code,'Duplicate '+key);return d
    def refs(values,allowed,code,where):
        unknown=set(values)-set(allowed);check(not unknown,code,where+': unknown '+','.join(sorted(unknown)))
    req=index(m['requirements'],'requirement_id','SOURCE_DUPLICATE')
    rp=index(m['performance_source'],'requirement_id','RP_DUPLICATE');allreq=set(req)|set(rp)
    trace=index(m['trace'],'requirement_id','TRACE_DUPLICATE')
    tests=index(m['acceptance'],'acceptance_id','CASE_DUPLICATE')
    tasks=index(m['tasks'],'task_id','TASK_DUPLICATE')
    designs=set(re.findall(r'^## (D\d{2})\.',m['tdd'],re.M))
    check(set(trace)==allreq,'TRACE_SET','Exactly all 236 original LF and 44 supplemental RP records required.')
    projection={'title':'title','source_status':'status','source_scope':'scope','source_applicability':'applicability',
    'source_normative_text':'normative_text','source_pass_criterion':'pass_criterion','source_expected_evidence':'expected_evidence',
    'source_verification_case':'verification_case','source_profile_ids':'profile_ids','source_blocker_ids':'blocker_ids','source_superseded_by':'superseded_by'}
    for rid,r in trace.items():
        source=req.get(rid,rp.get(rid))
        if source is None:continue
        if rid in req:
            for dst,src in projection.items():check(r.get(dst)==source.get(src),'SOURCE_PROJECTION',rid+'.'+dst)
        else:
            check(r.get('source_normative_text')==source['normative_text'],'RP_SOURCE',rid)
        check(r.get('requirement_source_sha256')==source_hash(source),'REQUIREMENT_SOURCE_HASH',rid)
        refs(split(r.get('design_ids')),designs,'DESIGN_REF',rid)
        refs(split(r.get('task_ids')),tasks,'TASK_REF',rid)
        refs(split(r.get('acceptance_ids')),tests,'TEST_REF',rid)
        active=rid in rp or source['status']=='SPECIFIED_NOT_IMPLEMENTED'
        if active:
            check(all(r.get(k) for k in ['design_ids','task_ids','acceptance_ids','evidence_path','implementation_units','component_ids']),'TRACE_EVIDENCE',rid)
            check(r.get('qualification_state')=='NOT_RUN' and r.get('implementation_state')=='NOT_STARTED','PRODUCT_STATUS',rid)
            if rid in req:check(source['verification_case'] in split(r.get('acceptance_ids')),'TRACE_CASE_JOIN',rid+' must retain its exact source case')
        else:check(r.get('implementation_state')=='INACTIVE_SOURCE_RECORD','INACTIVE_GATE',rid)
    source_cases=index(m['source_cases'],'verification_case','SOURCE_CASE_DUPLICATE')
    check({k for k in tests if k.startswith('VT-')}==set(source_cases),'CASE_SET','Exact original active VT set required.')
    for aid,c in tests.items():
        check(c.get('planned_status')=='NOT_RUN','PRODUCT_STATUS',aid)
        check(bool(c.get('required_environment')),'CASE_ENVIRONMENT',aid)
        check(all(c.get(k) for k in ['setup','procedure','expected_result','test_surface','evidence_artifact','qualification_boundary']),'CASE_CONTRACT',aid)
        check(bool(split(c.get('task_ids'))),'CASE_TASK_PATH',aid)
        refs(split(c.get('task_ids')),tasks,'TASK_REF',aid);refs(split(c.get('design_ids')),designs,'DESIGN_REF',aid);refs(split(c.get('requirement_ids')),allreq,'REQUIREMENT_REF',aid)
        for tid in split(c.get('task_ids')):
            if tid in tasks:check(aid in tasks[tid].get('acceptance_ids',[]),'TASK_TEST_JOIN',aid+' -> '+tid)
        if aid in source_cases:
            src=source_cases[aid]
            check(c['expected_result']==src['pass_criterion'],'CASE_ORACLE',aid)
            check(c['requirement_ids']==src['requirement_id'],'CASE_BINDING',aid)
            check(c['source_method']==src['verification_method'],'CASE_METHOD',aid)
    spikes=index(m['source_spikes'],'qualification_id','SOURCE_SPIKE_DUPLICATE')
    check({k for k in tests if re.fullmatch(r'Q\d{2}',k)}==set(spikes),'SPIKE_SET','Exact inherited Q01-Q36 set required.')
    for q,src in spikes.items():
        if q in tests:
            check(tests[q]['expected_result']==src['pass_rule'],'SPIKE_ORACLE',q)
            check(src['procedure'] in tests[q]['procedure'],'SPIKE_PROCEDURE',q)
    profiles={(p['profile_id'],p['rule_id']):p for p in m['profiles']}
    source_profiles={(p['profile_id'],p['rule_id']):p for p in m['source_profiles']}
    check(len(profiles)==len(m['profiles']) and set(profiles)==set(source_profiles),'PROFILE_SET','Exact 78 source profile clauses required.')
    for key,p in profiles.items():
        if key not in source_profiles:continue
        for k,v in source_profiles[key].items():check(p.get(k)==v,'PROFILE_SOURCE',str(key)+'.'+k)
        check(all(split(p.get(k)) for k in ['task_ids','design_ids','acceptance_ids']),'PROFILE_PATH',str(key))
        refs(split(p.get('task_ids')),tasks,'TASK_REF',str(key));refs(split(p.get('design_ids')),designs,'DESIGN_REF',str(key));refs(split(p.get('acceptance_ids')),tests,'TEST_REF',str(key))
    for tid,t in tasks.items():
        check('status' not in t,'TASK_LIVE_STATUS',tid)
        check(all(t.get(k) for k in ['title','design_ids','implementation_surface','deliverable','oracle','cleanup','consumes','produces','exit_evidence','documentation_exit']),'TASK_CONTRACT',tid)
        check(bool(t.get('acceptance_ids')),'TASK_TEST_PATH',tid)
        refs(t.get('depends_on',[]),tasks,'TASK_DEPENDENCY',tid);refs(t.get('design_ids',[]),designs,'DESIGN_REF',tid)
        refs(t.get('acceptance_ids',[]),tests,'TEST_REF',tid);refs(t.get('requirement_ids',[]),allreq,'REQUIREMENT_REF',tid)
        for aid in t.get('acceptance_ids',[]):
            if aid in tests:check(tid in split(tests[aid]['task_ids']),'TASK_TEST_JOIN',tid+' -> '+aid)
    visiting=set();visited=set()
    def visit(tid):
        if tid in visiting:check(False,'TASK_CYCLE',tid);return
        if tid in visited or tid not in tasks:return
        visiting.add(tid)
        for dep in tasks[tid].get('depends_on',[]):visit(dep)
        visiting.remove(tid);visited.add(tid)
    for tid in tasks:visit(tid)
    headings=re.findall(r'^### \[([^\]]*)\] (LF-T\d{3})',m['todo'],re.M);ledger={tid:state for state,tid in headings}
    check(len(ledger)==len(headings) and set(ledger)==set(tasks),'LEDGER_SET','One task heading each.')
    for tid,state in ledger.items():
        check(state in [' ','!'],'LEDGER_COMPLETION',tid)
        if tid in tasks:check(state==('!' if tasks[tid].get('blocked_by') else ' '),'LEDGER_BLOCKER',tid)
    check(re.findall(r'\*\*Active milestone:\*\* (\w+)',m['todo'])==['M00'],'LEDGER_ACTIVE','Exactly one active milestone M00.')
    check(re.findall(r'\*\*Active task:\*\* (LF-T\d+)',m['todo'])==['LF-T001'],'LEDGER_ACTIVE','Exactly one active task LF-T001.')
    positions={tid:i for i,(_,tid) in enumerate(headings)}
    for tid,t in tasks.items():
        if tid in positions:
            for dep in t['depends_on']:
                if dep in positions:check(positions[dep]<positions[tid],'LEDGER_ORDER',dep+' before '+tid)
    comps=index(m['components'],'component_id','COMPONENT_SET')
    check(set(comps)=={f'C{i:02}' for i in range(1,15)},'COMPONENT_SET','Exactly 14 logical component owners.')
    for cid,c in comps.items():
        keys=['purpose','owner_role','owning_package','public_contract','state_ownership','concurrency_lifecycle_transactions',
        'failure_retry_cancellation_fallback_recovery','security_trust_boundary','resource_observability_evidence','cheapest_meaningful_qualification','retained_evidence','forbidden_authority']
        check(all(c.get(k) for k in keys),'COMPONENT_CONTRACT',cid)
        refs(c.get('design_ids',[]),designs,'DESIGN_REF',cid);refs(c.get('test_ids',[]),tests,'TEST_REF',cid)
        check(c.get('primary_task_id') in tasks,'COMPONENT_PRIMARY_TASK',cid)
        refs(c.get('requirement_ids',[]),allreq,'COMPONENT_REQUIREMENT',cid)
        refs(c.get('interface_ids',[]),{f'I{i:02}' for i in range(1,17)},'INTERFACE_REF',cid)
        refs(c.get('dependencies',[]),{f'I{i:02}' for i in range(1,17)},'INTERFACE_REF',cid)
        check(c.get('qualification_status')=='NOT_RUN','PRODUCT_STATUS',cid)
    for rid,r in trace.items():refs(split(r.get('component_ids')),comps,'COMPONENT_REF',rid)
    names=[p['name'] for p in m['limits']];check(len(names)==len(set(names)),'LIMIT_CONTRACT','Unique bounds.')
    for lim in m['limits']:
        check(lim.get('default_value') is None and lim.get('default_status')=='B02_NOT_APPROVED','DEFAULT_APPROVAL',lim['name'])
        check(lim.get('finite_required') is True and all(lim.get(k) for k in ['unit','counter_owner','admission_point','on_exceed']),'LIMIT_CONTRACT',lim['name'])
        refs([lim.get('counter_owner')],comps,'LIMIT_OWNER',lim['name'])
    for src in m['sources']:
        check(src.get('accessed_utc_date')=='2026-10-16' and src.get('url','').startswith('https://'),'SOURCE_LOCATOR',src.get('source_id',''))
        check(src.get('evidence_level')=='DOCUMENTED_CANDIDATE','SOURCE_QUALIFICATION',src.get('source_id',''))
    decisions=index(m['decisions'],'decision_id','DECISION_DUPLICATE')
    for r in m['risks']:
        for field,allowed,code in [('affected_task_ids',tasks,'RISK_TASK_REF'),('affected_decision_ids',decisions,'RISK_DECISION_REF'),('affected_requirement_ids',allreq,'RISK_REQUIREMENT_REF'),('affected_design_ids',designs,'RISK_DESIGN_REF')]:refs(split(r.get(field)),allowed,code,r['risk_id'])
        check(all(r.get(k) for k in ['risk','trigger','impact','mitigation','owner_role','closure_evidence']),'RISK_CONTRACT',r['risk_id'])
        check(r.get('status') in ['OPEN_UNQUALIFIED','OPEN_SCOPED_BLOCKER'],'RISK_STATUS',r['risk_id'])
    check(len({r['risk_id'] for r in m['risks']})==len(m['risks']),'RISK_DUPLICATE','Unique risks.')
    for did,d in decisions.items():
        refs(d.get('task_ids',[]),tasks,'DECISION_TASK_REF',did);refs(d.get('requirement_ids',[]),allreq,'DECISION_REQUIREMENT_REF',did)
        refs(d.get('test_ids',[]),tests,'DECISION_TEST_REF',did)
    pt=index(m['performance_trace'],'requirement_id','RP_DUPLICATE');check(set(pt)==set(rp),'RP_SET','44 RP mappings required.')
    for rid,r in pt.items():
        if rid not in rp:continue
        for k,v in rp[rid].items():check(r.get(k)==v,'RP_SOURCE',rid+'.'+k)
        check(r.get('source_row_sha256')==source_hash(rp[rid]),'RP_SOURCE_HASH',rid)
        for k in ['design_ids','task_ids','acceptance_ids']:
            check(bool(split(r.get(k))),'RP_PATH',rid+'.'+k)
            if rid in trace:check(set(split(r[k]))==set(split(trace[rid][k])),'RP_TRACE_JOIN',rid+'.'+k)
    pb=index(m['benchmarks'],'benchmark_id','PB_DUPLICATE');pb_source=index(m['benchmark_source'],'benchmark_id','PB_SOURCE_DUPLICATE')
    check(set(pb)==set(pb_source),'PB_SET','All 26 source PB scenarios required.')
    for bid,b in pb.items():
        if bid not in pb_source:continue
        for k,v in pb_source[bid].items():check(b.get(k)==v,'PB_SOURCE',bid+'.'+k)
        check(b.get('source_row_sha256')==source_hash(pb_source[bid]),'PB_SOURCE_HASH',bid)
        check(b.get('owner_task_id') in tasks,'PB_OWNER',bid)
        refs(split(b.get('prerequisite_task_ids')),tasks,'PB_PREREQUISITE',bid)
        check(bid in tests and tests[bid]['expected_result']==pb_source[bid]['oracle'],'PB_ORACLE',bid)
    return errors

def artifact_files(root):return sorted(p for p in root.rglob('*') if p.is_file() and '__pycache__' not in p.parts and p.suffix!='.pyc')
def audit_files(root:Path,require_report=True)->list[dict]:
    errors=[]
    def check(ok,code,detail):
        if not ok:errors.append({'code':code,'detail':detail})
    for name in REQUIRED:
        if not require_report and name=='TDD_VALIDATION_REPORT_FINAL.md':continue
        check((root/name).is_file(),'DELIVERABLE_MISSING',name)
    for p in artifact_files(root):
        if p.relative_to(root).parts[0] in ('authority','inputs'):continue
        if p.suffix=='.json':
            try:json.loads(p.read_text())
            except (ValueError,UnicodeError) as exc:check(False,'JSON_INVALID',str(p.relative_to(root))+': '+str(exc))
        elif p.suffix=='.csv':
            try:
                for i,row in enumerate(rows(p),2):check(None not in row and all(v is not None for v in row.values()),'CSV_SHAPE',p.name+':'+str(i))
            except (csv.Error,UnicodeError) as exc:check(False,'CSV_INVALID',str(exc))
    try:
        identity=json.loads((root/'supporting/input_identity.json').read_text())
        for item in identity['inputs']:
            rel=Path(item['retained_path']);safe=not rel.is_absolute() and '..' not in rel.parts
            check(safe,'INPUT_PATH',str(rel))
            if safe:
                p=root/rel;check(p.is_file() and p.stat().st_size==item['size_bytes'] and digest(p)==item['sha256'],'INPUT_HASH',str(rel))
    except (OSError,ValueError,KeyError) as exc:check(False,'INPUT_UNREADABLE',str(exc))
    for name in [n for n in REQUIRED if n.endswith('.md')]+['schemas/README.md']:
        p=root/name
        if not p.exists():continue
        text=p.read_text()
        for link in re.findall(r'\]\(([^)]+)\)',text):
            if '://' in link or link.startswith('#'):continue
            target=link.split('#',1)[0];check((p.parent/target).exists(),'BROKEN_LINK',name+': '+link)
        if name in ['STATUS_FINAL.md','IMPLEMENTATION_HANDOFF_FINAL.md']:
            check('READY_WITH_SCOPED_BLOCKERS' in text and 'IMPLEMENTATION_READY_WITH_SCOPED_BLOCKERS' not in text,'READINESS_ENUM',name)
    manifest=root/'MANIFEST.sha256';check(manifest.is_file(),'MANIFEST_MISSING','A final package cannot pass without its manifest.')
    if manifest.is_file():
        seen=set()
        for line in manifest.read_text().splitlines():
            try:expected,rel=line.split('  ',1)
            except ValueError:check(False,'MANIFEST_SYNTAX',line);continue
            pth=Path(rel);safe=not pth.is_absolute() and '..' not in pth.parts and rel not in seen
            check(safe and bool(re.fullmatch('[0-9a-f]{64}',expected)),'MANIFEST_PATH',rel)
            if not safe:continue
            seen.add(rel);p=root/pth;check(p.is_file() and digest(p)==expected,'MANIFEST_HASH',rel)
        actual={p.relative_to(root).as_posix() for p in artifact_files(root)}-{'MANIFEST.sha256'}
        check(seen==actual,'MANIFEST_SET','Manifest must cover every deliverable except itself.')
    return errors

def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--root',type=Path,default=Path(__file__).resolve().parents[1]);ap.add_argument('--json-out',type=Path);ap.add_argument('--allow-report-pending',action='store_true');args=ap.parse_args(argv)
    try:
        model=load_model(args.root);failures=audit_model(model)+audit_files(args.root,not args.allow_report_pending)
        report={'schema_version':1,'evidence_level':'E0_DOCUMENT_PACKAGE_ONLY','product_qualification':'NOT_RUN','status':'PASS' if not failures else 'FAIL','failure_count':len(failures),'failures':failures,'counts':{k:len(model[k]) for k in ['requirements','performance_source','trace','source_cases','source_spikes','source_profiles','acceptance','tasks','profiles','components','limits','sources','risks','benchmarks']},'manifest_checked':(args.root/'MANIFEST.sha256').is_file()}
    except (OSError,ValueError,KeyError,TypeError) as exc:report={'status':'FAIL','evidence_level':'E0_DOCUMENT_PACKAGE_ONLY','failure_count':1,'failures':[{'code':'INPUT_UNREADABLE','detail':str(exc)}]}
    text=json.dumps(report,indent=2)+'\n'
    if args.json_out:
        args.json_out.parent.mkdir(parents=True,exist_ok=True);args.json_out.write_text(text)
    print(text,end='');return 0 if report['status']=='PASS' else 1
if __name__=='__main__':sys.exit(main())
