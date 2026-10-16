"""Tiny deterministic review models; NOT the Rustflow runtime/security boundary.

These witnesses clarify semantic predicates missing from shape schemas. They do
not implement durable authority, OS containment, remote I/O, or complete OL merge.
All local SQL tests use an in-memory database, not operational WAL.
"""
from __future__ import annotations
import math,re,sqlite3
from dataclasses import dataclass,field
from typing import Any
import reference_codec as rc
ID=re.compile(r'[a-z][a-z0-9_]*:(?:sha256:[0-9a-f]{64}|r128:[0-9a-f]{32})\Z')

def uint_text(value:Any)->bool:
    return isinstance(value,str) and bool(re.fullmatch(r'0|[1-9][0-9]{0,19}',value)) and int(value)<=2**64-1

def matches_type(value:Any,kind:str)->bool:
    if not rc.validate_value(value):return False
    if kind=='value':return True
    if kind=='uint':return value['tag']=='int' and uint_text(value['decimal'])
    if kind in ('text','bytes','map'):return value['tag']==kind
    if kind=='nullable_id' and value['tag']=='null':return True
    if kind=='nullable_id' or kind=='id' or kind.startswith('id:'):
        if value['tag']!='text' or not ID.fullmatch(value['value']):return False
        return not kind.startswith('id:') or value['value'].split(':',1)[0]==kind[3:]
    if kind.startswith('list:'):
        return value['tag']=='list' and all(matches_type(v,kind[5:]) for v in value['items'])
    return False

def validate_payload(kind:str,sender:str,payload:Any,catalog:dict)->bool:
    c=catalog.get(kind)
    if not c or c['sender']!=sender or not rc.validate_value(payload) or payload['tag']!='map':return False
    entries=payload['entries']
    return set(entries)==set(c['required'])==set(c['field_types']) and all(matches_type(entries[k],t) for k,t in c['field_types'].items())

def type_fixture(kind:str)->dict:
    """Shape-only synthetic values, never actual IDs, permissions or defaults."""
    if kind=='uint':return {'tag':'int','decimal':'1'}
    if kind=='text':return {'tag':'text','value':'fixture'}
    if kind=='bytes':return {'tag':'bytes','base64url':'YQ'}
    if kind=='map':return {'tag':'map','entries':{}}
    if kind in ('nullable_id','value'):return {'tag':'null'}
    if kind=='id' or kind.startswith('id:'):return {'tag':'text','value':(kind[3:] if kind.startswith('id:') else 'message')+':sha256:'+'0'*64}
    if kind.startswith('list:'):return {'tag':'list','items':[type_fixture(kind[5:])]}
    raise ValueError('Unrecognized fixture type '+kind)

def sqlite_counter(value:int)->None:
    if type(value) is not int or not 0<=value<=2**63-1:raise ValueError('SQLite counter outside signed nonnegative range')

def write_projection(db:sqlite3.Connection,key:str,sequence:int,body:bytes,tombstone:bool=False,*,fail_after_close:bool=False)->None:
    """Single-entity illustrative writer; caller owns real fact transaction in product."""
    sqlite_counter(sequence)
    if not isinstance(key,str) or not isinstance(body,bytes) or type(tombstone) is not bool:raise ValueError('Invalid projection value')
    with db:
        row=db.execute("SELECT valid_from,body,tombstone FROM read_projection_versions WHERE projection_name='fixture' AND projection_version='1' AND entity_key=? AND valid_to IS NULL",(key,)).fetchone()
        if row:
            if sequence==row[0] and (body,int(tombstone))==row[1:]:return
            if sequence<=row[0]:raise ValueError('Conflicting or stale sequence')
            db.execute("UPDATE read_projection_versions SET valid_to=? WHERE projection_name='fixture' AND projection_version='1' AND entity_key=? AND valid_to IS NULL",(sequence,key))
        if fail_after_close:raise RuntimeError('Injected failure before successor insert')
        db.execute('INSERT INTO read_projection_versions VALUES(?,?,?,?,NULL,?,?)',('fixture','1',key,sequence,int(tombstone),body))

def read_projection(db:sqlite3.Connection,cut:int,after:str='',limit:int=100)->list[tuple[str,bytes]]:
    sqlite_counter(cut)
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Bounded fixture page required')
    return db.execute("SELECT entity_key,body FROM read_projection_versions WHERE projection_name='fixture' AND projection_version='1' AND valid_from<=? AND (valid_to IS NULL OR ?<valid_to) AND tombstone=0 AND entity_key>? ORDER BY entity_key LIMIT ?",(cut,cut,after,limit)).fetchall()

@dataclass
class ReceiptBook:
    """Physical occurrence identity; deliberately not a full OpenLineage projector."""
    receipts:dict[tuple[str,str,int],str]=field(default_factory=dict)
    def ingest(self,key:tuple[str,str,int],digest:str)->str:
        if key in self.receipts:
            if self.receipts[key]!=digest:raise ValueError('Immutable occurrence changed content')
            return 'DUPLICATE'
        self.receipts[key]=digest;return 'NEW'

def project_facets(updates:list[tuple])->dict:
    """Whole-facet replacement only for a source that guarantees comparable order.
    No eventTime or arrival-order completeness/causality is inferred here.
    """
    all_versions={};latest={}
    for run,facet,order,payload in updates:
        if type(order) is not int or order<0:raise ValueError('No trusted comparable source order')
        k=(run,facet,order);body=rc.canonical(payload)
        if k in all_versions and all_versions[k]!=body:raise ValueError('Conflicting facet at identical source order')
        all_versions[k]=body;key=(run,facet)
        if key not in latest or order>latest[key][0]:latest[key]=(order,payload)
    return {k:v[1] for k,v in latest.items()}

def quantile_rank_coverage(n:int,p:float,rank:int)->float:
    """IID continuous-population distribution-free upper-order bound, not a benchmark."""
    if type(n) is not int or not 1<=n<=2000 or not 0<p<1 or not 1<=rank<=n:raise ValueError('Invalid fixture quantile arguments')
    # Log terms avoid intermediate binomial overflow; final positive terms summed accurately.
    terms=[math.exp(math.lgamma(n+1)-math.lgamma(k+1)-math.lgamma(n-k+1)+k*math.log(p)+(n-k)*math.log1p(-p)) for k in range(rank)]
    return min(1.0,math.fsum(terms))

def quantile_upper_rank(n:int,p:float,confidence:float)->int:
    if type(n) is not int or not 1<=n<=2000 or not 0<p<1 or not 0<confidence<1:raise ValueError('Invalid fixture confidence arguments')
    for rank in range(1,n+1):
        if quantile_rank_coverage(n,p,rank)>=confidence:return rank
    raise ValueError('Insufficient samples for a finite upper order-statistic bound')
