//! Explicit external observation journal, sharing the fenced native writer.
use super::*;
use flow_model::observation::{self as model, Budget, Registration};
use flow_model::Limits;
const OP: &str = "observation_v1";
const KIND: &str = "OBSERVATION_V1";
const INDEX: &str = "observation-v1";

fn require(root:&Root,p:&OperationalProfile)->Result<(),Error> {
    let h=header(root,p)?.ok_or(Error("CORRUPT_STORE"))?;
    for name in [model::CAPABILITY,crate::storage_format::RETENTION_DELETION] {
        if h["record_contracts"]["required_contracts"].get(name)!=Some(&object!(1)) {return Err(Error("UNSUPPORTED_STORE_CONTRACT"));}
    } Ok(())
}
fn validate_payload(payload:&Value,p:&OperationalProfile)->Result<(),Error> {
    model::fields(payload,&["kind","intent_id","data"])?;
    valid_intent(payload["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?)?;
    let d=&payload["data"];
    match payload["kind"].as_str() {
        Some("SOURCE")=>{
            model::fields(d,&["registration","scope_id","root"])?;
            let r=Registration::parse(&d["registration"],p.limits)?;
            if d["scope_id"]!=r.id(p.limits)? {return Err(Error("CORRUPT_STORE"));}
            root_witness(&d["root"])?;
        },
        Some("SCAN")=>{
            model::fields(d,&["source_intent","epoch","candidates","completeness","directory_version","next_offset","previous_scan"])?;
            valid_intent(model::text(&d["source_intent"])?)?;
            valid_intent(model::text(&d["epoch"])?)?;
            model::count(&d["next_offset"])?;
            if !d["previous_scan"].is_null() {valid_intent(model::text(&d["previous_scan"])?)?;}
            if d["completeness"]!="INCOMPLETE" {return Err(Error("CORRUPT_STORE"));}
            let candidates=d["candidates"].as_array().ok_or(Error("CORRUPT_STORE"))?;
            let mut last:Option<&str>=None;
            for candidate in candidates {
                model::fields(candidate,&["locator","witness"])?;
                let name=model::locator(&candidate["locator"])?;
                if last.is_some_and(|old|old.encode_utf16().cmp(name.encode_utf16())!=std::cmp::Ordering::Less) {return Err(Error("CORRUPT_STORE"));}
                last=Some(name); file_witness(&candidate["witness"])?;
            }
        },
        Some("RECEIPT")=>{
            model::fields(d,&["stage_intent"])?;
            valid_intent(model::text(&d["stage_intent"])?)?;
        },
        Some("STAGE")=>{
            model::fields(d,&["source_intent","scan_intent","list","list_locator","list_witness","entry_index","root","file","physical_key","logical_key","blob_digest","capture_policy","applied_cut","previous_receipts","list_complete","candidate_index"])?;
            valid_intent(model::text(&d["source_intent"])?)?; valid_intent(model::text(&d["scan_intent"])?)?;
            model::locator(&d["list_locator"])?; file_witness(&d["list_witness"])?;
            root_witness(&d["root"])?; file_witness(&d["file"])?;
            model::count(&d["candidate_index"])?;
            if !d["list_complete"].is_boolean() {return Err(Error("CORRUPT_STORE"));}
            for id in d["previous_receipts"].as_array().ok_or(Error("CORRUPT_STORE"))? {valid_intent(model::text(id)?)?;}
            model::digest(&d["blob_digest"])?;
            if d["blob_digest"]!=entry(d)?["source_digest"] || d["capture_policy"]!=model::POLICY || !d["applied_cut"].is_null() {return Err(Error("CORRUPT_STORE"));}
        },
        Some("OUTCOME")=>{
            model::fields(d,&["scan_intent","candidate","status","receipt_intents","candidate_index"])?;
            valid_intent(model::text(&d["scan_intent"])?)?; model::locator(&d["candidate"])?;
            model::count(&d["candidate_index"])?;
            for id in d["receipt_intents"].as_array().ok_or(Error("CORRUPT_STORE"))? {valid_intent(model::text(id)?)?;}
            if !["INGESTED_LIST","INCOMPLETE","CORRUPT","CHANGED","RESOURCE_LIMIT"].iter().any(|s|d["status"]==*s) {return Err(Error("CORRUPT_STORE"));}
        },
        _=>return Err(Error("CORRUPT_STORE")),
    } Ok(())
}
fn root_witness(v:&Value)->Result<(),Error> {
    model::fields(v,&["device","inode","mode","uid","gid"])?;
    for k in ["device","inode","mode","uid","gid"] {model::count(&v[k])?;} Ok(())
}
fn file_witness(v:&Value)->Result<(),Error> {
    model::fields(v,&["device","inode","size","mtime","mtime_nsec","ctime","ctime_nsec","mode","uid","gid","links"])?;
    for k in ["device","inode","size","mtime_nsec","ctime_nsec","mode","uid","gid","links"] {model::count(&v[k])?;}
    for k in ["mtime","ctime"] {v[k].as_str().ok_or(Error("CORRUPT_STORE"))?.parse::<i64>().map_err(|_|Error("CORRUPT_STORE"))?;}
    if v["links"]!="1" {return Err(Error("CORRUPT_STORE"));} Ok(())
}
fn read(c:&Connection,p:&OperationalProfile,intent:&str,b:&mut Budget)->Result<Option<Value>,Error> {
    let name=format!("observation:{}:{}:{}",publication::cut(c)?,c.total_changes(),intent);
    read_operation::memo(c,&name,||read_uncached(c,p,intent,b))
}
fn read_uncached(c:&Connection,p:&OperationalProfile,intent:&str,b:&mut Budget)->Result<Option<Value>,Error> {
    valid_intent(intent)?; b.work(8)?;
    let facts:i64=c.query_row("SELECT count(*) FROM facts WHERE entity_id=?1 AND kind=?2",params![intent,KIND],|r|r.get(0)).map_err(db_error)?;
    let indices:i64=c.query_row("SELECT count(*) FROM read_projection_versions WHERE projection_name=?1 AND entity_key=?2",params![INDEX,intent],|r|r.get(0)).map_err(db_error)?;
    let meta:Option<(String,i64)>=c.query_row("SELECT operation,committed_sequence FROM intents WHERE intent_id=?1",[intent],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(db_error)?;
    let Some((op,sequence))=meta else {return if facts==0 && indices==0 {Ok(None)} else {Err(Error("CORRUPT_STORE"))};};
    if op!=OP {return Err(Error("INTENT_COLLISION"));}
    if facts!=1 || indices!=1 {return Err(Error("CORRUPT_STORE"));}
    let receipt=file_outputs::read_fact(c,p,sequence,KIND,intent)?;
    let id=receipt["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let expected=lookup_registration_receipt(c,intent,context_request_digest(OP,id,p),OP,sequence,p)?;
    if receipt!=expected {return Err(Error("CORRUPT_STORE"));}
    let bytes=canonical(&receipt,p)?;
    let index_ok:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 AND valid_from=?3 AND valid_to IS NULL AND tombstone=0 AND body=?4 AND body_digest=?5)",params![INDEX,intent,sequence,bytes,identity::blob_digest(&bytes)],|r|r.get(0)).map_err(db_error)?;
    if !index_ok {return Err(Error("CORRUPT_STORE"));}
    let length:i64=c.query_row("SELECT length(canonical_body) FROM records WHERE record_id=?1 AND domain='observation' AND format_major=1 AND created_sequence=?2",params![id,sequence],|r|r.get(0)).map_err(db_error)?;
    if length<0 || length as u64>p.limits.bytes as u64 {return Err(Error("RESOURCE_LIMIT"));}
    b.structured(length as usize)?;
    let (raw,digest):(Vec<u8>,String)=c.query_row("SELECT canonical_body,body_digest FROM records WHERE record_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    if identity::blob_digest(&raw)!=digest {return Err(Error("CORRUPT_STORE"));}
    let payload=json::parse(&raw,p.limits)?;
    if canonical(&payload,p)?!=raw || identity::content_id("observation",&payload,p.limits)?!=id || payload["intent_id"]!=intent {return Err(Error("CORRUPT_STORE"));}
    validate_payload(&payload,p)?;
    let mut result=object!({"record":{"schema_version":1,"record_type":"observation","record_id":id,"payload":payload},"receipt":receipt});
    if payload["kind"]=="RECEIPT" {
        let stage_intent=model::text(&payload["data"]["stage_intent"])?;
        if stage_intent!=derived_intent("stage",intent,p.limits)? {return Err(Error("CORRUPT_STORE"));}
        let stage=read(c,p,stage_intent,b)?.ok_or(Error("CORRUPT_STORE"))?;
        if stage["record"]["payload"]["kind"]!="STAGE" || model::count(&stage["receipt"]["committed_sequence"])? >= sequence as u64 {return Err(Error("CORRUPT_STORE"));}
        result["stage"]=stage;
    }
    Ok(Some(result))
}
fn observation_data(record:&Value)->&Value {
    if record["record"]["payload"]["kind"]=="RECEIPT" {&record["stage"]["record"]["payload"]["data"]}
    else {&record["record"]["payload"]["data"]}
}
fn entry(data:&Value)->Result<&Value,Error> {
    let index=usize::try_from(model::count(&data["entry_index"])?).map_err(|_|Error("CORRUPT_STORE"))?;
    data["list"]["payload"]["objects"].as_array().and_then(|entries|entries.get(index)).ok_or(Error("CORRUPT_STORE"))
}
fn inventory(c:&Connection,p:&OperationalProfile,b:&mut Budget)->Result<Vec<Value>,Error> {
    // Independent fact/index/intent union; additionally visit every observation
    // record, including records orphaned from all three accelerators.
    let mut ids=std::collections::BTreeSet::new();
    let mut query=c.prepare("SELECT id FROM (SELECT entity_id AS id FROM facts WHERE kind='OBSERVATION_V1' UNION SELECT entity_key AS id FROM read_projection_versions WHERE projection_name='observation-v1' UNION SELECT intent_id AS id FROM intents WHERE operation='observation_v1') ORDER BY id LIMIT ?1").map_err(db_error)?;
    let mut rows=query.query([p.query_rows as i64+1]).map_err(db_error)?;
    while let Some(row)=rows.next().map_err(db_error)? {
        let s=row.get_ref(0).map_err(db_error)?.as_str().map_err(|_|Error("CORRUPT_STORE"))?;
        if s.len()>256 || ids.len()>=p.query_rows {return Err(Error("RESOURCE_LIMIT"));} b.memory(512)?; ids.insert(s.to_owned());
    }
    let mut query=c.prepare("SELECT r.record_id,length(r.canonical_body),r.created_sequence,f.entity_id FROM records r LEFT JOIN facts f ON f.sequence=r.created_sequence AND f.kind='OBSERVATION_V1' WHERE r.domain='observation' ORDER BY r.record_id LIMIT ?1").map_err(db_error)?;
    let mut rows=query.query([p.query_rows as i64+1]).map_err(db_error)?;
    let mut seen=0;
    let mut result=Vec::new();
    let mut records=std::collections::BTreeSet::new();
    while let Some(row)=rows.next().map_err(db_error)? {
        seen+=1; let length:i64=row.get(1).map_err(db_error)?;
        if seen>p.query_rows || length<0 || length as u64>p.limits.bytes as u64 {return Err(Error("RESOURCE_LIMIT"));}
        let id=row.get_ref(0).map_err(db_error)?.as_str().map_err(|_|Error("CORRUPT_STORE"))?;
        if id.len()>256 {return Err(Error("CORRUPT_STORE"));}
        let intent=row.get_ref(3).map_err(db_error)?.as_str().map_err(|_|Error("CORRUPT_STORE"))?;
        if intent.len()>256 {return Err(Error("CORRUPT_STORE"));}
        let sequence:i64=row.get(2).map_err(db_error)?;
        let exact:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE sequence=?1 AND entity_id=?2 AND kind=?3)",params![sequence,intent,KIND],|r|r.get(0)).map_err(db_error)?;
        if !exact || !ids.contains(intent) {return Err(Error("CORRUPT_STORE"));}
        let verified=read(c,p,intent,b)?.ok_or(Error("CORRUPT_STORE"))?;
        if verified["record"]["record_id"]!=id {return Err(Error("CORRUPT_STORE"));}
        if !records.insert(intent.to_owned()) {return Err(Error("CORRUPT_STORE"));}
        result.push(verified);
    }
    if records!=ids {return Err(Error("CORRUPT_STORE"));}
    Ok(result)
}
fn append(store:&mut Store<'_>,intent:&str,kind:&str,data:Value,b:&mut Budget)->Result<Value,Error> {
    let all=inventory(&store.connection,store.profile,b)?;
    append_known(store,intent,kind,data,b,&all)
}
// Only called with the complete inventory authenticated in this same fenced
// invocation. The caller accounts for its own additions; no external SQL or
// callbacks with Store access occur between proof and these immutable appends.
fn append_known(store:&mut Store<'_>,intent:&str,kind:&str,data:Value,b:&mut Budget,all:&[Value])->Result<Value,Error> {
    require(&store.root,store.profile)?; store.artifact_owner()?; valid_intent(intent)?;
    let payload=object!({"kind":kind,"intent_id":intent,"data":data});
    validate_payload(&payload,store.profile)?;
    let stage=if kind=="RECEIPT" {
        let stage=all.iter().find(|r|r["receipt"]["intent_id"]==payload["data"]["stage_intent"]).ok_or(Error("CORRUPT_STORE"))?;
        if stage["record"]["payload"]["kind"]!="STAGE" || payload["data"]["stage_intent"]!=derived_intent("stage",intent,store.profile.limits)? {return Err(Error("CORRUPT_STORE"));}
        Some(stage.clone())
    } else {None};
    b.memory(8192*128)?;
    let raw=canonical(&payload,store.profile)?; b.bytes(raw.len(),6)?;
    let id=identity::content_id("observation",&payload,store.profile.limits)?;
    // Inventory is deliberately the complete bounded union before treating a
    // missing key as absence. Corrupt projections never create a new receipt.
    if let Some(old)=all.iter().find(|v|v["receipt"]["intent_id"]==intent) {
        if old["record"]["payload"]!=payload {return Err(Error("INTENT_COLLISION"));} return Ok(old.clone());
    }
    if store.connection.query_row("SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",[intent],|r|r.get::<_,bool>(0)).map_err(db_error)? {return Err(Error("INTENT_COLLISION"));}
    admit_write(&store.root,&store.connection,store.profile)?;
    let tx=store.connection.transaction_with_behavior(TransactionBehavior::Immediate).map_err(db_error)?;
    if stamp(&tx)?!=store.stamp {return Err(Error("STALE_OWNER"));}
    let next=publication::cut(&tx)?.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let receipt=object!({"intent_id":intent,"record_id":id,"incarnation":store.stamp.incarnation,"owner_generation":store.stamp.generation.to_string(),"committed_sequence":next.to_string()});
    let request=context_request_digest(OP,&id,store.profile)?;
    let prepared=prepare_receipt(&tx,Intent{id:intent,operation:OP,request_digest:&request},&store.stamp.incarnation,next,&receipt,store.profile)?;
    let encoded=canonical(&receipt,store.profile)?;
    let mut current=state(&tx)?; current["last_sequence"]=object!(next.to_string());
    let count=current["record_count"].as_str().ok_or(Error("CORRUPT_STORE"))?.parse::<u64>().map_err(|_|Error("CORRUPT_STORE"))?;
    current["record_count"]=object!(count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string());
    let required=raw.len().checked_mul(2).and_then(|n|n.checked_add(encoded.len()*4)).and_then(|n|n.checked_add(canonical(&current,store.profile).ok()?.len())).ok_or(Error("RESOURCE_LIMIT"))?;
    if required>store.profile.limit("transaction_batch_bytes")? {return Err(Error("RESOURCE_LIMIT"));}
    // `required` is the aggregate simultaneously retained transaction encoding,
    // not another traversal of every payload. The six writer passes above cover
    // encoding/hash/binding; SQL work remains on the enclosing native meter.
    b.memory(required)?;
    insert_record(&tx,&id,"observation",&payload,next,store.profile)?;
    fact(&tx,next,&store.stamp,intent,KIND,&receipt,store.profile)?;
    prepared.write(&tx)?;
    tx.execute("INSERT INTO read_projection_versions VALUES(?1,'1',?2,?3,NULL,0,?4,?5)",params![INDEX,intent,next,encoded,identity::blob_digest(&encoded)]).map_err(db_error)?;
    tx.execute("UPDATE workspace_header SET last_sequence=?1,record_count=record_count+1 WHERE singleton=1",[next]).map_err(db_error)?;
    projection(&tx,"workspace",next,&current,store.profile)?;
    tx.commit().map_err(db_error)?;
    let mut result=object!({"record":{"schema_version":1,"record_type":"observation","record_id":id,"payload":payload},"receipt":receipt});
    if let Some(stage)=stage {
        result["stage"]=stage;
    }
    Ok(result)
}

impl Store<'_> {
    pub fn observation_invocation<T>(&mut self,f:impl FnOnce(&mut Self,&mut Budget)->Result<T,Error>)->Result<T,Error> {
        require(&self.root,self.profile)?;
        let operation=read_operation::Operation::begin_at_root(&self.connection,self.profile,&self.root,std::time::Instant::now())?;
        let mut b=Budget::new(self.profile)?;
        let result=f(self,&mut b); operation.finish(&self.connection,result)
    }
    pub fn observation_read(&self,intent:&str,b:&mut Budget)->Result<Option<Value>,Error> {require(&self.root,self.profile)?; read(&self.connection,self.profile,intent,b)}
    pub fn observation_register(&mut self,intent:&str,registration:&Registration,root:Value,b:&mut Budget)->Result<Value,Error> {
        let scope=registration.id(self.profile.limits)?;
        let all=inventory(&self.connection,self.profile,b)?;
        for prior in &all {
            let p=&prior["record"]["payload"];
            if p["kind"]=="SOURCE" && p["data"]["scope_id"]==scope {
                if p["data"]["root"]!=root {return Err(Error("OBSERVATION_SCOPE_MISMATCH"));}
                return Ok(prior.clone());
            }
        }
        append_known(self,intent,"SOURCE",object!({"registration":registration.value(),"scope_id":scope,"root":root}),b,&all)
    }
    pub fn observation_scan(&mut self,intent:&str,source_intent:&str,page:Value,previous:Option<&str>,b:&mut Budget)->Result<Value,Error> {
        let source=read(&self.connection,self.profile,source_intent,b)?.ok_or(Error("OBSERVATION_SOURCE_NOT_REGISTERED"))?;
        if source["record"]["payload"]["kind"]!="SOURCE" {return Err(Error("OBSERVATION_SOURCE_NOT_REGISTERED"));}
        append(self,intent,"SCAN",object!({"source_intent":source_intent,"epoch":intent,"candidates":page["candidates"],"completeness":"INCOMPLETE","directory_version":page["directory_version"],"next_offset":page["next_offset"],"previous_scan":previous}),b)
    }
    pub fn observation_outcome(&mut self,intent:&str,scan:&str,candidate:&str,status:&str,receipts:&[Value],index:usize,b:&mut Budget)->Result<Value,Error> {
        let ids:Vec<_>=receipts.iter().map(|v|v["receipt"]["intent_id"].clone()).collect();
        append(self,intent,"OUTCOME",object!({"scan_intent":scan,"candidate":candidate,"status":status,"receipt_intents":ids,"candidate_index":index.to_string()}),b)
    }
    /// Native controller supplies a held-descriptor witness; all semantic bytes
    /// and registration are validated again here before managed installation.
    pub fn observation_ingest(&mut self,intent:&str,data:Value,raw:&[u8],list:&model::CompletedList,b:&mut Budget,mut recheck:impl FnMut()->Result<(),Error>)->Result<Value,Error> {
        require(&self.root,self.profile)?; self.artifact_owner()?;
        if let Some(old)=read(&self.connection,self.profile,intent,b)? {
            if old["record"]["payload"]["kind"]!="RECEIPT" {return Err(Error("INTENT_COLLISION"));} return Ok(old);
        }
        let source_intent=model::text(&data["source_intent"])?;
        let source=read(&self.connection,self.profile,source_intent,b)?.ok_or(Error("OBSERVATION_SOURCE_NOT_REGISTERED"))?;
        let sd=&source["record"]["payload"]["data"];
        if source["record"]["payload"]["kind"]!="SOURCE" || sd["root"]!=data["root"] {return Err(Error("OBSERVATION_SCOPE_MISMATCH"));}
        let reg=Registration::parse(&sd["registration"],self.profile.limits)?;
        // CompletedList is constructed only by its bounded sealed-wire parser.
        // Bind that proof to this authenticated registration and exact payload;
        // do not encode and parse the same list for a second time.
        b.bytes(list.encoded_bytes(),1)?;
        if list.registration_id()!=reg.id(self.profile.limits)? || list.value()!=&data["list"] {return Err(Error("INVALID_OBSERVATION_SEAL"));}
        let scan=read(&self.connection,self.profile,model::text(&data["scan_intent"])?,b)?.ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
        let scan_data=&scan["record"]["payload"]["data"];
        let candidate=object!({"locator":data["list_locator"],"witness":data["list_witness"]});
        if scan["record"]["payload"]["kind"]!="SCAN" || scan_data["source_intent"]!=source_intent || !scan_data["candidates"].as_array().ok_or(Error("CORRUPT_STORE"))?.contains(&candidate) {return Err(Error("INVALID_OBSERVATION_CURSOR"));}
        let entry=entry(&data)?;
        model::event::validate(raw,b)?;
        let digest=identity::blob_digest(raw);
        if entry["source_digest"]!=digest || model::count(&entry["byte_count"])?!=raw.len() as u64 || data["blob_digest"]!=digest {return Err(Error("OBSERVATION_SOURCE_CORRUPT"));}
        let key=physical_key(&reg,entry,&data["root"],&data["file"],self.profile.limits)?;
        if data["physical_key"]!=key || data["logical_key"]!=model::logical_key(&reg,entry,self.profile.limits)? {return Err(Error("INVALID_OBSERVATION_IDENTITY"));}
        let mut all=inventory(&self.connection,self.profile,b)?;
        let previous=data["previous_receipts"].as_array().ok_or(Error("INVALID_OBSERVATION"))?;
        let ordinal=list.entries().iter().position(|e|e==entry).ok_or(Error("INVALID_OBSERVATION"))?;
        if previous.len()!=ordinal || data["list_complete"]!=(ordinal+1==list.entries().len()) || data["file"]["size"]!=entry["byte_count"] {return Err(Error("INVALID_OBSERVATION_PROGRESS"));}
        for (index,id) in previous.iter().enumerate() {
            let prior=all.iter().find(|p|p["receipt"]["intent_id"]==*id).ok_or(Error("INVALID_OBSERVATION_PROGRESS"))?;
            let payload=&prior["record"]["payload"];
            let prior_data=observation_data(prior);
            if payload["kind"]!="RECEIPT" || prior_data["list"]!=data["list"] || self::entry(prior_data)?!=&list.entries()[index] || prior_data["source_intent"]!=data["source_intent"] {return Err(Error("INVALID_OBSERVATION_PROGRESS"));}
        }
        for prior in &all {
            let payload=&prior["record"]["payload"];
            if payload["kind"]!="RECEIPT" && payload["kind"]!="STAGE" {continue;}
            let old=observation_data(prior);
            if old["source_intent"]==data["source_intent"] && old["list_locator"]==data["list_locator"] && (old["list_witness"]!=data["list_witness"] || old["list"]!=data["list"]) {return Err(Error("OBSERVATION_IMMUTABILITY_CONFLICT"));}
            let old_entry=self::entry(old)?;
            if old["source_intent"]==data["source_intent"] && (old_entry["immutable_version"]==entry["immutable_version"] || old_entry["locator"]==entry["locator"]) {
                if old["physical_key"]!=key {return Err(Error("OBSERVATION_IMMUTABILITY_CONFLICT"));}
                if payload["kind"]=="RECEIPT" {
                    // Raw input was schema-validated above. Exact byte equality
                    // carries that result to the retained copy without reparsing.
                    if verify_raw_bytes(&self.root,&self.connection,self.profile,old,b)?!=raw {return Err(Error("IDENTITY_COLLISION"));}
                    return Ok(prior.clone());
                }
            }
        }
        b.stage(raw.len())?; b.bytes(raw.len(),8)?;
        let stage_intent=derived_intent("stage",intent,self.profile.limits)?;
        recheck()?;
        let stage=append_known(self,&stage_intent,"STAGE",data.clone(),b,&all)?;
        all.push(stage);
        if let Some(state)=retention_state::blob(&self.connection,self.profile,&digest,publication::cut(&self.connection)?)? {
            if state.availability!=retention_state::BlobAvailability::AvailableVerified {return Err(Error("ARTIFACT_UNAVAILABLE"));}
        }
        let name=artifacts::object_name(&digest)?;
        let pending=format!("observation-{}.pending",&digest[7..]);
        self.root.filesystem(raw.len().checked_add(self.profile.limit("transaction_batch_bytes")?*64).ok_or(Error("RESOURCE_LIMIT"))?)?;
        self.root.install_capture(&name,&pending,raw)?;
        let file=self.root.open_file(&name,false,false)?.ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        retention_state::installed(self,&digest,&file,&stage_intent)?;
        if verify_raw_bytes(&self.root,&self.connection,self.profile,&data,b)?!=raw {return Err(Error("IDENTITY_COLLISION"));}
        recheck()?;
        append_known(self,intent,"RECEIPT",object!({"stage_intent":stage_intent}),b,&all)
    }
}
pub fn derived_intent(role:&str,id:&str,limits:Limits)->Result<String,Error> {
    let digest=identity::content_id("contract",&object!({"role":role,"id":id}),limits)?;
    Ok(format!("command:r128:{}",&digest[digest.len()-64..digest.len()-32]))
}
pub fn physical_key(r:&Registration,e:&Value,root:&Value,file:&Value,limits:Limits)->Result<String,Error> {
    identity::content_id("observation",&object!({"kind":"PHYSICAL_RECEIPT_KEY_V1","wire":model::WIRE,"source":r.id(limits)?,"entry":e,"frame_ordinal":"0","byte_offset":"0","root":root,"file":file}),limits)
}
fn verify_bytes(root:&Root,c:&Connection,p:&OperationalProfile,data:&Value,b:&mut Budget)->Result<Vec<u8>,Error> {
    let bytes=verify_raw_bytes(root,c,p,data,b)?;
    model::event::validate(&bytes,b)?;
    Ok(bytes)
}
fn verify_raw_bytes(root:&Root,c:&Connection,p:&OperationalProfile,data:&Value,b:&mut Budget)->Result<Vec<u8>,Error> {
    let digest=model::digest(&data["blob_digest"])?;
    retention_state::check_available(c,p,digest)?;
    let count=model::count(&entry(data)?["byte_count"])?;
    if count>b.object_bytes as u64 {return Err(Error("RESOURCE_LIMIT"));}
    b.bytes(count as usize,4)?; b.memory(count as usize)?;
    let bytes=root.read(&artifacts::object_name(digest)?,count as usize)?.ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
    if bytes.len() as u64!=count || identity::blob_digest(&bytes)!=digest {return Err(Error("CORRUPT_ARTIFACT"));}
    Ok(bytes)
}
pub(super) fn visit_retained(c:&Connection,p:&OperationalProfile,b:&mut Budget,visit:&mut dyn FnMut(&str)->Result<(),Error>)->Result<(),Error> {
    for record in inventory(c,p,b)? {
        let payload=&record["record"]["payload"];
        if payload["kind"]=="STAGE" || payload["kind"]=="RECEIPT" {visit(model::digest(&observation_data(&record)["blob_digest"])?)?;}
    } Ok(())
}
impl Snapshot<'_> {
    /// Passive source-free inspection. Raw data is returned as UTF-8 text, never
    /// rounded through structural JSON's numeric representation.
    pub fn observation_inspect(&self)->Result<Value,Error> {
        require(&self._root,self.profile)?;
        let operation=self.read_operation()?;
        let result=(|| {
            let mut b=Budget::new(self.profile)?;
            let records=inventory(&self.connection,self.profile,&mut b)?;
            let mut receipts=Vec::new();
            let mut keys:std::collections::BTreeMap<String,Vec<String>>=std::collections::BTreeMap::new();
            for record in &records {
                let p=&record["record"]["payload"];
                if p["kind"]!="RECEIPT" {continue;}
                let data=observation_data(record);
                let (availability,raw)=match verify_bytes(&self._root,&self.connection,self.profile,data,&mut b) {
                    Ok(raw)=>("ORIGINAL_RETAINED",Some(String::from_utf8(raw).map_err(|_|Error("CORRUPT_STORE"))?)),
                    Err(Error("ARTIFACT_UNAVAILABLE"))=>("UNAVAILABLE",None),
                    Err(e)=>return Err(e),
                };
                if let Some(key)=data["logical_key"].as_str() {keys.entry(key.into()).or_default().push(data["blob_digest"].as_str().ok_or(Error("CORRUPT_STORE"))?.into());}
                receipts.push(object!({"native":record,"replay_capability":availability,"raw_event_utf8":raw}));
            }
            let conflicts:Vec<_>=keys.into_iter().filter(|(_,v)|v.iter().any(|s|s!=&v[0])).map(|(k,_)|k).collect();
            let result=object!({"records":records,"receipts":receipts,"conflicting_logical_keys":conflicts,"applied_cut":null,"directory_completeness":"UNKNOWN"});
            read_operation::response(self.profile,&result)?; Ok(result)
        })();
        operation.finish(&self.connection,result)
    }
}
