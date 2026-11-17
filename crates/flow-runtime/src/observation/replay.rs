use super::files::ReadScope;
use flow_model::{Error, observation::{self as model, Registration}, identity};
use flow_store::Store;
use serde_json::{Value,json};
use std::path::Path;

pub fn register(store:&mut Store<'_>,intent:&str,directory:&Path,registration:&Registration)->Result<Value,Error> {
    store.observation_invocation(|store,b| {
        let scope=ReadScope::granted(directory,b)?;
        store.observation_register(intent,registration,scope.root_witness()?,b)
    })
}
pub fn discover(store:&mut Store<'_>,intent:&str,source_intent:&str,directory:&Path,limit:usize,continuation:Option<&str>)->Result<Value,Error> {
    store.observation_invocation(|store,b| {
        if let Some(prior)=store.observation_read(intent,b)? {return Ok(prior);}
        if limit==0 || limit>128 {return Err(Error("RESOURCE_LIMIT"));}
        let source=store.observation_read(source_intent,b)?.ok_or(Error("OBSERVATION_SOURCE_NOT_REGISTERED"))?;
        let scope=ReadScope::granted(directory,b)?;
        if source["record"]["payload"]["kind"]!="SOURCE" || scope.root_witness()?!=source["record"]["payload"]["data"]["root"] {return Err(Error("OBSERVATION_SCOPE_MISMATCH"));}
        let offset=if let Some(previous)=continuation {
            let previous=store.observation_read(previous,b)?.ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
            let p=&previous["record"]["payload"];
            if p["kind"]!="SCAN" || p["data"]["source_intent"]!=source_intent || p["data"]["directory_version"]!=scope.directory_version()? {return Err(Error("INVALID_OBSERVATION_CURSOR"));}
            i64::try_from(model::count(&p["data"]["next_offset"])?).map_err(|_|Error("INVALID_OBSERVATION_CURSOR"))?
        } else {0};
        let page=scope.listed(b,limit,offset)?;
        store.observation_scan(intent,source_intent,page,continuation,b)
    })
}
/// One explicit immutable discovery-cursor entry per invocation. The caller
/// persists/uses next_candidate; a fresh scan epoch discovers later arrivals.
pub fn replay(store:&mut Store<'_>,intent:&str,scan_intent:&str,index:usize,directory:&Path)->Result<Value,Error> {
    store.observation_invocation(|store,b| {
        // Original committed native intent resolves without source access.
        if let Some(prior)=store.observation_read(intent,b)? {
            let p=&prior["record"]["payload"];
            let data=&prior["stage"]["record"]["payload"]["data"];
            if p["kind"]!="RECEIPT" || data["list_complete"]!=true || data["scan_intent"]!=scan_intent || data["candidate_index"]!=index.to_string() {return Err(Error("INTENT_COLLISION"));}
            let mut receipts=Vec::new();
            for id in data["previous_receipts"].as_array().ok_or(Error("CORRUPT_STORE"))? {receipts.push(store.observation_read(model::text(id)?,b)?.ok_or(Error("CORRUPT_STORE"))?);}
            receipts.push(prior);
            return Ok(json!({"receipts":receipts,"source_access":"NOT_REQUIRED","next_candidate":index.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string(),"applied_cut":null}));
        }
        let scan=store.observation_read(scan_intent,b)?.ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
        if scan["record"]["payload"]["kind"]!="SCAN" {return Err(Error("INVALID_OBSERVATION_CURSOR"));}
        let scan_data=&scan["record"]["payload"]["data"];
        let candidate=scan_data["candidates"].as_array().and_then(|a|a.get(index)).ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
        let source_intent=model::text(&scan_data["source_intent"])?;
        let source=store.observation_read(source_intent,b)?.ok_or(Error("CORRUPT_STORE"))?;
        let sd=&source["record"]["payload"]["data"];
        let registration=Registration::parse(&sd["registration"],b.limits)?;
        let scope=ReadScope::granted(directory,b)?;
        if scope.root_witness()?!=sd["root"] {return Err(Error("OBSERVATION_SCOPE_MISMATCH"));}
        let name=model::locator(&candidate["locator"])?;
        let list_file=scope.read_observed(name,b)?;
        if list_file.witness()!=candidate["witness"] {return Err(Error("OBSERVATION_SOURCE_CHANGED"));}
        let list=model::CompletedList::parse(list_file.bytes(),&registration,b)?;
        // V1 invocation admits one complete list's bounded prefix. Profiles may
        // refuse larger lists; no completed-list outcome is emitted on failure.
        let mut receipts=Vec::new();
        for (ordinal,entry) in list.entries().iter().enumerate() {
            let frame=scope.read_observed(model::locator(&entry["locator"])?,b)?;
            if model::count(&entry["byte_count"])?!=frame.bytes().len() as u64 || entry["source_digest"]!=identity::blob_digest(frame.bytes()) {return Err(Error("OBSERVATION_SOURCE_CORRUPT"));}
            let key=flow_store::observation_physical_key(&registration,entry,&sd["root"],&frame.witness(),b.limits)?;
            let previous:Vec<_>=receipts.iter().map(|v:&Value|v["receipt"]["intent_id"].clone()).collect();
            let data=json!({"source_intent":source_intent,"scan_intent":scan_intent,"list":list.value(),"list_locator":name,"list_witness":list_file.witness(),"entry_index":ordinal.to_string(),"root":sd["root"],"file":frame.witness(),"physical_key":key,"logical_key":model::logical_key(&registration,entry,b.limits)?,"blob_digest":entry["source_digest"],"capture_policy":model::POLICY,"applied_cut":null,"previous_receipts":previous,"list_complete":ordinal+1==list.entries().len(),"candidate_index":index.to_string()});
            let child=if ordinal+1==list.entries().len() {intent.to_owned()} else {flow_store::observation_intent(&ordinal.to_string(),intent,b.limits)?};
            b.work(16)?; // Both held-file/current-entry checks at two boundaries.
            let receipt=store.observation_ingest(&child,data,frame.bytes(),&list,b,|| {list_file.check(&scope)?; frame.check(&scope)})?;
            receipts.push(receipt);
        }
        if receipts.is_empty() {store.observation_outcome(intent,scan_intent,name,"INGESTED_LIST",&receipts,index,b)?;}
        Ok(json!({"receipts":receipts,"next_candidate":(index+1).to_string(),"directory_completeness":"UNKNOWN","applied_cut":null}))
    })
}
