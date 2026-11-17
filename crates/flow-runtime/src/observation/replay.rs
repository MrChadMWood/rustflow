use super::files::ReadScope;
use flow_model::{
    Error, identity,
    observation::{self as model, Registration},
};
use flow_store::Store;
use serde_json::{Value, json};
use std::path::Path;

#[cfg(test)]
#[test]
#[ignore = "owned correction controller supplies real source descriptors and a native history"]
fn alias_list_replacement_child() {
    use std::io::{Read, Write};
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("OBSERVATION_CORRECTION_INPUT").unwrap()).unwrap(),
    )
    .unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut store = Store::open(Path::new(input["workspace"].as_str().unwrap()), &profile).unwrap();
    println!("READY");
    std::io::stdout().flush().unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
    let mut reached = false;
    let result = store.observation_invocation(|store, budget| {
        let directory = Path::new(input["directory"].as_str().unwrap());
        let scope = ReadScope::granted(directory, budget)?;
        let data = &input["data"];
        let name = model::text(&data["list_locator"])?;
        let list_file = scope.read_observed(name, budget)?;
        let registration = Registration::parse(&input["registration"], profile.limits)?;
        let list = model::CompletedList::parse(list_file.bytes(), &registration, budget)?;
        let frame = scope.read_observed(model::text(&list.entries()[0]["locator"])?, budget)?;
        assert_eq!(list_file.witness(), data["list_witness"]);
        assert_eq!(frame.witness(), data["file"]);
        // Preserve the captured inode and replace only the producer's directory
        // entry with identical bytes. Both descriptors remain held throughout.
        std::fs::rename(
            directory.join(name),
            directory.join("replaced-list-original"),
        )
        .unwrap();
        std::fs::write(directory.join(name), list_file.bytes()).unwrap();
        budget.work(16)?;
        store.observation_ingest(
            "command:r128:cccccccccccccccccccccccccccccccc",
            data.clone(),
            frame.bytes(),
            &list,
            budget,
            || {
                reached = true;
                list_file.check(&scope)?;
                frame.check(&scope)
            },
        )
    });
    assert!(
        reached,
        "replacement must reach final ALIAS recheck: {result:?}"
    );
    assert_eq!(result.unwrap_err().0, "OBSERVATION_SOURCE_CHANGED");
}

pub fn register(
    store: &mut Store<'_>,
    intent: &str,
    directory: &Path,
    registration: &Registration,
) -> Result<Value, Error> {
    store.observation_invocation(|store, b| {
        let scope = ReadScope::granted(directory, b)?;
        store.observation_register(intent, registration, scope.root_witness()?, b)
    })
}
pub fn discover(
    store: &mut Store<'_>,
    intent: &str,
    source_intent: &str,
    directory: &Path,
    limit: usize,
    continuation: Option<&str>,
) -> Result<Value, Error> {
    store.observation_invocation(|store, b| {
        if let Some(prior) = store.observation_read(intent, b)? {
            let payload = &prior["record"]["payload"];
            if payload["kind"] != "SCAN"
                || payload["data"]["source_intent"] != source_intent
                || payload["data"]["previous_scan"] != json!(continuation)
                || payload["data"]["page_limit"] != limit.to_string()
            {
                return Err(Error("INTENT_COLLISION"));
            }
            return Ok(prior);
        }
        if limit == 0 || limit > 128 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let source = store
            .observation_read(source_intent, b)?
            .ok_or(Error("OBSERVATION_SOURCE_NOT_REGISTERED"))?;
        let scope = ReadScope::granted(directory, b)?;
        if source["record"]["payload"]["kind"] != "SOURCE"
            || scope.root_witness()? != source["record"]["payload"]["data"]["root"]
        {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        let offset = if let Some(previous) = continuation {
            let previous = store
                .observation_read(previous, b)?
                .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
            let p = &previous["record"]["payload"];
            if p["kind"] != "SCAN"
                || p["data"]["source_intent"] != source_intent
                || p["data"]["directory_version"] != scope.directory_version()?
            {
                return Err(Error("INVALID_OBSERVATION_CURSOR"));
            }
            i64::try_from(model::count(&p["data"]["next_offset"])?)
                .map_err(|_| Error("INVALID_OBSERVATION_CURSOR"))?
        } else {
            0
        };
        let page = scope.listed(b, limit, offset)?;
        store.observation_scan(intent, source_intent, page, continuation, limit, b)
    })
}
/// One explicit immutable discovery-cursor entry per invocation. The caller
/// persists/uses next_candidate; a fresh scan epoch discovers later arrivals.
pub fn replay(
    store: &mut Store<'_>,
    intent: &str,
    scan_intent: &str,
    index: usize,
    directory: &Path,
) -> Result<Value, Error> {
    let request = ReplayRequest {
        intent,
        scan_intent,
        index,
        directory,
    };
    store.observation_invocation(|store, budget| replay_admitted(store, &request, budget))
}

struct ReplayRequest<'a> {
    intent: &'a str,
    scan_intent: &'a str,
    index: usize,
    directory: &'a Path,
}

fn failure(status: &str) -> Error {
    match status {
        "CHANGED" => Error("OBSERVATION_SOURCE_CHANGED"),
        "INCOMPLETE" => Error("OBSERVATION_SOURCE_UNAVAILABLE"),
        _ => Error("OBSERVATION_SOURCE_CORRUPT"),
    }
}

fn replay_admitted(
    store: &mut Store<'_>,
    request: &ReplayRequest<'_>,
    budget: &mut model::Budget,
) -> Result<Value, Error> {
    let next = request
        .index
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    // A committed original or alias intent resolves without source access.
    if let Some(prior) = store.observation_read(request.intent, budget)? {
        let payload = &prior["record"]["payload"];
        let kind = payload["kind"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let data = if kind == "RECEIPT" {
            &prior["stage"]["record"]["payload"]["data"]
        } else {
            &payload["data"]
        };
        if data["scan_intent"] != request.scan_intent
            || data["candidate_index"] != request.index.to_string()
        {
            return Err(Error("INTENT_COLLISION"));
        }
        if kind == "OUTCOME" {
            if data["status"] != "INGESTED_LIST" {
                return Err(failure(model::text(&data["status"])?));
            }
            return Ok(
                json!({"receipts":[], "list_outcome":prior, "source_access":"NOT_REQUIRED", "next_candidate":next.to_string(), "applied_cut":null}),
            );
        }
        if !["RECEIPT", "ALIAS"].contains(&kind) || data["list_complete"] != true {
            return Err(Error("INTENT_COLLISION"));
        }
        let mut receipts = Vec::new();
        for id in data["previous_receipts"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            receipts.push(
                store
                    .observation_read(model::text(id)?, budget)?
                    .ok_or(Error("CORRUPT_STORE"))?,
            );
        }
        receipts.push(if kind == "ALIAS" {
            prior["target"].clone()
        } else {
            prior
        });
        return Ok(
            json!({"receipts":receipts, "source_access":"NOT_REQUIRED", "next_candidate":next.to_string(), "applied_cut":null}),
        );
    }
    let scan = store
        .observation_read(request.scan_intent, budget)?
        .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
    if scan["record"]["payload"]["kind"] != "SCAN" {
        return Err(Error("INVALID_OBSERVATION_CURSOR"));
    }
    let scan_data = &scan["record"]["payload"]["data"];
    let candidate = scan_data["candidates"]
        .as_array()
        .and_then(|a| a.get(request.index))
        .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
    let source_intent = model::text(&scan_data["source_intent"])?;
    let source = store
        .observation_read(source_intent, budget)?
        .ok_or(Error("CORRUPT_STORE"))?;
    let name = model::locator(&candidate["locator"])?;
    match capture_candidate(store, request, candidate, &source, budget) {
        Ok(receipts) => Ok(
            json!({"receipts":receipts, "next_candidate":next.to_string(), "directory_completeness":"UNKNOWN", "applied_cut":null}),
        ),
        Err(error) => {
            let status = match error.0 {
                "OBSERVATION_SOURCE_CHANGED" | "OBSERVATION_SCOPE_MISMATCH" => "CHANGED",
                "OBSERVATION_SOURCE_UNAVAILABLE" | "UNSAFE_OBSERVATION_SOURCE" => "INCOMPLETE",
                "OBSERVATION_SOURCE_CORRUPT"
                | "OBSERVATION_IMMUTABILITY_CONFLICT"
                | "INVALID_OBSERVATION_EVENT"
                | "UNSUPPORTED_OBSERVATION_EVENT"
                | "INVALID_OBSERVATION_SEAL"
                | "INVALID_OBSERVATION"
                | "INVALID_FIELDS"
                | "INVALID_JSON"
                | "DUPLICATE_KEY"
                | "DUPLICATE_JSON_KEY" => "CORRUPT",
                // Exhausted native budgets stay latched. Never create a second
                // allowance to manufacture an outcome after quota/deadline loss.
                _ => return Err(error),
            };
            store.observation_outcome(
                request.intent,
                request.scan_intent,
                name,
                status,
                &[],
                request.index,
                None,
                budget,
            )?;
            Err(failure(status))
        }
    }
}

fn capture_candidate(
    store: &mut Store<'_>,
    request: &ReplayRequest<'_>,
    candidate: &Value,
    source: &Value,
    budget: &mut model::Budget,
) -> Result<Vec<Value>, Error> {
    let source_intent = model::text(&source["receipt"]["intent_id"])?;
    let source_data = &source["record"]["payload"]["data"];
    let registration = Registration::parse(&source_data["registration"], budget.limits)?;
    if candidate["witness"].is_null() {
        return Err(Error("OBSERVATION_SOURCE_UNAVAILABLE"));
    }
    let scope = ReadScope::granted(request.directory, budget)?;
    if scope.root_witness()? != source_data["root"] {
        return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
    }
    let name = model::locator(&candidate["locator"])?;
    let list_file = scope.read_observed(name, budget)?;
    if list_file.witness() != candidate["witness"] {
        return Err(Error("OBSERVATION_SOURCE_CHANGED"));
    }
    let list = model::CompletedList::parse(list_file.bytes(), &registration, budget)?;
    let mut receipts = Vec::new();
    for (ordinal, entry) in list.entries().iter().enumerate() {
        let frame = scope.read_observed(model::locator(&entry["locator"])?, budget)?;
        if model::count(&entry["byte_count"])? != frame.bytes().len() as u64
            || entry["source_digest"] != identity::blob_digest(frame.bytes())
        {
            return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
        }
        let key = flow_store::observation_physical_key(
            &registration,
            entry,
            &source_data["root"],
            &frame.witness(),
            budget.limits,
        )?;
        let previous: Vec<_> = receipts
            .iter()
            .map(|value: &Value| value["receipt"]["intent_id"].clone())
            .collect();
        let complete = ordinal + 1 == list.entries().len();
        let data = json!({
            "source_intent":source_intent, "scan_intent":request.scan_intent,
            "list":list.value(), "list_locator":name, "list_witness":list_file.witness(),
            "entry_index":ordinal.to_string(), "root":source_data["root"], "file":frame.witness(),
            "physical_key":key, "logical_key":model::logical_key(&registration, entry, budget.limits)?,
            "blob_digest":entry["source_digest"], "capture_policy":model::POLICY, "applied_cut":null,
            "previous_receipts":previous, "list_complete":complete, "candidate_index":request.index.to_string()
        });
        let child = if complete {
            request.intent.to_owned()
        } else {
            flow_store::observation_intent(&ordinal.to_string(), request.intent, budget.limits)?
        };
        budget.work(16)?;
        let receipt =
            store.observation_ingest(&child, data, frame.bytes(), &list, budget, || {
                list_file.check(&scope)?;
                frame.check(&scope)
            })?;
        receipts.push(if receipt["record"]["payload"]["kind"] == "ALIAS" {
            receipt["target"].clone()
        } else {
            receipt
        });
    }
    if receipts.is_empty() {
        budget.work(4)?;
        list_file.check(&scope)?;
        store.observation_outcome(
            request.intent,
            request.scan_intent,
            name,
            "INGESTED_LIST",
            &receipts,
            request.index,
            Some(&list),
            budget,
        )?;
    }
    Ok(receipts)
}
