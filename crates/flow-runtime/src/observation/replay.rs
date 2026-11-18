use super::files::ReadScope;
use flow_model::{
    Error, identity,
    observation::{self as model, Registration},
};
use flow_store::Store;
use serde_json::{Value, json};
use std::path::Path;

#[cfg(test)]
thread_local! {
    static PAUSE_AFTER_PREFIX: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
#[test]
#[ignore = "owned controller supplies real multi-member and replacement candidates"]
fn parent_prefix_binding_child() {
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
    let parent = "command:r128:dddddddddddddddddddddddddddddddd";
    let scan = input["scan"].as_str().unwrap();
    let index = input["index"].as_u64().unwrap() as usize;
    let directory = Path::new(input["directory"].as_str().unwrap());
    if input["alias_prefix"] == true {
        replay(
            &mut store,
            "command:r128:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            scan,
            input["single_index"].as_u64().unwrap() as usize,
            directory,
        )
        .unwrap();
    }
    PAUSE_AFTER_PREFIX.set(true);
    assert_eq!(
        replay(&mut store, parent, scan, index, directory)
            .unwrap_err()
            .0,
        "OBSERVATION_TEST_PREFIX_PAUSED"
    );
    let first = flow_store::observation_intent("0", parent, profile.limits).unwrap();
    store
        .observation_invocation(|store, budget| {
            let child = store.observation_read(&first, budget)?.unwrap();
            assert_eq!(replay_data(&child)["list_complete"], false);
            assert!(store.observation_read(parent, budget)?.is_none());
            Ok(())
        })
        .unwrap();
    println!("PREFIX_READY");
    std::io::stdout().flush().unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
    for (replacement_scan, replacement_index) in [
        (scan, input["empty_index"].as_u64().unwrap() as usize),
        (scan, input["single_index"].as_u64().unwrap() as usize),
        (input["other_scan"].as_str().unwrap(), index),
    ] {
        if replacement_scan == scan && replacement_index == index {
            continue;
        }
        assert_eq!(
            replay(
                &mut store,
                parent,
                replacement_scan,
                replacement_index,
                directory
            )
            .unwrap_err()
            .0,
            "INTENT_COLLISION"
        );
    }
    println!("REFUSED");
    std::io::stdout().flush().unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
    let continuation = replay(&mut store, parent, scan, index, directory);
    let completed =
        if input["alias_prefix"] == true && matches!(continuation, Err(Error("RESOURCE_LIMIT"))) {
            // This larger alias history can commit the final STAGE before its
            // invocation expires. Require that actual durable progress, then resume
            // through a second ordinary public invocation, not a renewed helper pool.
            let stage_id = flow_store::observation_intent("stage", parent, profile.limits).unwrap();
            store
                .observation_invocation(|store, budget| {
                    let stage = store.observation_read(&stage_id, budget)?.unwrap();
                    assert_eq!(stage["record"]["payload"]["kind"], "STAGE");
                    assert_eq!(replay_data(&stage)["list_complete"], true);
                    Ok(())
                })
                .unwrap();
            println!("ALIAS_CONTINUATION_STAGE_RETRY");
            replay(&mut store, parent, scan, index, directory).unwrap()
        } else {
            continuation.unwrap()
        };
    assert_eq!(completed["receipts"].as_array().unwrap().len(), 2);
    std::fs::rename(directory, directory.with_extension("offline")).unwrap();
    let original = replay(&mut store, parent, scan, index, directory).unwrap();
    assert_eq!(original["source_access"], "NOT_REQUIRED");
    assert_eq!(original["receipts"], completed["receipts"]);
}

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

fn replay_data(record: &Value) -> &Value {
    if record["record"]["payload"]["kind"] == "RECEIPT" {
        &record["stage"]["record"]["payload"]["data"]
    } else {
        &record["record"]["payload"]["data"]
    }
}

fn replay_list(record: &Value) -> &Value {
    let data = replay_data(record);
    if record["record"]["payload"]["kind"] == "ALIAS" {
        if data["list_capture"].is_null() {
            &record["target"]["stage"]["record"]["payload"]["data"]["list"]
        } else {
            &data["list_capture"]["list"]
        }
    } else {
        &data["list"]
    }
}

/// The first immutable child (or its durable stage) already binds a partially
/// executed parent. A single-member replay can instead stop at the parent stage.
/// Authenticate these existing native records before interpreting any terminal
/// parent or choosing a new candidate; no new durable request kind is needed.
fn replay_prefix(
    store: &Store<'_>,
    request: &ReplayRequest<'_>,
    budget: &mut model::Budget,
) -> Result<Option<Value>, Error> {
    let first = flow_store::observation_intent("0", request.intent, budget.limits)?;
    let first_stage = flow_store::observation_intent("stage", &first, budget.limits)?;
    let parent_stage = flow_store::observation_intent("stage", request.intent, budget.limits)?;
    for (id, stage, complete) in [
        (first, false, false),
        (first_stage, true, false),
        (parent_stage, true, true),
    ] {
        if let Some(record) = store.observation_read(&id, budget)? {
            let kind = &record["record"]["payload"]["kind"];
            let data = replay_data(&record);
            if (stage && kind != "STAGE")
                || (!stage && kind != "RECEIPT" && kind != "ALIAS")
                || data["scan_intent"] != request.scan_intent
                || data["candidate_index"] != request.index.to_string()
                || data["list_complete"] != complete
                || (!complete && data["entry_index"] != "0")
            {
                return Err(Error("INTENT_COLLISION"));
            }
            // A receipt authenticates its own stage. A surviving first stage
            // also binds the request if publication stopped before its receipt.
            return Ok(Some(record));
        }
    }
    Ok(None)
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
    let prefix = replay_prefix(store, request, budget)?;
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
    match capture_candidate(store, request, candidate, &source, prefix, budget) {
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
    mut prefix: Option<Value>,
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
    budget.bytes(list_file.bytes().len(), 1)?;
    if prefix
        .as_ref()
        .is_some_and(|record| replay_list(record) != list.value())
    {
        return Err(Error("INTENT_COLLISION"));
    }
    let mut receipts = Vec::new();
    for (ordinal, entry) in list.entries().iter().enumerate() {
        if ordinal == 0
            && prefix.as_ref().is_some_and(|record| {
                let kind = &record["record"]["payload"]["kind"];
                (kind == "RECEIPT" || kind == "ALIAS")
                    && replay_data(record)["list_complete"] == false
            })
        {
            // The original child and retained bytes were authenticated by this
            // operation's native read. Continue without reingesting that child.
            let mut record = prefix.take().ok_or(Error("CORRUPT_STORE"))?;
            receipts.push(if record["record"]["payload"]["kind"] == "ALIAS" {
                record
                    .get_mut("target")
                    .ok_or(Error("CORRUPT_STORE"))?
                    .take()
            } else {
                record
            });
            continue;
        }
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
        #[cfg(test)]
        if !complete && ordinal == 0 && PAUSE_AFTER_PREFIX.replace(false) {
            return Err(Error("OBSERVATION_TEST_PREFIX_PAUSED"));
        }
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
