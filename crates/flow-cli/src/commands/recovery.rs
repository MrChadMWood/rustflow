//! Read-only operator inspection of a dedicated native SQLite database.
use super::{Output, Success};
use flow_model::{
    Error, command,
    native_consumption::ConsumptionReconciliationHistory,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_task::{InvocationId, MAX_DISCOVERY_PAGE},
    protected_admission::WriteScope,
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const INVALID: Error = Error("INVALID_ARGUMENTS");
const OUTPUT_LIMIT: usize = 512 * 1024;

fn read_error(error: CommandError) -> Error {
    match error {
        CommandError::Format => Error("CORRUPT_STORE"),
        _ => Error("READ_FAILED"),
    }
}

pub(super) fn execute(args: &[OsString]) -> Result<Output, Error> {
    let [action, path, rest @ ..] = args else {
        return Err(INVALID);
    };
    let action = action.to_str().ok_or(INVALID)?;
    let path = Path::new(path);
    let data = match action {
        "list" => {
            let (limit, after) = match rest {
                [flag, limit] if flag == "--limit" => (number(limit)?, None),
                [flag, limit, cursor, after] if flag == "--limit" && cursor == "--after" => {
                    (number(limit)?, Some(number::<i64>(after)?))
                }
                _ => return Err(INVALID),
            };
            if !(1..=MAX_DISCOVERY_PAGE).contains(&limit) || after.is_some_and(|n| n <= 0) {
                return Err(INVALID);
            }
            let store = SqliteTaskStore::open_read_only(path).map_err(read_error)?;
            let page = store.list_holds(after, limit).map_err(read_error)?;
            let holds: Vec<_> = page.holds.iter().map(summary).collect();
            json!({"holds":holds,"scanned":page.scanned,"next":page.next.map(|n| n.to_string())})
        }
        "hold" | "release" | "reconciliation" => {
            let [run, revision, task] = rest else {
                return Err(INVALID);
            };
            let key = |value: &OsString| value.to_str().map(str::to_owned).ok_or(INVALID);
            let id = InvocationId {
                run: key(run)?,
                revision: key(revision)?,
                task: key(task)?,
            };
            if !id.is_valid() {
                return Err(INVALID);
            }
            let store = SqliteTaskStore::open_read_only(path).map_err(read_error)?;
            let record = match action {
                "hold" => store.inspect_hold(&id).map_err(read_error)?.map(|record| details(&record)),
                "release" => store.lookup_hold_release(&id).map_err(read_error)?.map(|record| json!({
                    "authority":record.authority,"original":details(&record.hold),"actor":record.actor.as_str(),
                    "reason":record.reason.as_str(),"assessment_digest":record.evidence,
                    "resolution_generation":record.receipt.release_generation.to_string(),
                })),
                _ => store.lookup_consumption_reconciliation(&id).map_err(read_error)?.map(|record| json!({
                    "authority":record.authority,"original":details(&record.original.hold),"actor":record.actor.as_str(),
                    "reason":record.reason.as_str(),"resolution_generation":record.result.resolution_generation.to_string(),
                    "receipt":record.result.receipt,"operation":record.confirmation.operation(),
                    "selection_digest":record.confirmation.selection_digest(),"destination_receipt_digest":record.confirmation.receipt_digest(),
                })),
            };
            json!({"invocation":id,"found":record.is_some(),"record":record})
        }
        _ => return Err(INVALID),
    };
    Ok(Output {
        success: Success {
            data,
            outcomes: command::no_domain_outcomes(),
        },
        output_limit: Some(OUTPUT_LIMIT),
    })
}

fn number<T: std::str::FromStr>(raw: &OsString) -> Result<T, Error> {
    let value = raw.to_str().ok_or(INVALID)?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(INVALID);
    }
    value.parse().map_err(|_| INVALID)
}

fn summary(hold: &HoldSummary) -> Value {
    let reason = match &hold.reason {
        HoldReason::PriorDispatchUnresolved => json!({"kind":"prior_dispatch_unresolved"}),
        HoldReason::CancelledAfterAdmission => json!({"kind":"cancelled_after_admission"}),
        HoldReason::AcceptedFailure { commit } => {
            json!({"kind":"accepted_failure","commit":commit})
        }
    };
    json!({"invocation":hold.invocation,"attempt":hold.attempt,"epoch":hold.epoch,"generation":hold.generation.to_string(),"reason":reason})
}

fn details(hold: &HoldDetails) -> Value {
    let scopes: Vec<_> = hold.writes.scopes().iter().map(|scope| match scope {
        WriteScope::Resource(key) => json!({"kind":"resource","name":key.as_str()}),
        WriteScope::Asset { asset, partition } => json!({"kind":"asset","asset":asset.as_str(),"partition":partition.as_ref().map(|key| key.as_str())}),
    }).collect();
    json!({"summary":summary(&hold.summary),"namespace":hold.writes.namespace().as_str(),"scopes":scopes})
}
