//! Native recovery inspection and explicit socket-based reconciliation.
#[cfg(target_os = "linux")]
mod combined_service;
#[cfg(target_os = "linux")]
mod inbox_service;
use super::{Output, Success};
#[cfg(target_os = "linux")]
pub(super) use crate::private_operator_config::{read_private_config, validate_private_database};
use flow_model::{
    Error, command,
    native_consumption::ConsumptionReconciliationHistory,
    native_hold::{
        HeldResolutionAction, HeldResolutionRequest, HoldDetails, HoldPage, HoldReason,
        HoldReleaseRecord, HoldSummary,
    },
    native_repeat::RepeatRisk,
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

enum Connection<'a> {
    Sqlite(&'a Path),
    #[cfg(unix)]
    Postgres(
        &'a Path,
        u16,
        &'a str,
        &'a str,
        flow_model::native_task::Deployment,
    ),
}

enum Reader {
    Sqlite(SqliteTaskStore),
    #[cfg(unix)]
    Postgres(Box<flow_store_postgres::PostgresTasks>),
}

#[cfg(unix)]
fn pg_error(error: flow_store_postgres::Error) -> Error {
    match error {
        flow_store_postgres::Error::Invariant => Error("CORRUPT_STORE"),
        _ => Error("READ_FAILED"),
    }
}

impl Connection<'_> {
    fn open(self) -> Result<Reader, Error> {
        match self {
            Self::Sqlite(path) => SqliteTaskStore::open_read_only(path)
                .map(Reader::Sqlite)
                .map_err(read_error),
            #[cfg(unix)]
            Self::Postgres(dir, port, database, role, deployment) => {
                use postgres::{Config, NoTls, config::SslMode};
                use std::time::Duration;
                let client = Config::new()
                    .host_path(dir)
                    .port(port)
                    .dbname(database)
                    .user(role)
                    .ssl_mode(SslMode::Disable)
                    .connect_timeout(Duration::from_secs(5))
                    .options("-c default_transaction_read_only=on -c statement_timeout=5000")
                    .connect(NoTls)
                    .map_err(|_| Error("READ_FAILED"))?;
                flow_store_postgres::PostgresTasks::attach(client, deployment)
                    .map(|store| Reader::Postgres(Box::new(store)))
                    .map_err(pg_error)
            }
        }
    }
}

macro_rules! reader_methods {
    ($(fn $name:ident($($arg:ident: $ty:ty),*) -> $result:ty;)*) => {
        impl Reader { $(fn $name(&self, $($arg: $ty),*) -> Result<$result, Error> {
            match self {
                Self::Sqlite(store) => store.$name($($arg),*).map_err(read_error),
                #[cfg(unix)]
                Self::Postgres(store) => store.$name($($arg),*).map_err(pg_error),
            }
        })* }
    };
}

reader_methods! {
    fn list_holds(after: Option<i64>, limit: u32) -> HoldPage;
    fn inspect_hold(id: &InvocationId) -> Option<HoldDetails>;
    fn lookup_hold_release(id: &InvocationId) -> Option<HoldReleaseRecord>;
    fn lookup_dispatch_gate_seal(id: &InvocationId) -> Option<flow_model::native_dispatch_gate::DispatchGateSealRecord>;
    fn lookup_non_start_eligibility(id: &InvocationId) -> Option<flow_model::native_non_start::NonStartEligibilityRequest>;
    fn lookup_deliberate_repeat(id: &InvocationId) -> Option<flow_model::native_repeat::DeliberateRepeatRequest>;
    fn lookup_once_recovery(id: &InvocationId) -> Option<flow_model::once_recovery::OnceRecoveryRequest>;
    fn lookup_held_resolutions(id: &InvocationId) -> Vec<(HeldResolutionRequest, i64)>;
    fn lookup_consumption_reconciliation(id: &InvocationId) -> Option<flow_model::native_consumption::ConsumptionReconciliationRecord>;
}

fn connection(args: &[OsString]) -> Result<(Connection<'_>, &[OsString]), Error> {
    let [first, rest @ ..] = args else {
        return Err(INVALID);
    };
    if first == "--postgres-socket" {
        #[cfg(not(unix))]
        return Err(Error("UNSUPPORTED_POSTGRES_SOCKET"));
        #[cfg(unix)]
        {
            let [dir, port, database, role, namespace, incarnation, tail @ ..] = rest else {
                return Err(INVALID);
            };
            let dir = Path::new(dir);
            let port: u16 = number(port)?;
            if !dir.is_absolute() || port == 0 {
                return Err(INVALID);
            }
            let database = stable(database)?;
            let role = stable(role)?;
            let deployment = flow_model::native_task::Deployment {
                namespace: stable(namespace)?.into(),
                incarnation: stable(incarnation)?.into(),
            };
            return Ok((
                Connection::Postgres(dir, port, database, role, deployment),
                tail,
            ));
        }
    }
    Ok((Connection::Sqlite(Path::new(first)), rest))
}

fn stable(raw: &OsString) -> Result<&str, Error> {
    raw.to_str()
        .filter(|value| flow_model::native_task::valid_key(value))
        .ok_or(INVALID)
}

pub(super) fn execute(args: &[OsString]) -> Result<Output, Error> {
    let [action, rest @ ..] = args else {
        return Err(INVALID);
    };
    let action = action.to_str().ok_or(INVALID)?;
    if action == "serve-combined-once" {
        #[cfg(target_os = "linux")]
        return combined_service::execute(rest).map(output);
        #[cfg(not(target_os = "linux"))]
        return Err(Error("UNSUPPORTED_COMBINED_RECONCILIATION"));
    }
    if action == "reconcile-combined" {
        #[cfg(target_os = "linux")]
        return reconcile_combined(rest);
        #[cfg(not(target_os = "linux"))]
        return Err(Error("UNSUPPORTED_COMBINED_RECONCILIATION"));
    }
    if matches!(action, "serve-once-recovery-once" | "record-once-recovery") {
        #[cfg(target_os = "linux")]
        return inbox_service::execute(action, rest).map(output);
        #[cfg(not(target_os = "linux"))]
        return Err(Error("UNSUPPORTED_ONCE_RECOVERY_RECORDING"));
    }
    if matches!(
        action,
        "serve-inbox-once"
            | "reconcile-inbox"
            | "serve-inbox-stop-once"
            | "stop-and-release-inbox"
            | "serve-seal-once"
            | "seal-non-start"
            | "serve-eligibility-once"
            | "record-eligibility"
            | "serve-repeat-once"
            | "record-deliberate-repeat"
            | "serve-held-resolution-once"
            | "record-held-resolution"
    ) {
        #[cfg(target_os = "linux")]
        return inbox_service::execute(action, rest).map(output);
        #[cfg(not(target_os = "linux"))]
        return Err(Error("UNSUPPORTED_INBOX_RECOVERY"));
    }
    let (connection, rest) = connection(rest)?;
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
            let page = connection.open()?.list_holds(after, limit)?;
            let holds: Vec<_> = page.holds.iter().map(summary).collect();
            json!({"holds":holds,"scanned":page.scanned,"next":page.next.map(|n| n.to_string())})
        }
        "hold"
        | "release"
        | "reconciliation"
        | "seal"
        | "eligibility"
        | "deliberate-repeat"
        | "held-resolutions"
        | "once-recovery"
        | "combined-reconciliation" => {
            let [run, revision, task] = rest else {
                return Err(INVALID);
            };
            let id = InvocationId {
                run: stable(run)?.into(),
                revision: stable(revision)?.into(),
                task: stable(task)?.into(),
            };
            if !id.is_valid() {
                return Err(INVALID);
            }
            if action == "combined-reconciliation" {
                return combined_history(connection, id);
            }
            let store = connection.open()?;
            if action == "held-resolutions" {
                let records: Vec<_> = store.lookup_held_resolutions(&id)?.into_iter().map(|(audit, generation)| {
                    let action = match audit.action {
                        HeldResolutionAction::KeepHeld => "keep_held",
                        HeldResolutionAction::Abandon => "abandon",
                    };
                    json!({"authority":audit.authority,"hold":details(&audit.hold),"action":action,
                        "actor":audit.actor.as_str(),"reason":audit.reason.as_str(),"audit_generation":generation.to_string()})
                }).collect();
                return Ok(output(json!({"invocation":id,"records":records})));
            }
            let record = match action {
                "hold" => store.inspect_hold(&id)?.map(|record| details(&record)),
                "seal" => store.lookup_dispatch_gate_seal(&id)?.map(|record| json!({
                    "authority":record.authority,"original":details(&record.original),"actor":record.actor.as_str(),
                    "reason":record.reason.as_str(),"decision":"sealed_without_authorization",
                })),
                "eligibility" => store.lookup_non_start_eligibility(&id)?.map(|record| json!({
                    "authority":record.authority,"original":record.original,"attempt":record.attempt.as_str(),
                    "hold_generation":record.hold_generation.to_string(),"replacement":record.replacement,
                    "actor":record.actor.as_str(),"reason":record.reason.as_str(),
                })),
                "release" => store.lookup_hold_release(&id)?.map(|record| json!({
                    "authority":record.authority,"original":details(&record.hold),"actor":record.actor.as_str(),
                    "reason":record.reason.as_str(),"assessment_digest":record.evidence,
                    "resolution_generation":record.receipt.release_generation.to_string(),
                })),
                "deliberate-repeat" => store.lookup_deliberate_repeat(&id)?.map(|record| {
                    let risk = match record.risk {
                        RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects => "possible_overlap_and_duplicate_effects",
                    };
                    json!({"authority":record.authority,"original":details(&record.original),
                        "actor":record.actor.as_str(),"reason":record.reason.as_str(),
                        "replacement":record.replacement,"risk":risk})
                }),
                "once-recovery" => store.lookup_once_recovery(&id)?.map(once_recovery),
                _ => store.lookup_consumption_reconciliation(&id)?.map(|record| json!({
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
    Ok(output(data))
}

fn output(data: Value) -> Output {
    Output {
        success: Success {
            data,
            outcomes: command::no_domain_outcomes(),
        },
        output_limit: Some(OUTPUT_LIMIT),
    }
}

#[cfg(target_os = "linux")]
fn reconcile_combined(args: &[OsString]) -> Result<Output, Error> {
    use flow_model::{native_task::Deployment, protected_admission::StableKey};
    use flow_runtime::operator_recovery::unix_combined::{
        CombinedOperatorError, CombinedReconciliationSelection, wire,
    };
    let [
        socket,
        uid,
        namespace,
        incarnation,
        run,
        revision,
        task,
        attempt,
        generation,
    ] = args
    else {
        return Err(INVALID);
    };
    let selection = CombinedReconciliationSelection {
        deployment: Deployment {
            namespace: stable(namespace)?.into(),
            incarnation: stable(incarnation)?.into(),
        },
        invocation: InvocationId {
            run: stable(run)?.into(),
            revision: stable(revision)?.into(),
            task: stable(task)?.into(),
        },
        attempt: StableKey::new(stable(attempt)?).map_err(|_| INVALID)?,
        hold_generation: number(generation)?,
    };
    let socket = Path::new(socket);
    if selection.hold_generation <= 0
        || socket.as_os_str().is_empty()
        || socket.as_os_str().as_encoded_bytes().starts_with(b"-")
    {
        return Err(INVALID);
    }
    wire::request(socket, number(uid)?, &selection).map_err(|error| match error {
        CombinedOperatorError::Denied => Error("OPERATOR_DENIED"),
        CombinedOperatorError::DecisionUnconfirmed => Error("DECISION_UNCONFIRMED"),
    })?;
    Ok(output(json!({"schema":1,"confirmed":true})))
}

fn combined_history(connection: Connection<'_>, id: InvocationId) -> Result<Output, Error> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (connection, id);
        Err(Error("UNSUPPORTED_COMBINED_RECONCILIATION"))
    }
    #[cfg(target_os = "linux")]
    {
        let Connection::Sqlite(path) = connection else {
            return Err(Error("UNSUPPORTED_COMBINED_RECONCILIATION"));
        };
        let store = SqliteTaskStore::open_read_only(path).map_err(read_error)?;
        let record = store
            .lookup_combined_reconciliation(&id)
            .map_err(read_error)?;
        let record = record.map(|record| -> Result<Value, Error> {
            let request = record.request;
            let bundle: Value = serde_json::from_slice(request.bundle.canonical_bytes())
                .map_err(|_| Error("CORRUPT_STORE"))?;
            Ok(json!({
                "authority":request.authority,"original":details(&request.hold),
                "actor":request.actor.as_str(),"reason":request.reason.as_str(),
                "commit":request.commit.as_str(),
                "resolution_generation":record.result.resolution_generation.to_string(),
                "contract_digest":request.contract_digest,"finality_digest":request.finality_digest,
                "confirmation":request.confirmation,"bundle":bundle,
                "outcome_digest":record.result.receipt.completion.outcome,
            }))
        }).transpose()?;
        Ok(output(
            json!({"invocation":id,"found":record.is_some(),"record":record}),
        ))
    }
}

fn once_recovery(record: flow_model::once_recovery::OnceRecoveryRequest) -> Value {
    use flow_model::once_recovery::OnceRecoveryAction;
    let (action, evidence) = match record.action {
        OnceRecoveryAction::NonStart { seal } => (
            "non_start",
            json!({
                "authority":seal.authority,"original":details(&seal.original),
                "actor":seal.actor.as_str(),"reason":seal.reason.as_str(),
            }),
        ),
        OnceRecoveryAction::DeliberateRepeat { risk } => {
            let risk = match risk {
                RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects => {
                    "possible_overlap_and_duplicate_effects"
                }
            };
            ("deliberate_repeat", json!({"risk":risk}))
        }
    };
    json!({"authority":record.authority,"original":details(&record.original),
        "replacement":record.replacement,"actor":record.actor.as_str(),"reason":record.reason.as_str(),
        "action":action,"evidence":evidence})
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
