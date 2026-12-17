//! Shared public local operator boundary; no worker or dispatch grants.
use flow_model::{
    Error,
    native_hold::{ExclusionReleaseRecord, HoldDetails, HoldPage, HoldReason, HoldSummary},
    native_task::{InvocationId, MAX_DISCOVERY_PAGE, TaskCommands, valid_key},
    protected_admission::WriteScope,
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const INVALID: Error = Error("INVALID_ARGUMENTS");

pub(crate) fn read_error(error: CommandError) -> Error {
    match error {
        CommandError::Format => Error("CORRUPT_STORE"),
        _ => Error("READ_FAILED"),
    }
}

pub(crate) fn stable(raw: &OsString) -> Result<&str, Error> {
    raw.to_str().filter(|value| valid_key(value)).ok_or(INVALID)
}

pub(crate) fn invocation(
    run: &OsString,
    revision: &OsString,
    task: &OsString,
) -> Result<InvocationId, Error> {
    let id = InvocationId {
        run: stable(run)?.into(),
        revision: stable(revision)?.into(),
        task: stable(task)?.into(),
    };
    id.is_valid().then_some(id).ok_or(INVALID)
}

pub(crate) fn number<T: std::str::FromStr>(raw: &OsString) -> Result<T, Error> {
    let value = raw.to_str().ok_or(INVALID)?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(INVALID);
    }
    value.parse().map_err(|_| INVALID)
}

#[cfg(target_os = "linux")]
pub(crate) fn release_without_repeat(args: &[OsString]) -> Result<Value, Error> {
    use flow_model::{
        native_hold::ExclusionReleaseSelection, native_task::Deployment,
        protected_admission::StableKey,
    };
    let [
        db,
        namespace,
        incarnation,
        run,
        revision,
        task,
        attempt,
        generation,
        actor,
        reason,
    ] = args
    else {
        return Err(INVALID);
    };
    let key = |value| StableKey::new(stable(value)?).map_err(|_| INVALID);
    let request = ExclusionReleaseSelection {
        authority: Deployment {
            namespace: stable(namespace)?.into(),
            incarnation: stable(incarnation)?.into(),
        },
        invocation: invocation(run, revision, task)?,
        attempt: key(attempt)?,
        hold_generation: number(generation)?,
        actor: key(actor)?,
        reason: key(reason)?,
    };
    if request.hold_generation <= 0 {
        return Err(INVALID);
    }
    let path = Path::new(db);
    crate::private_operator_config::validate_private_database(
        path,
        rustix::process::geteuid().as_raw(),
    )
    .map_err(|_| Error("EXCLUSION_RELEASE_DENIED"))?;
    let mut store = SqliteTaskStore::open(path).map_err(read_error)?;
    let record = store
        .release_without_repeat(&request)
        .map_err(|err| match err {
            CommandError::Rejected(_) => Error("EXCLUSION_RELEASE_DENIED"),
            _ => Error("EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY"),
        })?;
    Ok(exclusion_record(&record))
}

pub(crate) fn exclusion_history(path: &Path, id: &InvocationId) -> Result<Value, Error> {
    let store = SqliteTaskStore::open_read_only(path).map_err(read_error)?;
    let record = store.lookup_exclusion_release(id).map_err(read_error)?;
    Ok(json!({"invocation":id,"found":record.is_some(),
        "record":record.as_ref().map(exclusion_record)}))
}

pub(crate) fn local_authority(path: &Path) -> Result<Value, Error> {
    let store = SqliteTaskStore::open_read_only(path).map_err(read_error)?;
    Ok(json!(store.deployment()))
}

fn exclusion_record(record: &ExclusionReleaseRecord) -> Value {
    json!({
        "action":"release_without_repeat",
        "authority":record.authority,"original":details(&record.hold),
        "actor":record.actor.as_str(),"reason":record.reason.as_str(),
        "resolution_generation":record.receipt.release_generation.to_string(),
    })
}

/// `--limit N [--after GENERATION]` for one bounded hold-discovery page.
pub(crate) fn list_page(rest: &[OsString]) -> Result<(u32, Option<i64>), Error> {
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
    Ok((limit, after))
}

pub(crate) fn hold_page(page: &HoldPage) -> Value {
    let holds: Vec<_> = page.holds.iter().map(summary).collect();
    json!({"holds":holds,"scanned":page.scanned,"next":page.next.map(|n| n.to_string())})
}

pub(crate) fn summary(hold: &HoldSummary) -> Value {
    let reason = match &hold.reason {
        HoldReason::PriorDispatchUnresolved => json!({"kind":"prior_dispatch_unresolved"}),
        HoldReason::CancelledAfterAdmission => json!({"kind":"cancelled_after_admission"}),
        HoldReason::AcceptedFailure { commit } => {
            json!({"kind":"accepted_failure","commit":commit})
        }
    };
    json!({"invocation":hold.invocation,"attempt":hold.attempt,"epoch":hold.epoch,"generation":hold.generation.to_string(),"reason":reason})
}

pub(crate) fn details(hold: &HoldDetails) -> Value {
    let scopes: Vec<_> = hold.writes.scopes().iter().map(|scope| match scope {
        WriteScope::Resource(key) => json!({"kind":"resource","name":key.as_str()}),
        WriteScope::Asset { asset, partition } => json!({"kind":"asset","asset":asset.as_str(),"partition":partition.as_ref().map(|key| key.as_str())}),
    }).collect();
    json!({"summary":summary(&hold.summary),"namespace":hold.writes.namespace().as_str(),"scopes":scopes})
}

#[cfg(all(target_os = "linux", not(test)))]
#[allow(dead_code, reason = "installed adapter is used only by flow-local")]
pub(crate) fn installed(mut args: impl Iterator<Item = OsString>) -> std::process::ExitCode {
    use flow_model::command;
    use std::{io::Write, process::ExitCode};

    // At most verb + ten operands + --json, and one extra to detect overflow.
    let mut args: Vec<_> = args.by_ref().take(13).collect();
    let json_mode = args.last().is_some_and(|arg| arg == "--json");
    if json_mode {
        args.pop();
    }
    let result = match args.as_slice() {
        [help] if help == "--help" || help == "-h" => Ok(json!({"text": concat!(
            "flow recovery authority NATIVE_DB [--json]\n",
            "flow recovery list NATIVE_DB --limit N [--after GENERATION] [--json]\n",
            "flow recovery hold|exclusion-release NATIVE_DB RUN REVISION TASK [--json]\n",
            "flow recovery release-without-repeat NATIVE_DB NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION ACTOR REASON [--json]"
        )})),
        [verb, db] if verb == "authority" => local_authority(Path::new(db)),
        [verb, db, page @ ..] if verb == "list" => list_page(page).and_then(|(limit, after)| {
            let store = SqliteTaskStore::open_read_only(Path::new(db)).map_err(read_error)?;
            Ok(hold_page(
                &store.list_holds(after, limit).map_err(read_error)?,
            ))
        }),
        [verb, db, run, revision, task] if verb == "hold" || verb == "exclusion-release" => {
            invocation(run, revision, task).and_then(|id| {
                let path = Path::new(db);
                if verb == "exclusion-release" {
                    return exclusion_history(path, &id);
                }
                let store = SqliteTaskStore::open_read_only(path).map_err(read_error)?;
                let record = store.inspect_hold(&id).map_err(read_error)?;
                Ok(json!({"invocation":id,"found":record.is_some(),
                    "record":record.as_ref().map(details)}))
            })
        }
        [verb, rest @ ..] if verb == "release-without-repeat" => release_without_repeat(rest),
        _ => Err(INVALID),
    };
    let error = result.as_ref().err().copied();
    let code = error.map_or(0, |error| command::exit_code(&[error]));
    let mut out = std::io::stdout().lock();
    let written = if json_mode {
        writeln!(
            out,
            "{}",
            command::envelope(
                None,
                "recovery",
                result.unwrap_or(Value::Null),
                command::no_domain_outcomes(),
                error
            )
        )
    } else {
        match result {
            Ok(data) => match data.get("text").and_then(Value::as_str) {
                Some(text) => writeln!(out, "{text}"),
                None => writeln!(out, "{data}"),
            },
            Err(error) => {
                eprintln!("flow: {error}");
                return ExitCode::from(code);
            }
        }
    };
    ExitCode::from(if written.is_ok() { code } else { 1 })
}
