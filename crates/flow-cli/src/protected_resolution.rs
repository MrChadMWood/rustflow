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

/// An explicit Unix-socket PostgreSQL endpoint. No DSN, password, libpq
/// environment or TCP fallback is read.
#[cfg(unix)]
pub(crate) struct PostgresSocket<'a> {
    pub(crate) dir: &'a Path,
    pub(crate) port: u16,
    pub(crate) database: &'a str,
    pub(crate) role: &'a str,
}

#[cfg(unix)]
impl<'a> PostgresSocket<'a> {
    pub(crate) fn parse(
        dir: &'a OsString,
        port: &OsString,
        database: &'a OsString,
        role: &'a OsString,
    ) -> Result<Self, Error> {
        let dir = Path::new(dir);
        let port: u16 = number(port)?;
        if !dir.is_absolute() || port == 0 {
            return Err(INVALID);
        }
        Ok(Self {
            dir,
            port,
            database: stable(database)?,
            role: stable(role)?,
        })
    }

    /// Read-only session for history and hold inspection.
    pub(crate) fn reader(
        &self,
        deployment: flow_model::native_task::Deployment,
    ) -> Result<flow_store_postgres::PostgresTasks, Error> {
        use postgres::{Config, NoTls, config::SslMode};
        use std::time::Duration;
        let client = Config::new()
            .host_path(self.dir)
            .port(self.port)
            .dbname(self.database)
            .user(self.role)
            .ssl_mode(SslMode::Disable)
            .connect_timeout(Duration::from_secs(5))
            .options("-c default_transaction_read_only=on -c statement_timeout=5000")
            .connect(NoTls)
            .map_err(|_| Error("READ_FAILED"))?;
        flow_store_postgres::PostgresTasks::attach(client, deployment).map_err(pg_error)
    }

    /// Writable owner session. The socket directory and endpoint must belong
    /// to the effective Unix user, as must the private socket directory
    /// (mode 0700); the role's server-side privileges remain the access
    /// boundary. Untrusted endpoints are denied before connecting.
    #[cfg(target_os = "linux")]
    fn owner(
        &self,
        deployment: flow_model::native_task::Deployment,
    ) -> Result<flow_store_postgres::PostgresTasks, Error> {
        use std::os::unix::fs::MetadataExt;
        const DENIED: Error = Error("EXCLUSION_RELEASE_DENIED");
        let uid = rustix::process::geteuid().as_raw();
        let dir = std::fs::symlink_metadata(self.dir).map_err(|_| DENIED)?;
        if !dir.is_dir() || dir.uid() != uid || dir.mode() & 0o7777 != 0o700 {
            return Err(DENIED);
        }
        let reader = crate::private_postgres_reader::SocketReader {
            socket_dir: self.dir.to_path_buf(),
            socket_owner_uid: uid,
            port: self.port,
            database: self.database.into(),
            reader_role: self.role.into(),
        };
        if !reader.is_valid() {
            return Err(DENIED);
        }
        let client = reader.connect_owner("rustflow_exclusion_release", Error("READ_FAILED"))?;
        // An unknown or inactive deployment identity is a definitive refusal.
        flow_store_postgres::PostgresTasks::attach(client, deployment).map_err(
            |error| match error {
                flow_store_postgres::Error::Rejected(_) => DENIED,
                other => pg_error(other),
            },
        )
    }
}

#[cfg(unix)]
pub(crate) fn pg_error(error: flow_store_postgres::Error) -> Error {
    match error {
        flow_store_postgres::Error::Invariant => Error("CORRUPT_STORE"),
        _ => Error("READ_FAILED"),
    }
}

/// Release exclusion only. `NATIVE_DB` is an owner-private SQLite path, or
/// `--postgres-socket DIR PORT DB ROLE` for an owner-private local socket.
#[cfg(target_os = "linux")]
pub(crate) fn release_without_repeat(args: &[OsString]) -> Result<Value, Error> {
    use flow_model::{
        native_hold::ExclusionReleaseSelection, native_task::Deployment,
        protected_admission::StableKey,
    };
    let (postgres, db, args) = match args {
        [flag, dir, port, database, role, rest @ ..] if flag == "--postgres-socket" => (
            Some(PostgresSocket::parse(dir, port, database, role)?),
            None,
            rest,
        ),
        [db, rest @ ..] => (None, Some(db), rest),
        [] => return Err(INVALID),
    };
    let [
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
    if let Some(postgres) = postgres {
        let mut store = postgres.owner(request.authority.clone())?;
        let record = store
            .release_without_repeat(&request)
            .map_err(|err| match err {
                flow_store_postgres::Error::Rejected(_) => Error("EXCLUSION_RELEASE_DENIED"),
                _ => Error("EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY"),
            })?;
        return Ok(exclusion_record(&record));
    }
    let path = Path::new(db.ok_or(INVALID)?);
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

#[allow(
    dead_code,
    reason = "the native flow binary reads through its recovery reader"
)]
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

pub(crate) fn exclusion_record(record: &ExclusionReleaseRecord) -> Value {
    json!({
        "action":"release_without_repeat",
        "authority":record.authority,"original":details(&record.hold),
        "actor":record.actor.as_str(),"reason":record.reason.as_str(),
        "resolution_generation":record.receipt.release_generation.to_string(),
    })
}

pub(crate) fn seal_record(
    record: &flow_model::native_dispatch_gate::DispatchGateSealRecord,
) -> Value {
    json!({
        "authority":record.authority,"original":details(&record.original),"actor":record.actor.as_str(),
        "reason":record.reason.as_str(),"decision":"sealed_without_authorization",
    })
}

pub(crate) fn reconciliation_record(
    record: &flow_model::native_consumption::ConsumptionReconciliationRecord,
) -> Value {
    json!({
        "authority":record.authority,"original":details(&record.original.hold),"actor":record.actor.as_str(),
        "reason":record.reason.as_str(),"resolution_generation":record.result.resolution_generation.to_string(),
        "receipt":record.result.receipt,"operation":record.confirmation.operation(),
        "selection_digest":record.confirmation.selection_digest(),"destination_receipt_digest":record.confirmation.receipt_digest(),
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
pub(crate) fn installed(
    mut args: impl Iterator<Item = OsString>,
    inbox_operator: fn(&str, &[OsString]) -> Result<Value, Error>,
) -> std::process::ExitCode {
    use flow_model::command;
    use flow_model::native_consumption::ConsumptionReconciliationHistory;
    use std::{io::Write, process::ExitCode};

    // At most verb + fourteen operands (PostgreSQL release) + --json, and one
    // extra to detect overflow.
    let mut args: Vec<_> = args.by_ref().take(17).collect();
    let json_mode = args.last().is_some_and(|arg| arg == "--json");
    if json_mode {
        args.pop();
    }
    let result = match args.as_slice() {
        [help] if help == "--help" || help == "-h" => Ok(json!({"text": concat!(
            "flow recovery authority NATIVE_DB [--json]\n",
            "flow recovery list NATIVE_DB --limit N [--after GENERATION] [--json]\n",
            "flow recovery hold|exclusion-release NATIVE_DB RUN REVISION TASK [--json]\n",
            "flow recovery hold|exclusion-release --postgres-socket DIR PORT DB ROLE NAMESPACE INCARNATION RUN REVISION TASK [--json]\n",
            "flow recovery release-without-repeat NATIVE_DB NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION ACTOR REASON [--json]\n",
            "flow recovery release-without-repeat --postgres-socket DIR PORT DB ROLE NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION ACTOR REASON [--json]\n",
            "flow recovery reconciliation|seal NATIVE_DB RUN REVISION TASK [--json]\n",
            "flow recovery serve-inbox-once|serve-seal-once CONFIG [--json]\n",
            "flow recovery reconcile-inbox|seal-non-start SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION [--json]"
        )})),
        [verb, rest @ ..]
            if matches!(
                verb.to_str(),
                Some("serve-inbox-once" | "reconcile-inbox" | "serve-seal-once" | "seal-non-start")
            ) =>
        {
            inbox_operator(verb.to_str().unwrap_or_default(), rest)
        }
        [verb, db, run, revision, task] if verb == "reconciliation" || verb == "seal" => {
            invocation(run, revision, task).and_then(|id| {
                let store = SqliteTaskStore::open_read_only(Path::new(db)).map_err(read_error)?;
                let record = if verb == "seal" {
                    store
                        .lookup_dispatch_gate_seal(&id)
                        .map_err(read_error)?
                        .as_ref()
                        .map(seal_record)
                } else {
                    store
                        .lookup_consumption_reconciliation(&id)
                        .map_err(read_error)?
                        .as_ref()
                        .map(reconciliation_record)
                };
                Ok(json!({"invocation":id,"found":record.is_some(),"record":record}))
            })
        }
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
        [
            verb,
            flag,
            dir,
            port,
            database,
            role,
            namespace,
            incarnation,
            run,
            revision,
            task,
        ] if flag == "--postgres-socket" && (verb == "hold" || verb == "exclusion-release") => {
            invocation(run, revision, task).and_then(|id| {
                let deployment = flow_model::native_task::Deployment {
                    namespace: stable(namespace)?.into(),
                    incarnation: stable(incarnation)?.into(),
                };
                let store = PostgresSocket::parse(dir, port, database, role)?.reader(deployment)?;
                let record = if verb == "hold" {
                    store
                        .inspect_hold(&id)
                        .map_err(pg_error)?
                        .as_ref()
                        .map(details)
                } else {
                    store
                        .lookup_exclusion_release(&id)
                        .map_err(pg_error)?
                        .as_ref()
                        .map(exclusion_record)
                };
                Ok(json!({"invocation":id,"found":record.is_some(),"record":record}))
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
