//! Linux native ordinary-task preview. Do not route through the legacy CLI.

#[cfg(target_os = "linux")]
#[path = "../asset_yaml_validation.rs"]
mod asset_yaml_validation;
#[cfg(target_os = "linux")]
#[path = "../backfill_operator.rs"]
mod backfill_operator;
#[cfg(target_os = "linux")]
#[path = "../capture_batch.rs"]
mod capture_batch;
#[cfg(target_os = "linux")]
#[path = "../check_operator.rs"]
mod check_operator;
#[cfg(target_os = "linux")]
#[path = "../history_operator.rs"]
mod history_operator;
// The preview console shares only its explicit catalog allowlist.
// The other catalog commands and fixtures live in the native `rflow` binary.
#[cfg(all(target_os = "linux", not(test)))]
#[path = "../commands"]
#[allow(
    dead_code,
    reason = "other catalog routes belong to the native rflow binary"
)]
mod catalog_publication {
    pub(super) mod catalog;
    #[path = "catalog/postgres.rs"]
    pub(crate) mod postgres;
}
#[cfg(target_os = "linux")]
#[path = "../named_operator.rs"]
mod named_operator;
#[cfg(target_os = "linux")]
#[path = "../observation_local_profile.rs"]
mod observation_local_profile;
#[cfg(target_os = "linux")]
#[path = "../observation_operator.rs"]
mod observation_operator;
#[cfg(target_os = "linux")]
#[path = "../commands/catalog/ordinary_ancestry.rs"]
mod ordinary_ancestry;
#[cfg(target_os = "linux")]
#[path = "../partition_registry.rs"]
mod partition_registry;
#[cfg(target_os = "linux")]
#[path = "../private_operator_config.rs"]
mod private_operator_config;
#[cfg(target_os = "linux")]
#[path = "../private_postgres_reader.rs"]
#[cfg_attr(
    test,
    allow(
        dead_code,
        reason = "the read-only catalog readers are not built into unit tests"
    )
)]
mod private_postgres_reader;
#[cfg(all(target_os = "linux", not(test)))]
#[path = "../protected_resolution.rs"]
mod protected_resolution;
// The installed console shares the source-built Linux operator services
// unchanged, but routes only append-inbox reconciliation and non-start seal.
#[cfg(all(target_os = "linux", not(test)))]
#[path = "../commands/recovery"]
mod installed_inbox_recovery {
    use crate::protected_resolution::{number, stable};
    use flow_model::Error;
    use std::path::Path;
    const INVALID: Error = Error("INVALID_ARGUMENTS");
    #[allow(
        dead_code,
        reason = "the other socket services belong to the native rflow binary"
    )]
    mod inbox_service;

    pub(crate) fn execute(
        action: &str,
        args: &[std::ffi::OsString],
    ) -> Result<serde_json::Value, Error> {
        match action {
            "serve-inbox-once" | "reconcile-inbox" | "serve-seal-once" | "seal-non-start" => {
                inbox_service::execute(action, args)
            }
            _ => Err(INVALID),
        }
    }
}
#[cfg(target_os = "linux")]
#[path = "../restore_operator.rs"]
mod restore_operator;
#[cfg(target_os = "linux")]
#[cfg_attr(
    feature = "operator-publication-owner",
    allow(
        dead_code,
        reason = "operator-only seams are unified across CLI binaries"
    )
)]
#[path = "local_preview/runner.rs"]
mod runner;
#[cfg(target_os = "linux")]
#[path = "../schedule_operator.rs"]
mod schedule_operator;
#[cfg(target_os = "linux")]
#[path = "../schedule_task.rs"]
mod schedule_task;
#[cfg(all(target_os = "linux", test))]
#[path = "../../tests/fixtures/executable.rs"]
mod test_executable;

/// Whether `recovery VERB ARGS` is an execution-engine form without a
/// deployment flag: `list`, `inspect` or `resolve` followed by nothing or by
/// a flag other than `--postgres-socket` and `--help`.
#[cfg(all(target_os = "linux", not(test)))]
fn engine_recovery_flags(mut args: impl Iterator<Item = std::ffi::OsString>) -> bool {
    let verb = args.next();
    if !verb
        .as_deref()
        .and_then(|verb| verb.to_str())
        .is_some_and(|verb| {
            matches!(
                verb,
                "list" | "inspect" | "resolve" | "context" | "evaluators"
            )
        })
    {
        return false;
    }
    args.next().is_none_or(|arg| {
        arg.to_str().is_some_and(|arg| {
            arg.starts_with("--") && !matches!(arg, "--postgres-socket" | "--help")
        })
    })
}

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::io::Write;
    #[cfg(not(test))]
    let _ = runner::engine_read::INSTALLED.set(installed_exporters());
    let mut args = std::env::args_os().skip(1);
    let kind = args.next();
    if kind
        .as_deref()
        .is_some_and(|verb| verb == "validate-asset-yaml")
    {
        return asset_yaml_validation::execute(&args.take(2).collect::<Vec<_>>());
    }
    if kind
        .as_deref()
        .is_some_and(|verb| verb == "authoring-asset-yaml")
    {
        return asset_yaml_validation::materialization_preflight(args);
    }
    // `recovery list|inspect|resolve` with `--db`, `--postgres`, `--backend`
    // or `--profile` names an execution-engine deployment and falls through
    // to the runner, as does any other flag form of those verbs (the older
    // forms name a database positionally or with `--postgres-socket`), so
    // the runner names a missing deployment.
    #[cfg(not(test))]
    if kind.as_deref().is_some_and(|verb| verb == "recovery")
        && !std::env::args_os().skip(2).any(|arg| {
            arg == "--db" || arg == "--postgres" || arg == "--backend" || arg == "--profile"
        })
        && !engine_recovery_flags(std::env::args_os().skip(2))
    {
        return protected_resolution::installed(args, installed_inbox_recovery::execute);
    }
    let limit = if kind
        .as_deref()
        .is_some_and(|verb| verb == "__catalog_export_sqlite")
    {
        // Three selectors, up to four assets, both optional sections, and
        // one extra operand so overlong requests cannot be truncated to valid ones.
        3 + 4 + (1 + flow_store::native_task::MAX_CATALOG_INVOCATIONS) + 4 + 2 + 1
    } else if kind.as_deref().is_some_and(|verb| {
        verb == "__catalog_export_workspace_sqlite" || verb == "__catalog_export_workspace_postgres"
    }) {
        // `--failure-messages`, destination, up to eight sources, and one
        // operand to detect overflow.
        1 + 1 + 8 + 1
    } else if kind.as_deref().is_some_and(|verb| verb == "__engine_read") {
        // Subcommand, two operands, up to eight `--db PATH` sources, two
        // options with values, `--failure-messages`, and one operand to
        // detect overflow.
        1 + 2 + 16 + 4 + 1 + 1
    } else if kind.as_deref().is_some_and(|verb| verb == "mapped") {
        // inspect-window, profile, database, window/graph/incarnation/exact pins,
        // publication flag and pin, plus one operand to detect a trailing argument.
        10
    } else {
        8
    };
    let call = match kind.as_deref().and_then(std::ffi::OsStr::to_str) {
        #[cfg(not(test))]
        Some("__catalog_export_sqlite") => catalog_publication::catalog::export_sqlite_installed,
        #[cfg(not(test))]
        Some("__catalog_export_workspace_sqlite") => {
            catalog_publication::catalog::export_workspace_installed
        }
        #[cfg(not(test))]
        Some("__catalog_export_workspace_postgres") => {
            catalog_publication::postgres::export_workspace
        }
        #[cfg(not(test))]
        Some("__engine_read") => engine_read,
        #[cfg(not(test))]
        Some("__catalog_export_postgres") => catalog_publication::postgres::execute,
        #[cfg(not(test))]
        Some("__catalog_passive_ordinary_upstream") => {
            catalog_publication::postgres::passive_ordinary_upstream
        }
        #[cfg(not(test))]
        Some("__catalog_export_capture") => catalog_publication::catalog::export_capture,
        #[cfg(not(test))]
        Some("__catalog_check_sqlite") => catalog_publication::catalog::check_sqlite,
        #[cfg(not(test))]
        Some("__catalog_check_postgres") => catalog_publication::postgres::check_postgres,
        #[cfg(not(test))]
        Some("__catalog_publish_managed") => history_operator::publish_catalog,
        Some("__catalog_ordinary_upstream") => ordinary_ancestry::execute,
        Some("__daily_schedule_operator") => schedule_task::execute,
        Some("__daily_backfill_operator") => backfill_operator::execute,
        Some("sensor") => runner::trigger_launch::sensor_command,
        Some("__named_sqlite_operator") => named_operator::execute,
        Some("__named_sqlite_status") => named_operator::status,
        Some("check") => check_operator::execute,
        Some("history") => history_operator::execute,
        Some("observation") => observation_operator::execute,
        Some("restore-postgres") => restore_operator::execute,
        Some("mapped") => runner::mapped::operator::execute,
        _ => return runner::main(),
    };
    let result = call(&args.take(limit).collect::<Vec<_>>());
    match result {
        Ok(data) => {
            std::process::ExitCode::from(match writeln!(std::io::stdout().lock(), "{data}") {
                Ok(()) => 0,
                // The reader closed the pipe: end quietly, as SIGPIPE would.
                Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => {
                    runner::CLOSED_OUTPUT_STATUS
                }
                Err(_) => 1,
            })
        }
        Err(error) => {
            eprintln!("rflow: {error}");
            std::process::ExitCode::from(flow_model::command::exit_code(&[error]))
        }
    }
}

/// The installed catalog presentation of the shared v2 reader, which the
/// `catalog.export` maintenance step of `rflow worker` also publishes with.
#[cfg(all(target_os = "linux", not(test)))]
fn installed_exporters() -> runner::engine_read::Exporters {
    use catalog_publication::catalog;
    runner::engine_read::Exporters {
        publish: catalog::publish_engine_workspace,
        pending: catalog::pending_engine_workspace,
        prune: catalog::prune_engine_workspace,
        lineage: catalog::engine_lineage::export,
        emission: catalog::engine_lineage::emission,
        max_rows: catalog::engine_source::MAX_ROWS,
    }
}

/// The shared v2 reader with the installed catalog presentation.
#[cfg(all(target_os = "linux", not(test)))]
fn engine_read(args: &[std::ffi::OsString]) -> Result<serde_json::Value, flow_model::Error> {
    let exporters = runner::engine_read::INSTALLED.get_or_init(installed_exporters);
    runner::engine_read::execute(args, exporters)
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("rflow: this preview requires Linux");
    std::process::ExitCode::from(2)
}
