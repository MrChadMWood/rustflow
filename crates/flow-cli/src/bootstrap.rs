//! Constant native help/version path. No workspace, config resolver or worker handle.
use crate::commands::Success;
use flow_model::{Error, command};
use flow_runtime::metrics::{Metric, OperationCounters};
use serde_json::{Value, json};
use std::{ffi::OsString, time::Instant};

// Finite internal development bound for these constant terminal responses only;
// not a B02-approved general operational profile or a performance acceptance cap.
pub const CANDIDATE_TERMINAL_CAP: u64 = 16 * 1024;

pub fn execute(operation: &str, args: &[OsString]) -> Result<Success, Error> {
    if args.len() != 1 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let text = match operation {
        "help" => {
            concat!(
                "Rustflow development build\nrflow inspect|history|identity|value|identifiers FILE --profile FILE --candidate-profile [--json]\nhistory requires --limit N; continuation requires --after SEQUENCE --cut DIGEST\nrflow asset published --workspace DIR --profile FILE --candidate-profile [--limit N [--after ASSET_COORDINATE_ID --head ACCEPTANCE_EVENT_ID]] [--json]\nPublication pages pin the acceptance head; the full chain/map is verified on every passive read.\nrflow init --workspace DIR --profile FILE --candidate-profile --intent command:r128:HEX [--json]\nrflow inspect --workspace DIR --profile FILE --candidate-profile [--intent command:r128:HEX] [--json]\nrflow run|compile SOURCE --workspace DIR --profile FILE --candidate-profile --interpreter PATH --trust-project --intent command:r128:HEX [--json]\nrflow config|bindings FILE --profile FILE --candidate-profile [--json]\nrflow validate-yaml|validate-schema FILE [--input FILE ...] --profile FILE --candidate-profile [--json]\nValidation is passive; multiple inputs share one finite invocation and return atomically. Proposed steps structure does not create a normalized Definition.\nrflow help|version --json --startup-observation [--no-startup-timing]\nExecution supports the finite builtin all_success candidate; approved profiles remain unavailable.",
                "\nrflow recovery list NATIVE_DB --limit N [--after GENERATION] [--json]\nrflow recovery hold|release|reconciliation|seal|eligibility|deliberate-repeat|held-resolutions|once-recovery NATIVE_DB RUN REVISION TASK [--json]\nFor PostgreSQL on Unix, replace NATIVE_DB with --postgres-socket DIR PORT DB ROLE NAMESPACE INCARNATION. Use a trusted local socket and a read-only role; no password arguments.",
                "\nOn Linux: rflow recovery serve-inbox-once CONFIG [--json]\nrflow recovery reconcile-inbox SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION [--json]\nReconciles only an exact hold against a deployment-pinned SQLite inbox. After an ambiguous reply, inspect reconciliation history.",
                "\nOn Linux: rflow recovery serve-inbox-stop-once CONFIG [--json]\nrflow recovery stop-and-release-inbox SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION [--json]\nRequires separate stop authorization for the exact hold. Does not authorize repeat. After an ambiguous reply, inspect release history.",
                "\nWith SQLite: rflow recovery authority NATIVE_DB [--json]\nRead the selected deployment identity, not an authorization.\nOn Linux with owner-private SQLite: rflow recovery release-without-repeat NATIVE_DB NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION ACTOR REASON [--json]\nReleases exclusion only for an original protected hold. Does not establish stop or non-start, or authorize repeat.\nrflow recovery exclusion-release NATIVE_DB RUN REVISION TASK [--json]\nRead the exact release-without-repeat history after an ambiguous reply.\nrflow recovery repeat-once NATIVE_DB NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION REPLACEMENT_RUN REPLACEMENT_REVISION REPLACEMENT_TASK ACTOR REASON possible_overlap_and_duplicate_effects [--json]\nRecords one deliberate repeat for a held once-only original and a submitted replacement; releases and dispatches nothing. Replace NATIVE_DB with --postgres-socket DIR PORT DB ROLE for PostgreSQL. After an ambiguous reply, inspect once-recovery history.\nrflow recovery reconcile-once NATIVE_DB NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION VALUE ACTOR REASON [--json]\nRecords an operator-confirmed null, boolean or integer result for a held once-only task without running it again. Replace NATIVE_DB with --postgres-socket DIR PORT DB ROLE for PostgreSQL. After an ambiguous reply, inspect once-reconciliation NATIVE_DB RUN REVISION TASK (for PostgreSQL --postgres-socket DIR PORT DB ROLE NAMESPACE INCARNATION RUN REVISION TASK).",
                "\nOn Linux: rflow recovery serve-seal-once CONFIG [--json]\nrflow recovery seal-non-start SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION [--json]\nSeals an exact held gate without releasing it. After an ambiguous reply, inspect seal history.",
                "\nOn Linux: rflow recovery serve-eligibility-once CONFIG [--json]\nrflow recovery record-eligibility SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION REPLACEMENT_RUN REPLACEMENT_REVISION REPLACEMENT_TASK [--json]\nRecords eligibility for one exact replacement without releasing exclusion. After an ambiguous reply, inspect eligibility history.",
                "\nOn Linux: rflow recovery serve-repeat-once CONFIG [--json]\nrflow recovery record-deliberate-repeat SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION REPLACEMENT_RUN REPLACEMENT_REVISION REPLACEMENT_TASK [--json]\nRecords an explicit repeat-risk audit only. After an ambiguous reply, inspect deliberate-repeat history.",
                "\nOn Linux: rflow recovery serve-held-resolution-once CONFIG [--json]\nrflow recovery record-held-resolution SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION [--json]\nRecords a configured keep-held or abandon decision without releasing exclusion. After an ambiguous reply, inspect held-resolutions history.",
                "\nOn Linux: rflow recovery serve-once-recovery-once CONFIG [--json]\nrflow recovery record-once-recovery SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION REPLACEMENT_RUN REPLACEMENT_REVISION REPLACEMENT_TASK [--json]\nRecords a configured write-once recovery audit only. After an ambiguous reply, inspect once-recovery history without retrying automatically.",
                "\nOn Linux with SQLite: rflow recovery combined-reconciliation NATIVE_DB RUN REVISION TASK [--json]\nReads the exact retained combined reconciliation by original invocation. Does not replay or mutate it.",
                "\nOn Linux with SQLite: rflow protected-plan submit|check CONFIG [--json]\nPins or checks one trusted gated write-once plan. Neither command reserves or dispatches work.",
                "\nOn Linux with SQLite: rflow recovery serve-combined-once CONFIG [--json]\nrflow recovery reconcile-combined SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION [--json]\nRequests one configured combined reconciliation. If the reply is unconfirmed, inspect combined-reconciliation history; do not retry automatically.",
                "\nrflow config FILE --profile FILE --candidate-profile --explain [--json] shows leaf presence and winning layer without values. Field paths are caller-supplied and must not contain secrets.",
                "\nrflow run supports --task-logs: bounded transient task-log NDJSON on stderr after execution; hex payloads, explicit loss, no replay history.\nAlternatively --retain-task-logs publishes bounded optional completed-task segments before the next scheduling step (partial coverage, not live/in-flight logs).\nrflow inspect --workspace DIR --intent command:r128:HEX --profile FILE --candidate-profile --task-logs --json retrieves retained diagnostic data without source, Python or credentials.\nUse --source-locations instead of --task-logs to inspect retained task-call spans, exact module bytes and captured module labels.",
                "\nrflow asset published supports --coordinate ASSET_COORDINATE_ID [--head ACCEPTANCE_EVENT_ID | --at ACCEPTANCE_EVENT_ID] instead of page selectors; returns found and binding (null if absent). Historical pages use --at ACCEPTANCE_EVENT_ID --limit N [--after ASSET_COORDINATE_ID], continuing with the same event, not --head. --at selects historical acceptance/root/policy with original publication_cut and current snapshot read_cut, not a current-head pin. Full selected chain/map validation; current health NOT_EVALUATED.",
                "\nrflow archive export --workspace DIR --workflow COMMAND_ID --output NEW_DIR --profile FILE --candidate-profile [--include-source] [--include-outputs] [--archive-budget development-20261116] [--json]\nrflow archive inspect|report --input FILE --profile FILE --candidate-profile [--output NEW_DIR] [--archive-budget development-20261116] [--json]\nArchives are passive development-only workflow snapshots, not backups or execution authority. Report requires --output; inspect does not.",
                "\nrflow serve --workspace DIR --profile FILE --candidate-profile --bind 127.0.0.1:PORT --session-cap-file NEW_FILE --session-ms N --request-ms N --cursor-ms N --max-requests N\nExplicit finite Linux development-only read-only listener. Capability file requires an existing private 0700 directory outside the workspace. Manual capability entry; no URL secrets. Enter/EOF stops; see docs/runbooks/readonly-loopback-inspection.md.",
                "\nrflow backup --workspace DIR --output NEW_DIR --profile FILE --candidate-profile [--json]\nrflow restore --input BACKUP_DIR --output NEW_DIR --profile FILE --candidate-profile [--json]\nrflow restore --plan --workspace RESTORED_DIR --profile FILE --candidate-profile [--json]\nNative backup uses the completed online SQLite cut and required payloads. Restored containers are inactive; inspect preserves original history, while restore --plan exposes separate identity and reconciliation gates. Continuation execution is not enabled. Local Linux filesystems only; see the storage runbook.",
                "\nrflow init --bound-plans --workspace DIR --profile FILE --candidate-profile --intent COMMAND_ID\nrflow plan SOURCE --workspace DIR --profile FILE --candidate-profile --interpreter PATH --trust-project --intent COMMAND_ID --plan-intent WORKFLOW_ID --save-intent SAVE_ID [--json]\nrflow plan-inspect WORKFLOW_ID --workspace DIR --profile FILE --candidate-profile [--json]\nrflow apply WORKFLOW_ID --workspace DIR --profile FILE --candidate-profile --interpreter PATH --trust-project [--json]\nSaved-plan development subset: explicit new-workspace contract, no task dispatch during planning, passive CLI inspection, fresh native admission on apply. HTTP plan pages remain workflow archives, not saved-plan inspection. See docs/formats/bound-workflow-plans.md."
            )
        }
        "version" => concat!("RustFlow ", env!("CARGO_PKG_VERSION"), " (identity lf/1)"),
        _ => return Err(Error("UNSUPPORTED_COMMAND")),
    };
    Ok(Success {
        data: json!({"text":text}),
        outcomes: command::no_domain_outcomes(),
    })
}

pub struct StartupObservation {
    counters: OperationCounters,
    elapsed_ns: Option<u64>,
}
impl StartupObservation {
    fn value(&self) -> Value {
        json!({"schema_version":1,"scope":"HELP_VERSION_DISPATCH_ONLY",
            "timing_enabled":self.elapsed_ns.is_some(),"elapsed_ns":self.elapsed_ns.map(|n|n.to_string()),
            "timing_scope":"POST_ARGUMENT_PARSE_THROUGH_PRIMARY_RESPONSE_CONSTRUCTION",
            "essential_byte_scope":"PRIMARY_TERMINAL_BEFORE_OPTIONAL_OBSERVATION",
            "counter_source":"INSTRUMENTED_DISPATCH_NOT_OS_SYSCALL_OBSERVATION",
            "operation_counters":self.counters.snapshot()})
    }
}

pub fn finish_output(
    output: String,
    observe: bool,
    started: Option<Instant>,
) -> Result<String, Error> {
    let bytes = u64::try_from(output.len())
        .ok()
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut counters = OperationCounters::new(CANDIDATE_TERMINAL_CAP)?;
    counters.add(Metric::Dispatches, 1)?;
    counters.record_essential(bytes)?;
    if !observe {
        return Ok(output);
    }
    let elapsed_ns = started
        .map(|start| u64::try_from(start.elapsed().as_nanos()).map_err(|_| Error("RESOURCE_LIMIT")))
        .transpose()?;
    let observation = StartupObservation {
        counters,
        elapsed_ns,
    };
    let mut envelope: Value = serde_json::from_str(&output).map_err(|_| Error("ENCODE_FAILED"))?;
    envelope["data"]["startup_observation"] = observation.value();
    let output = serde_json::to_string(&envelope).map_err(|_| Error("ENCODE_FAILED"))?;
    if output.len() as u64 >= CANDIDATE_TERMINAL_CAP {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(output)
}
