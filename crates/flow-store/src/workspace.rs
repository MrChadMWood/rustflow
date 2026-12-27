use crate::{
    owner::{ContentGuard, Owner},
    path::Root,
    sqlite::{self, error as db_error},
};
use flow_model::{
    Error, definition, identity, json, profile::OperationalProfile, value::exact_fields,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde_json::{Value, json as object};
use std::{fs::File, io::Read, path::Path};

#[path = "archive_inventory.rs"]
mod archive_inventory;
pub use archive_inventory::{ArchivePayloadReader, ArchiveWorkflow};
#[path = "backup.rs"]
mod backup;
#[path = "restore.rs"]
mod restore;
pub use backup::backup;
pub use restore::restore;

#[path = "launch.rs"]
mod launch;
pub use launch::{CommittedPermit, LaunchIntent};
#[path = "artifacts.rs"]
mod artifacts;
#[path = "retention.rs"]
mod retention;
#[path = "retention_state.rs"]
mod retention_state;
#[path = "saved_plan_validation.rs"]
mod saved_plan_validation;
#[path = "saved_plans.rs"]
mod saved_plans;
pub use retention::{RetentionPinAction, RetentionPinPreview, RetentionRoot};
#[path = "deletion.rs"]
mod deletion;
pub use deletion::{BlobDeletion, DeletionPreview};
#[path = "expansion_discovery.rs"]
mod expansion_discovery;
pub use expansion_discovery::PreparedKeyedDiscovery;
#[path = "admitted_port.rs"]
mod admitted_port;
#[path = "mapped_history.rs"]
mod mapped_history;
pub use mapped_history::{
    MappedConditionQuery, MappedHistoryCut, MappedPairQuery, RetainedMappedPair,
};
#[path = "asset_alias.rs"]
mod asset_alias;
#[path = "asset_capture.rs"]
mod asset_capture;
#[path = "asset_external.rs"]
mod asset_external;
#[path = "asset_impact.rs"]
mod asset_impact;
#[path = "asset_pins.rs"]
mod asset_pins;
#[path = "asset_resolution.rs"]
mod asset_resolution;
pub use admitted_port::{ConstructedNamedConsumer, ConstructedNamedPlan, RegisteredPortOrigin};
#[path = "asset_view.rs"]
mod asset_view;
#[path = "discovery_publication.rs"]
mod discovery_publication;
#[path = "observation_receipts.rs"]
mod observation_receipts;
pub use observation_receipts::{
    ObservationOutcomeInput, derived_intent as observation_intent,
    physical_key as observation_physical_key,
};
#[path = "expansion_template.rs"]
mod expansion_template;
pub use expansion_template::{
    KeyedExpansionRequest, PreparedKeyedExpansion, PreparedKeyedExpansions,
};
#[path = "expansion_children.rs"]
mod expansion_children;
#[path = "expansion_dispatch.rs"]
mod expansion_dispatch;
#[path = "json_read.rs"]
mod json_read;
#[path = "expansion_children/task_command.rs"]
mod task_command;
pub use expansion_dispatch::ExpansionFamilyStep;
#[path = "declared_expansions.rs"]
mod declared_expansions;
#[path = "expansion_families.rs"]
mod expansion_families;
#[path = "expansion_inputs.rs"]
mod expansion_inputs;
#[path = "expansion_joins.rs"]
mod expansion_joins;
#[path = "expansion_publication.rs"]
mod expansion_publication;
#[cfg(test)]
#[path = "native_cohort_author_tests.rs"]
mod native_cohort_author_tests;
#[path = "task_proposals.rs"]
mod task_proposals;
#[path = "task_publication.rs"]
mod task_publication;
#[path = "task_unknown.rs"]
mod task_unknown;
#[path = "workflow_recovery.rs"]
mod workflow_recovery;
pub use expansion_children::ExpansionChildRequest;
pub use expansion_inputs::{PreparedWorkflowKeyedExpansion, PreparedWorkflowKeyedExpansions};
#[path = "source_asset_declarations.rs"]
mod source_asset_declarations;
pub use asset_alias::{AssetDeclarationProposal, VirtualAliasProposal};
#[path = "assets.rs"]
mod assets;
#[path = "checks.rs"]
mod checks;
#[cfg(test)]
#[path = "dependency_tests.rs"]
mod dependency_tests;
#[path = "partition_domains.rs"]
mod partition_domains;
#[cfg(test)]
#[path = "partition_permit_tests.rs"]
mod partition_permit_tests;
#[path = "publication.rs"]
mod publication;
pub use publication::{PublicationLookup, PublicationPage};
#[path = "read_operation.rs"]
mod read_operation;
#[path = "task_logs.rs"]
mod task_logs;
pub use task_logs::{ControllerAttestedCompletedTaskLogs, ControllerAttestedTaskLogs};

#[cfg(test)]
#[path = "author_task_review_handoff_controls.rs"]
mod author_task_review_handoff_controls;

#[cfg(test)]
#[path = "author_admission_profile_controls.rs"]
mod author_admission_profile_controls;

#[cfg(test)]
#[path = "author_launch_derivation_controls.rs"]
mod author_launch_derivation_controls;

#[cfg(test)]
#[path = "author_permission_controls.rs"]
mod author_permission_controls;

#[cfg(test)]
#[path = "author_generation_dependency_controls.rs"]
mod author_generation_dependency_controls;
#[cfg(test)]
#[path = "independent_native2_controls.rs"]
mod independent_native2_controls;

#[cfg(test)]
#[path = "author_native_interval_controls.rs"]
mod author_native_interval_controls;
#[path = "freshness.rs"]
pub(crate) mod freshness;
#[cfg(test)]
#[path = "receipt_digest_admission_tests.rs"]
mod receipt_digest_admission_tests;
#[path = "stage_quarantine.rs"]
mod stage_quarantine;
#[path = "stage_registration.rs"]
mod stage_registration;
pub use artifacts::{ArtifactStage, InstalledBlob, RetainedTaskStage};
pub use stage_quarantine::{
    PreparedStageQuarantine, RetainedStageQuarantine, prepare_stage_quarantine,
};
#[path = "cleanup.rs"]
mod cleanup;
#[path = "collection_inputs.rs"]
mod collection_inputs;
#[path = "data_inputs.rs"]
mod data_inputs;
#[path = "effects.rs"]
mod effects;
#[path = "file_outputs.rs"]
mod file_outputs;
#[path = "invocation_budgets.rs"]
mod invocation_budgets;
#[cfg(feature = "invocation-clock-fixture")]
pub use invocation_budgets::invocation_clock_fixture;
#[path = "invocation_segments.rs"]
mod invocation_segments;
#[path = "mapped_invocation_authority.rs"]
mod mapped_invocation_authority;
#[path = "output_slots.rs"]
mod output_slots;
#[path = "workflow_branches.rs"]
mod workflow_branches;
#[path = "workflow_cancellations.rs"]
mod workflow_cancellations;
#[path = "workflow_reuse.rs"]
mod workflow_reuse;
#[path = "workflows.rs"]
mod workflows;
pub use file_outputs::FileOutputIntent;
pub use workflows::{WorkflowInitialView, WorkflowProgressView};
#[path = "blueprints.rs"]
mod blueprints;
#[path = "builder_rejections.rs"]
mod builder_rejections;
#[path = "compile_approvals.rs"]
mod compile_approvals;
#[path = "constructions.rs"]
mod constructions;
#[path = "context_records.rs"]
mod context_records;
#[path = "environments.rs"]
mod environments;
#[path = "plan_context.rs"]
mod plan_context;
#[path = "plan_requests.rs"]
mod plan_requests;
#[path = "policies.rs"]
mod policies;
#[path = "runtime_admissions.rs"]
mod runtime_admissions;
#[path = "runtime_workers.rs"]
mod runtime_workers;
#[path = "source_commands.rs"]
mod source_commands;
#[path = "source_invocations.rs"]
mod source_invocations;
#[path = "task_completions.rs"]
mod task_completions;
#[path = "task_files.rs"]
mod task_files;
pub use invocation_budgets::InvocationDeadline;
pub use runtime_workers::TaskExecutionPermit;
#[path = "credential_reports.rs"]
mod credential_reports;
#[path = "task_context.rs"]
mod task_context;
pub use compile_approvals::{CompileAuthorization, CompileInputs};
pub use credential_reports::{ControllerAttestedDriverReport, DriverExecutionLease};
pub use runtime_admissions::{AdmissionSpec, AdmittedTask};
#[path = "source_capture.rs"]
mod source_capture;
pub use source_capture::{PreparedSourceCapture, source_capture_budget};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerStamp {
    pub incarnation: String,
    pub generation: i64,
}

pub use observation_receipts::indexed::{IndexedContext, IndexedTurnInput};

#[derive(Clone, Copy)]
enum ContextReply {
    Registration,
    Materialization,
    CheckEvidence,
}

fn native_context_reply(
    domain: &str,
    record: &Value,
    receipt: &Value,
    reply: ContextReply,
) -> Option<Value> {
    match reply {
        ContextReply::Materialization => Some(
            object!({"record":record,"receipt":receipt,"native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"}),
        ),
        ContextReply::CheckEvidence => {
            Some(object!({"record":record,"receipt":receipt,"publication":"NOT_PUBLISHED"}))
        }
        ContextReply::Registration if flow_model::asset::DOMAINS.contains(&domain) => Some(
            object!({"receipt":receipt,"native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"}),
        ),
        ContextReply::Registration if domain == "contract" => {
            Some(object!({"receipt":receipt,"publication":"NOT_PUBLISHED"}))
        }
        _ => None,
    }
}

pub(crate) fn event_id(domain: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("{domain}:r128:{}", identity::hex(&bytes)))
}

fn valid_intent(intent: &str) -> Result<(), Error> {
    if !identity::is_event_id("command", intent) {
        return Err(Error("INVALID_INTENT"));
    }
    Ok(())
}

fn valid_event(domain: &str, value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|text| identity::is_event_id(domain, text))
}

// Match the decimal wire spelling, not merely a numerically equivalent value.
fn exact_sequence(value: Option<&Value>, sequence: i64) -> bool {
    let Some(text) = value
        .and_then(Value::as_str)
        .filter(|text| text.len() <= 20)
    else {
        return false;
    };
    (text == "0" || (!text.starts_with('0') && !text.starts_with('+') && !text.starts_with("-0")))
        && text.parse::<i64>() == Ok(sequence)
}

// Both usize indices and u64 counters use the same unsigned wire spelling.
fn exact_unsigned_decimal<T: std::str::FromStr + PartialEq>(
    value: Option<&Value>,
    expected: T,
) -> bool {
    let Some(text) = value
        .and_then(Value::as_str)
        .filter(|text| text.len() <= 20)
    else {
        return false;
    };
    (text == "0" || matches!(text.as_bytes().first(), Some(b'1'..=b'9')))
        && text.parse::<T>().is_ok_and(|actual| actual == expected)
}

fn admit(profile: &OperationalProfile) -> Result<(), Error> {
    if profile.selected_store != "SQLITE_WAL" {
        return Err(Error("UNSUPPORTED_STORE_BRANCH"));
    }
    // No architecture or target-identity pin: the store's directory is admitted
    // by documented capabilities (storage_capability) when the root is acquired.
    let batch = profile.limit("transaction_batch_bytes")?;
    if profile.limit("metadata_batch_bytes")? < sqlite::SCHEMA.len()
        || batch < 8192
        || profile.limit("wal_growth_bytes")?
            < batch.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    sqlite::preflight()?;
    Ok(())
}

fn read_json(
    root: &Root,
    name: &str,
    profile: &OperationalProfile,
) -> Result<Option<Value>, Error> {
    root.read(name, profile.limits.bytes)?
        .map(|raw| json::parse(&raw, profile.limits))
        .transpose()
}

fn header(root: &Root, profile: &OperationalProfile) -> Result<Option<Value>, Error> {
    let Some(file) = root.open_file("format.json", false, false)? else {
        return Ok(None);
    };
    decode_header(file, profile).map(Some)
}

fn decode_header(mut file: File, profile: &OperationalProfile) -> Result<Value, Error> {
    let mut prefix = [0; 5];
    file.read_exact(&mut prefix)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if &prefix != crate::storage_format::HEADER_MAGIC {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let mut bytes = Vec::new();
    file.take(4097)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("STORAGE_IO"))?;
    if bytes.len() > 4096 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let data = json::parse(&bytes, profile.limits)?;
    exact_fields(
        data.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "schema_version",
            "schema_digest",
            "record_contracts",
            "record_contracts_digest",
            "ddl_source_digest",
            "selected_store",
            "workspace_id",
            "incarnation",
            "profile_id",
        ],
    )?;
    if data["schema_version"] != 2 || data["schema_digest"] != sqlite::physical_schema_digest()? {
        return Err(Error("UNSUPPORTED_STORE_SCHEMA"));
    }
    if data["record_contracts_digest"] != crate::storage_format::digest(&data["record_contracts"])?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if data["selected_store"] != "SQLITE_WAL" {
        return Err(Error("UNSUPPORTED_STORE_BRANCH"));
    }
    if !valid_event("workspace", &data["workspace_id"])
        || !valid_event("incarnation", &data["incarnation"])
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(data)
}

fn canonical(body: &Value, profile: &OperationalProfile) -> Result<Vec<u8>, Error> {
    // Immutable history and logical responses are metadata documents, not the
    // prospective next mutation batch. Writer preparation uses write_canonical
    // and separately admits the complete aggregate before mutation/handoff.
    identity::canonical(body, profile.limits)
}

fn write_canonical(body: &Value, profile: &OperationalProfile) -> Result<Vec<u8>, Error> {
    identity::canonical(body, write_limits(profile)?)
}

fn write_limits(profile: &OperationalProfile) -> Result<flow_model::Limits, Error> {
    Ok(flow_model::Limits {
        bytes: profile
            .limits
            .bytes
            .min(profile.limit("transaction_batch_bytes")?),
        ..profile.limits
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReceiptOperation {
    Construction,
    Fields(&'static [&'static str]),
    MappedFields(&'static [&'static str]),
    CancellationFields(&'static [&'static str]),
    Unknown,
}

impl ReceiptOperation {
    // Classify the existing closed receipt dispatch, not execution authority.
    // Unknown values remain deferred until after body authentication.
    fn decode(operation: &str) -> Self {
        match operation {
            "commit_construction" => Self::Construction,
            "admit_task" => Self::Fields(runtime_admissions::FIELDS),
            "save_workflow_plan" => Self::Fields(saved_plans::FIELDS),
            "validate_saved_plan" => Self::Fields(saved_plan_validation::FIELDS),
            "decide_workflow_branch" => Self::Fields(workflow_branches::DECISION_FIELDS),
            "skip_workflow_branch_task" => Self::Fields(workflow_branches::SKIP_FIELDS),
            #[cfg(test)]
            dependency_tests::TEST_MAPPED_ATTACHMENT_OPERATION => {
                Self::Fields(dependency_tests::TEST_MAPPED_ATTACHMENT_FIELDS)
            }
            "approve_trusted_compile" => Self::Fields(&[
                "intent_id",
                "record_id",
                "approval_digest",
                "subject",
                "validity_policy_id",
                "incarnation",
                "owner_generation",
                "committed_sequence",
            ]),
            "register_plan_request" => Self::Fields(&[
                "intent_id",
                "request_id",
                "request_digest",
                "incarnation",
                "owner_generation",
                "committed_sequence",
            ]),
            "cancel_unstarted_workflow_task" => {
                Self::CancellationFields(workflow_cancellations::FIELDS)
            }
            "init" => Self::Fields(&[
                "intent_id",
                "workspace_id",
                "incarnation",
                "genesis_event_id",
                "candidate_id",
                "committed_sequence",
                "owner_generation",
            ]),
            "register_definition"
            | "register_environment"
            | "register_source_snapshot"
            | "register_task_execution_policy"
            | "register_source_capture_policy"
            | "publish_keyed_discovery"
            | "register_asset_record"
            | "register_native_check_contract"
            | "register_native_check_evidence"
            | "register_publication_policy"
            | "register_source_map" => Self::Fields(&[
                "intent_id",
                "record_id",
                "incarnation",
                "owner_generation",
                "committed_sequence",
            ]),
            "seal_workflow_keyed_expansions" => Self::MappedFields(&[
                "intent_id",
                "record_id",
                "contract_id",
                "incarnation",
                "owner_generation",
                "committed_sequence",
                "template_count",
            ]),
            "reserve_workflow_expansion_template" => Self::MappedFields(&[
                "intent_id",
                "record_id",
                "workflow_id",
                "task_path",
                "incarnation",
                "owner_generation",
                "committed_sequence",
            ]),
            "reserve_workflow_expansion_cohort_template" => Self::MappedFields(&[
                "kind",
                "intent_id",
                "record_id",
                "workflow_id",
                "task_path",
                "plan_digest",
                "cohort_index",
                "incarnation",
                "owner_generation",
                "committed_sequence",
            ]),
            "activate_publication_policy" | "prepare_publication" | "accept_publication" => {
                Self::Fields(&[
                    "intent_id",
                    "incarnation",
                    "owner_generation",
                    "committed_sequence",
                    "candidate_id",
                    "root_id",
                    "policy_id",
                    "parent_event",
                    "validation_id",
                    "check_ids",
                    "checks",
                    "event_id",
                    "scope",
                ])
            }
            "observation_v1" => Self::Fields(&[
                "intent_id",
                "record_id",
                "incarnation",
                "owner_generation",
                "committed_sequence",
                "lookup_keys",
            ]),
            _ => Self::Unknown,
        }
    }
}

fn receipt_text<'r>(row: &'r rusqlite::Row<'_>, index: usize) -> rusqlite::Result<&'r str> {
    let value = row.get_ref(index)?;
    value.as_str().map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(index, value.data_type(), Box::new(error))
    })
}

/// Same-row SQL bytes only, not validated receipt data or native authority.
/// SQLite owns the BLOB until this row advances; no Rust export copy is needed
/// for immediate hash/decoder consumers. Null remains distinct from a type error.
enum ReceiptBlob<'r> {
    Borrowed(Option<&'r [u8]>),
    #[cfg(test)]
    Owned(Option<Vec<u8>>),
}

impl ReceiptBlob<'_> {
    fn bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Borrowed(bytes) => *bytes,
            #[cfg(test)]
            Self::Owned(bytes) => bytes.as_deref(),
        }
    }

    /// Callers retain all hash/decoder charges. This describes only the actual
    /// extra Vec export in the original owning representation.
    fn export_copy_passes(&self) -> usize {
        match self {
            Self::Borrowed(_) => 0,
            #[cfg(test)]
            Self::Owned(_) => 1,
        }
    }
}

#[cfg(test)]
thread_local! {
    static OWN_NAMESPACE_BLOBS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn with_owned_namespace_blobs<T>(load: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            OWN_NAMESPACE_BLOBS.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(OWN_NAMESPACE_BLOBS.with(|flag| flag.replace(true)));
    load()
}

fn receipt_blob<'r>(row: &'r rusqlite::Row<'_>, index: usize) -> rusqlite::Result<ReceiptBlob<'r>> {
    #[cfg(test)]
    if OWN_NAMESPACE_BLOBS.with(std::cell::Cell::get) {
        return row.get(index).map(ReceiptBlob::Owned);
    }
    let value = row.get_ref(index)?;
    match value {
        rusqlite::types::ValueRef::Null => Ok(ReceiptBlob::Borrowed(None)),
        _ => value
            .as_blob()
            .map(|bytes| ReceiptBlob::Borrowed(Some(bytes)))
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(index, value.data_type(), Box::new(error))
            }),
    }
}

#[cfg(test)]
mod receipt_blob_tests {
    use super::*;

    #[test]
    fn row_blobs_borrow_actual_sql_storage_and_keep_owned_error_mapping() {
        let c = Connection::open_in_memory().unwrap();
        let source = [0_u8, 255, b'{', b'}'];
        for owned in [false, true] {
            let read = || {
                c.query_row("SELECT ?1", [source.as_slice()], |row| {
                    let sql = row.get_ref(0)?.as_blob().unwrap();
                    let actual = receipt_blob(row, 0)?;
                    assert_eq!(actual.bytes(), Some(sql));
                    assert_eq!(actual.bytes().unwrap().as_ptr() == sql.as_ptr(), !owned);
                    assert_eq!(actual.export_copy_passes(), usize::from(owned));
                    Ok(())
                })
                .unwrap()
            };
            if owned {
                with_owned_namespace_blobs(read);
            } else {
                read();
            }
            let null = || {
                c.query_row("SELECT NULL", [], |row| {
                    assert!(receipt_blob(row, 0)?.bytes().is_none());
                    Ok(())
                })
                .unwrap()
            };
            if owned {
                with_owned_namespace_blobs(null);
            } else {
                null();
            }
            let wrong_type =
                || c.query_row("SELECT 'text'", [], |row| receipt_blob(row, 0).map(|_| ()));
            let result = if owned {
                with_owned_namespace_blobs(wrong_type)
            } else {
                wrong_type()
            };
            assert_eq!(result.map_err(db_error), Err(Error("STORAGE_IO")));
        }
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_owned_namespace_blobs(|| panic!("owned row-blob test lane unwind"));
        }));
        assert!(unwind.is_err());
        c.query_row("SELECT ?1", [source.as_slice()], |row| {
            assert_eq!(receipt_blob(row, 0)?.export_copy_passes(), 0);
            Ok(())
        })
        .unwrap();
        assert_eq!(c.total_changes(), 0);
    }
}

#[derive(Clone, Copy)]
struct ReceiptMeta {
    request_matches: bool,
    length: i64,
    digest_length: i64,
    operation: ReceiptOperation,
    source_compile: bool,
    sequence: i64,
}

struct RegistrationReceiptMeta<'a> {
    request_matches: bool,
    length: i64,
    digest_length: i64,
    operation: &'a str,
    sequence: i64,
}

fn lookup(
    connection: &Connection,
    intent: &str,
    request: &str,
    profile: &OperationalProfile,
) -> Result<Option<Value>, Error> {
    lookup_with_meta(connection, intent, request, profile, None)
}

/// A context reader has authenticated the registration fact. Bind its expected
/// operation/sequence in the same query that obtains receipt metadata, then run
/// every ordinary namespace, bounds, digest, canonical and field check below.
fn lookup_registration_receipt(
    connection: &Connection,
    intent: &str,
    request: Result<String, Error>,
    operation: &str,
    sequence: i64,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    let (request_matches, length, digest_length): (bool, i64, i64) = connection.query_row(
        "SELECT request_digest=?4,length(receipt_body),length(CAST(receipt_digest AS BLOB)) FROM intents WHERE intent_id=?1 AND operation=?2 AND committed_sequence=?3",
        params![intent, operation, sequence, request.as_deref().unwrap_or("")],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).map_err(db_error)?;
    // Context previously checked operation/sequence before deriving the request.
    // Preserve that refusal priority even if local request admission failed.
    let request = request?;
    let meta = RegistrationReceiptMeta {
        request_matches,
        length,
        digest_length,
        operation,
        sequence,
    };
    lookup_with_meta(connection, intent, &request, profile, Some(meta))?
        .ok_or(Error("CORRUPT_STORE"))
}

fn lookup_with_meta(
    connection: &Connection,
    intent: &str,
    request: &str,
    profile: &OperationalProfile,
    prepared_meta: Option<RegistrationReceiptMeta<'_>>,
) -> Result<Option<Value>, Error> {
    constructions::check_namespace(connection, intent, request)?;
    source_capture::check_intent(connection, intent, request, profile)?;
    let launch_intent: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM launches WHERE intent_id=?1)",
            [intent],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if launch_intent {
        return Err(Error("INTENT_COLLISION"));
    }
    let found = if let Some(meta) = prepared_meta {
        if !meta.request_matches {
            return Err(Error("INTENT_COLLISION"));
        }
        Some(ReceiptMeta {
            request_matches: meta.request_matches,
            length: meta.length,
            digest_length: meta.digest_length,
            operation: ReceiptOperation::decode(meta.operation),
            source_compile: meta.operation == "approve_trusted_compile",
            sequence: meta.sequence,
        })
    } else {
        connection.query_row(
        "SELECT request_digest,length(receipt_body),length(CAST(receipt_digest AS BLOB)),operation,committed_sequence FROM intents WHERE intent_id=?1", [intent],
        |row| {
            let request_matches = receipt_text(row, 0)? == request;
            let length = row.get(1)?;
            let digest_length: i64 = row.get(2)?;
            let operation = ReceiptOperation::decode(receipt_text(row, 3)?);
            let source_compile=receipt_text(row,3)?=="approve_trusted_compile";
            Ok(ReceiptMeta { request_matches,length,digest_length,operation,source_compile,sequence:row.get(4)? })
        }).optional().map_err(db_error)?
    };
    let Some(meta) = found else {
        return Ok(None);
    };
    #[cfg(test)]
    receipt_digest_admission_tests::observe_metadata(&meta);
    if !meta.request_matches {
        return Err(Error("INTENT_COLLISION"));
    }
    if meta.length < 0 || meta.length as u64 > profile.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // The validated STRICT catalog enforces TEXT NOT NULL. Count bytes, not
    // Unicode characters: fixed SHA-256 text is "sha256:" plus 64 ASCII hex
    // digits, not a selected resource ceiling or digest authentication.
    if meta.digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    read_operation::native_owned_memory(
        connection,
        (meta.length as usize)
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let (bytes, digest): (Vec<u8>, String) = connection
        .query_row(
            "SELECT receipt_body,receipt_digest FROM intents WHERE intent_id=?1",
            [intent],
            |row| {
                let digest: String = row.get(1)?;
                #[cfg(test)]
                receipt_digest_admission_tests::mark_digest(digest.len());
                let bytes: Vec<u8> = row.get(0)?;
                #[cfg(test)]
                receipt_digest_admission_tests::mark_body(bytes.len());
                Ok((bytes, digest))
            },
        )
        .map_err(db_error)?;
    if read_operation::native_phase(connection, || {
        #[cfg(test)]
        receipt_digest_admission_tests::mark_receipt_phase(0);
        Ok(identity::blob_digest(&bytes))
    })? != digest
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let data = read_operation::native_phase(connection, || {
        #[cfg(test)]
        receipt_digest_admission_tests::mark_receipt_phase(1);
        json::parse(&bytes, profile.limits)
    })?;
    if read_operation::native_phase(connection, || {
        #[cfg(test)]
        receipt_digest_admission_tests::mark_receipt_phase(2);
        canonical(&data, profile)
    })? != bytes
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if meta.operation == ReceiptOperation::Construction {
        let outcome =
            constructions::read(connection, profile, intent)?.ok_or(Error("CORRUPT_STORE"))?;
        let expected_sequence = meta.sequence.to_string();
        if outcome["request_digest"] != request
            || outcome["state"] != "COMMITTED"
            || outcome["committed_sequence"].as_str() != Some(expected_sequence.as_str())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(Some(outcome.into_owned(connection)?));
    }
    let source_compile = meta.source_compile;
    let (fields, mapped, cancellation) = match meta.operation {
        ReceiptOperation::Fields(fields) => (fields, false, false),
        ReceiptOperation::MappedFields(fields) => (fields, true, false),
        ReceiptOperation::CancellationFields(fields) => (fields, false, true),
        _ => return Err(Error("CORRUPT_STORE")),
    };
    let mut fields = fields.to_vec();
    if mapped && data.get("execution_segment").is_some() {
        mapped_invocation_authority::require(connection, profile)?;
        fields.push("execution_segment");
    }
    if cancellation && data.get("execution_segment").is_some() {
        workflow_cancellations::require_recovery(connection, profile)?;
        fields.push("execution_segment");
    }
    if source_compile && source_invocations::enabled(connection, profile)? {
        fields.push("source_invocation_origin");
    }
    exact_fields(data.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if source_compile {
        source_invocations::verify_child_origin(
            connection,
            profile,
            intent,
            "approval",
            data.get("source_invocation_origin"),
        )?;
    }
    // Only equality escapes the row; keep UTF-8 decoding before generation and
    // before the final field refusals, without owning the stored owner text.
    let (incarnation_matches, generation): (bool, i64) = connection
        .query_row(
            "SELECT incarnation,owner_generation FROM facts WHERE sequence=?1",
            [meta.sequence],
            |row| {
                let incarnation_matches =
                    data["incarnation"].as_str() == Some(receipt_text(row, 0)?);
                Ok((incarnation_matches, row.get(1)?))
            },
        )
        .map_err(db_error)?;
    #[cfg(test)]
    receipt_digest_admission_tests::observe_owner(0);
    let expected_generation = generation.to_string();
    let expected_sequence = meta.sequence.to_string();
    if data["intent_id"] != intent
        || !incarnation_matches
        || data["owner_generation"].as_str() != Some(expected_generation.as_str())
        || data["committed_sequence"].as_str() != Some(expected_sequence.as_str())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(data))
}

fn context_request_digest(
    operation: &str,
    id: &str,
    profile: &OperationalProfile,
) -> Result<String, Error> {
    Ok(identity::blob_digest(&canonical(
        &object!({"operation":operation,"record_id":id,"profile_id":profile.profile_id}),
        profile,
    )?))
}

fn insert_record(
    connection: &Connection,
    id: &str,
    domain: &str,
    body: &Value,
    sequence: i64,
    profile: &OperationalProfile,
) -> Result<bool, Error> {
    let prior_length: Option<i64> = connection
        .query_row(
            "SELECT length(canonical_body) FROM records WHERE record_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let bytes = if prior_length.is_some() {
        canonical(body, profile)?
    } else {
        write_canonical(body, profile)?
    };
    insert_record_bytes(connection, id, domain, &bytes, sequence, prior_length)
}

/// Encoding/limit evidence only. Native semantic validation, fencing and the
/// aggregate mutation admission remain with the existing authoritative writer.
fn insert_record_prepared(
    connection: &Connection,
    id: &str,
    domain: &str,
    body: &identity::CanonicalValue,
    sequence: i64,
    profile: &OperationalProfile,
) -> Result<bool, Error> {
    let prior_length: Option<i64> = connection
        .query_row(
            "SELECT length(canonical_body) FROM records WHERE record_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if prior_length.is_none() && body.as_bytes().len() > write_limits(profile)?.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    insert_record_bytes(
        connection,
        id,
        domain,
        body.as_bytes(),
        sequence,
        prior_length,
    )
}

fn insert_record_bytes(
    connection: &Connection,
    id: &str,
    domain: &str,
    bytes: &[u8],
    sequence: i64,
    prior_length: Option<i64>,
) -> Result<bool, Error> {
    if prior_length.is_some_and(|length| length < 0 || length as u64 != bytes.len() as u64) {
        return Err(Error("IDENTITY_COLLISION"));
    }
    let prior: Option<Vec<u8>> = connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if let Some(prior) = prior {
        if prior != bytes {
            return Err(Error("IDENTITY_COLLISION"));
        }
        let matches: bool = connection.query_row(
            "SELECT domain=?2 AND format_major=1 AND body_digest=?3 FROM records WHERE record_id=?1",
            params![id,domain,identity::blob_digest(&prior)],|row|row.get(0)).map_err(db_error)?;
        if !matches {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(false);
    }
    connection
        .execute(
            "INSERT INTO records VALUES(?1,?2,1,?3,?4,?5)",
            params![id, domain, bytes, identity::blob_digest(bytes), sequence],
        )
        .map_err(db_error)?;
    Ok(true)
}

fn fact(
    connection: &Connection,
    sequence: i64,
    stamp: &OwnerStamp,
    entity: &str,
    kind: &str,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let body = identity::CanonicalValue::new(body, write_limits(profile)?)?;
    fact_prepared(connection, sequence, stamp, entity, kind, &body)
}

fn fact_prepared(
    connection: &Connection,
    sequence: i64,
    stamp: &OwnerStamp,
    entity: &str,
    kind: &str,
    body: &identity::CanonicalValue,
) -> Result<(), Error> {
    let bytes = body.as_bytes();
    connection.execute("INSERT INTO facts VALUES(?1,?2,?3,?4,?5,?6,?7,?8,strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
        params![sequence,stamp.incarnation,stamp.generation,entity,kind,bytes,identity::blob_digest(bytes),
                if sequence == 1 { None } else { Some(sequence - 1) }]).map_err(db_error)?;
    Ok(())
}

struct Intent<'a> {
    id: &'a str,
    operation: &'a str,
    request_digest: &'a str,
}

fn receipt(
    connection: &Connection,
    intent: Intent<'_>,
    incarnation: &str,
    sequence: i64,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    prepare_receipt(connection, intent, incarnation, sequence, body, profile)?.write(connection)
}

/// A namespace-checked immutable receipt encoding. Preparation remains read
/// work; consuming this value performs only the already-bounded INSERT.
struct PreparedReceipt<'a> {
    intent: Intent<'a>,
    incarnation: &'a str,
    sequence: i64,
    bytes: Vec<u8>,
    digest: String,
}
impl PreparedReceipt<'_> {
    fn write(self, connection: &Connection) -> Result<(), Error> {
        connection
            .execute(
                "INSERT INTO intents VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![
                    self.intent.id,
                    self.incarnation,
                    self.intent.operation,
                    self.intent.request_digest,
                    self.bytes,
                    self.digest,
                    self.sequence
                ],
            )
            .map_err(db_error)?;
        Ok(())
    }
}

fn prepare_receipt<'a>(
    connection: &Connection,
    intent: Intent<'a>,
    incarnation: &'a str,
    sequence: i64,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<PreparedReceipt<'a>, Error> {
    // These operations consume the task command reserved by WORKFLOW_INTENDED;
    // their writers independently bind the exact invocation and selected path.
    let declared_role =
        declared_expansions::authorize_receipt(connection, profile, intent.id, intent.operation)?;
    if intent.operation == "reserve_workflow_expansion_cohort_template" {
        declared_expansions::verify_cohort_slot_scope(connection, profile, intent.id, body)?;
    }
    if !declared_role
        && !matches!(
            intent.operation,
            "admit_task"
                | "cancel_unstarted_workflow_task"
                | "reserve_workflow_expansion_template"
                | "skip_workflow_branch_task"
        )
    {
        // Only the existing prepared workflow writer consumes a saved workflow
        // reservation. It has compared the native saved Plan before this tail.
        let saved_workflow = intent.operation == "run_workflow"
            && body["command"]["arguments"]["saved_plan"] == "EXPLICIT_APPLY_V1";
        workflows::check_namespace(
            connection,
            profile,
            intent.id,
            saved_workflow.then_some(intent.id),
        )?;
    }
    let bytes = write_canonical(body, profile)?;
    let digest = identity::blob_digest(&bytes);
    Ok(PreparedReceipt {
        intent,
        incarnation,
        sequence,
        bytes,
        digest,
    })
}

fn projection(
    connection: &Connection,
    key: &str,
    sequence: i64,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let body = identity::CanonicalValue::new(body, write_limits(profile)?)?;
    projection_prepared(connection, key, sequence, &body)
}

fn projection_prepared(
    connection: &Connection,
    key: &str,
    sequence: i64,
    body: &identity::CanonicalValue,
) -> Result<(), Error> {
    let bytes = body.as_bytes();
    connection.execute("UPDATE read_projection_versions SET valid_to=?1 WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?2 AND valid_to IS NULL", params![sequence,key]).map_err(db_error)?;
    connection
        .execute(
            "INSERT INTO read_projection_versions VALUES('metadata','1',?1,?2,NULL,0,?3,?4)",
            params![key, sequence, bytes, identity::blob_digest(bytes)],
        )
        .map_err(db_error)?;
    Ok(())
}

fn state(connection: &Connection) -> Result<Value, Error> {
    connection.query_row("SELECT workspace_id,incarnation,generation,head_acceptance,last_sequence,profile_id,record_count,accepted_event_count,candidate_output_count FROM workspace_header WHERE singleton=1 AND status='ACTIVE'", [], |row| {
        Ok(object!({"workspace_id":row.get::<_,String>(0)?,"incarnation":row.get::<_,String>(1)?,
            "generation":row.get::<_,i64>(2)?.to_string(),"head_acceptance":row.get::<_,String>(3)?,
            "last_sequence":row.get::<_,i64>(4)?.to_string(),"profile_id":row.get::<_,String>(5)?,
            "record_count":row.get::<_,i64>(6)?.to_string(),"accepted_event_count":row.get::<_,i64>(7)?.to_string(),"candidate_output_count":row.get::<_,i64>(8)?.to_string()}))
    }).map_err(db_error)
}

fn check_header(
    connection: &Connection,
    header: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    // One bounded native opening-coherence operation, before any generation or
    // caller mutation. Nested callers inherit their existing meter. No proof is
    // retained across connections, roots, incarnations or owner acquisitions.
    let operation =
        read_operation::Operation::begin(connection, profile, std::time::Instant::now())?;
    let result = check_header_inner(connection, header, profile).and_then(|()| {
        saved_plans::require_default_absence(connection, profile, &header["record_contracts"])?;
        observation_receipts::require_default_absence(connection, &header["record_contracts"])
    });
    operation.finish(connection, result)
}

fn check_header_inner(
    connection: &Connection,
    header: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let actual = state(connection)?;
    for name in ["workspace_id", "incarnation", "profile_id"] {
        if actual[name] != header[name] {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if header["record_contracts"]["required_contracts"][crate::storage_format::EVENT_TIME_FRESHNESS]
        == 1
    {
        return freshness::verify_initialization(connection, profile, header);
    }
    let length:i64=connection.query_row("SELECT length(canonical_body) FROM facts WHERE sequence=1 AND kind='WORKSPACE_INITIALIZED'",[],|row|row.get(0)).map_err(db_error)?;
    if !(1..=4096).contains(&length) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let (raw,digest):(Vec<u8>,String)=connection.query_row("SELECT canonical_body,body_digest FROM facts WHERE sequence=1 AND kind='WORKSPACE_INITIALIZED'",[],|row|Ok((row.get(0)?,row.get(1)?))).map_err(db_error)?;
    let initialization = json::parse(&raw, crate::storage_format::limits())?;
    if identity::blob_digest(&raw) != digest
        || initialization["record_contracts"] != header["record_contracts"]
        || initialization["record_contracts_digest"] != header["record_contracts_digest"]
        || initialization["ddl_source_digest"] != header["ddl_source_digest"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn stamp(connection: &Connection) -> Result<OwnerStamp, Error> {
    connection
        .query_row(
            "SELECT incarnation,generation FROM workspace_header WHERE singleton=1",
            [],
            |row| {
                Ok(OwnerStamp {
                    incarnation: row.get(0)?,
                    generation: row.get(1)?,
                })
            },
        )
        .map_err(db_error)
}

fn admit_write(
    root: &Root,
    connection: &Connection,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    // Capacity admission may checkpoint WAL; callers must not label this helper
    // pure prevalidation. It never grants command acceptance or launch authority.
    let reserve = profile
        .limit("transaction_batch_bytes")?
        .checked_mul(64)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    root.filesystem(reserve)?;
    let capacity = profile.limit("wal_growth_bytes")? as u64;
    let wal_bytes = || -> Result<u64, Error> {
        Ok(root.database_file_size("metadata.sqlite-wal")?.unwrap_or(0))
    };
    if wal_bytes()?
        .checked_add(reserve as u64)
        .ok_or(Error("RESOURCE_LIMIT"))?
        > capacity
    {
        let _: (i64, i64, i64) = connection
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(db_error)?;
        if wal_bytes()?
            .checked_add(reserve as u64)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > capacity
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    Ok(())
}

/// Initialization phases expose no usable receipt until the format descriptor is
/// synchronized. The same phases are used by CLI and crash-boundary experiments.
pub struct Initializer<'a> {
    connection: Connection,
    _guard: ContentGuard,
    _owner: Owner,
    root: Root,
    profile: &'a OperationalProfile,
    request: Value,
    committed: Option<Value>,
}

impl<'a> Initializer<'a> {
    pub fn prepare(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
    ) -> Result<Self, Error> {
        Self::prepare_contracts(path, intent, profile, None)
    }

    /// Explicit candidate initializer for prepared module identity v1. Ordinary
    /// initialization keeps its prior required contracts; existing workspaces
    /// are never upgraded or resealed by this entry point.
    pub fn prepare_module_identity_v1(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
    ) -> Result<Self, Error> {
        let mut contracts = crate::storage_format::manifest()?;
        contracts["required_contracts"][crate::storage_format::PREPARED_MODULE_IDENTITY] =
            object!(1);
        Self::prepare_contracts(path, intent, profile, Some(contracts))
    }

    /// Fresh-only layout successor. The V1 initializer and default are unchanged.
    pub fn prepare_module_layout_v2(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
    ) -> Result<Self, Error> {
        let mut contracts = crate::storage_format::manifest()?;
        contracts["required_contracts"][crate::storage_format::PREPARED_MODULE_IDENTITY] =
            object!(1);
        contracts["required_contracts"][flow_model::prepared_identity::LAYOUT_CAPABILITY] =
            object!(1);
        Self::prepare_contracts(path, intent, profile, Some(contracts))
    }

    /// Explicit fresh candidate store; no changes to default check semantics.
    pub fn prepare_output_schema_checks(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
    ) -> Result<Self, Error> {
        let mut contracts = crate::storage_format::manifest()?;
        contracts["required_contracts"][crate::storage_format::OUTPUT_SCHEMA_CHECKS] = object!(1);
        Self::prepare_contracts(path, intent, profile, Some(contracts))
    }

    /// Seal one separately authorized operator grant before any invocation.
    pub fn prepare_event_time_freshness(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
        grant: Value,
    ) -> Result<Self, Error> {
        let mut contracts = crate::storage_format::manifest()?;
        contracts["required_contracts"][crate::storage_format::EVENT_TIME_FRESHNESS] = object!(1);
        contracts["event_time_freshness_grant"] = grant;
        crate::storage_format::validate_manifest(&contracts)?;
        Self::prepare_contracts(path, intent, profile, Some(contracts))
    }

    /// Explicit new-workspace saved-plan contract; no existing header upgrade.
    pub fn prepare_with_saved_plans(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
        saved_plans: bool,
    ) -> Result<Self, Error> {
        Self::prepare_plan_contracts(path, intent, profile, saved_plans, false)
    }

    /// Select the two independent candidate contracts for a fresh workspace.
    /// Semantic callable identity does not confer saved-plan execution authority.
    pub fn prepare_plan_contracts(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
        saved_plans: bool,
        module_identity: bool,
    ) -> Result<Self, Error> {
        Self::prepare_native_contracts(path, intent, profile, saved_plans, module_identity, false)
    }

    /// Explicit fresh development successor; never upgrades an existing genesis.
    pub fn prepare_observation_development(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
    ) -> Result<Self, Error> {
        Self::prepare_native_contracts(path, intent, profile, false, false, true)
    }

    /// Independent opt-in native capabilities share one fresh genesis/writer.
    pub fn prepare_indexed_observation_development(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
    ) -> Result<Self, Error> {
        let mut contracts = crate::storage_format::manifest()?;
        contracts["required_contracts"][flow_model::observation::CAPABILITY] =
            object!(flow_model::observation::CAPABILITY_VERSION);
        contracts["required_contracts"][flow_model::observation::indexed::CAPABILITY] =
            object!(flow_model::observation::indexed::CAPABILITY_VERSION);
        contracts["required_contracts"][crate::storage_format::RETENTION_DELETION] = object!(1);
        Self::prepare_contracts(path, intent, profile, Some(contracts))
    }

    /// Independent opt-in native capabilities share one fresh genesis/writer.
    pub fn prepare_native_contracts(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
        saved_plans: bool,
        module_identity: bool,
        observations: bool,
    ) -> Result<Self, Error> {
        Self::prepare_calendar_contracts(
            path,
            intent,
            profile,
            saved_plans,
            module_identity,
            observations,
            false,
        )
    }

    /// Independent fresh-workspace selection; never rewrites populated formats.
    pub fn prepare_calendar_contracts(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
        saved_plans: bool,
        module_identity: bool,
        observations: bool,
        monthly_windows: bool,
    ) -> Result<Self, Error> {
        let mut contracts = crate::storage_format::manifest()?;
        if monthly_windows {
            contracts["required_contracts"][crate::storage_format::MONTHLY_CALENDAR_WINDOWS] =
                object!(1);
        }
        if saved_plans {
            contracts["required_contracts"][crate::storage_format::SAVED_WORKFLOW_PLANS] =
                object!(1);
            contracts["required_contracts"][crate::storage_format::RETENTION_DELETION] = object!(1);
        }
        if module_identity {
            contracts["required_contracts"][crate::storage_format::PREPARED_MODULE_IDENTITY] =
                object!(1);
        }
        if observations {
            contracts["required_contracts"][flow_model::observation::CAPABILITY] =
                object!(flow_model::observation::CAPABILITY_VERSION);
            contracts["required_contracts"][crate::storage_format::RETENTION_DELETION] = object!(1);
        }
        Self::prepare_contracts(path, intent, profile, Some(contracts))
    }

    // Private selection seam for native conformance fixtures. Public/default
    // initialization still selects exactly storage_format::manifest().
    fn prepare_contracts(
        path: &Path,
        intent: &str,
        profile: &'a OperationalProfile,
        selected_contracts: Option<Value>,
    ) -> Result<Self, Error> {
        // Phase 1: profile/identity/owner checks followed by durable bootstrap
        // intent and database creation/configuration. Preparation has effects;
        // dropping it closes connections/locks but preserves recovery evidence.
        valid_intent(intent)?;
        admit(profile)?;
        let root = Root::open(path, true)?;
        root.filesystem(
            profile
                .limit("staging_bytes")?
                .checked_add(profile.limit("wal_growth_bytes")?)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        root.reject_historical_layout()?;
        let prior_header = header(&root, profile)?;
        let has_intent = root.open_file("init-request.json", false, false)?.is_some();
        let owner = Owner::acquire(&root, prior_header.is_none() && !has_intent)?;
        owner.verify(&root)?;
        let existing_header = header(&root, profile)?;
        let contracts = match selected_contracts {
            Some(contracts) => {
                crate::storage_format::validate_manifest(&contracts)?;
                contracts
            }
            None => crate::storage_format::manifest()?,
        };
        let contracts_digest = crate::storage_format::digest(&contracts)?;
        let semantic = object!({"operation":"init","profile_id":profile.profile_id,"selected_store":"SQLITE_WAL","schema_digest":sqlite::physical_schema_digest()?,"record_contracts_digest":contracts_digest});
        let digest = identity::blob_digest(&canonical(&semantic, profile)?);
        let request = if let Some(request) = read_json(&root, "init-request.json", profile)? {
            exact_fields(
                request.as_object().ok_or(Error("CORRUPT_STORE"))?,
                &[
                    "intent_id",
                    "request_digest",
                    "workspace_id",
                    "incarnation",
                    "genesis_event_id",
                    "record_contracts",
                    "record_contracts_digest",
                    "ddl_source_digest",
                ],
            )?;
            if request["intent_id"] != intent {
                return Err(Error("WORKSPACE_EXISTS"));
            }
            let stored_contracts_digest =
                crate::storage_format::digest(&request["record_contracts"])?;
            if request["record_contracts_digest"] != stored_contracts_digest {
                return Err(Error("CORRUPT_STORE"));
            }
            if stored_contracts_digest != contracts_digest {
                return Err(Error("INTENT_COLLISION"));
            }
            if request["request_digest"] != digest {
                return Err(Error("INTENT_COLLISION"));
            }
            if !valid_event("workspace", &request["workspace_id"])
                || !valid_event("incarnation", &request["incarnation"])
                || !valid_event("acceptance", &request["genesis_event_id"])
            {
                return Err(Error("CORRUPT_STORE"));
            }
            request
        } else {
            if existing_header.is_some() {
                return Err(Error("CORRUPT_STORE"));
            }
            for entry in std::fs::read_dir(root.path("")).map_err(|_| Error("STORAGE_IO"))? {
                let entry = entry.map_err(|_| Error("STORAGE_IO"))?;
                if entry.file_name() != "owner.lock" {
                    return Err(Error("WORKSPACE_NOT_EMPTY"));
                }
            }
            let request = object!({"intent_id":intent,"request_digest":digest,"workspace_id":event_id("workspace")?,
                "incarnation":event_id("incarnation")?,"genesis_event_id":event_id("acceptance")?,"record_contracts":contracts,"record_contracts_digest":contracts_digest,"ddl_source_digest":sqlite::ddl_source_digest()});
            root.install("init-request.json", &canonical(&request, profile)?)?;
            request
        };
        let guard = ContentGuard::shared(&root, existing_header.is_none())?;
        root.prepare_database_file()?;
        root.validate_database_files()?;
        let connection = sqlite::connect(
            &root.sqlite_path()?,
            profile,
            true,
            existing_header.is_none(),
        )?;
        if let Some(header) = existing_header {
            sqlite::validate_schema(&connection)?;
            check_header(&connection, &header, profile)?;
        }
        Ok(Self {
            connection,
            _guard: guard,
            _owner: owner,
            root,
            profile,
            request,
            committed: None,
        })
    }

    pub fn commit(&mut self) -> Result<(), Error> {
        // Phase 2: validate/replay or prepare and commit one SQL genesis group.
        // Successful SQL commit alone is not an initialization acknowledgement.
        self._owner.verify(&self.root)?;
        if self.committed.is_some() {
            return Ok(());
        }
        let profile = self.profile;
        let request = &self.request;
        let intent = request["intent_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let digest = request["request_digest"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let count: i64 = self
            .connection
            .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
            .map_err(db_error)?;
        if count != 0 {
            sqlite::validate_schema(&self.connection)?;
            self.committed = Some(
                lookup(&self.connection, intent, digest, profile)?.ok_or(Error("CORRUPT_STORE"))?,
            );
            return Ok(());
        }
        let workspace = request["workspace_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let incarnation = request["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let genesis = request["genesis_event_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let stamp = OwnerStamp {
            incarnation: incarnation.to_owned(),
            generation: 1,
        };
        let policy = object!({"kind":"EMPTY_GENESIS_ONLY","profile_id":profile.profile_id});
        let policy_id = identity::content_id("policy", &policy, profile.limits)?;
        let candidate = object!({"workspace_id":workspace,"incarnation":incarnation,"base_acceptance_event":null,
            "definition_id":null,"environment_id":null,"result_set":[],"check_ids":[],"policy_id":policy_id});
        let candidate_id = identity::content_id("candidate", &candidate, profile.limits)?;
        let acceptance = object!({"workspace_id":workspace,"incarnation":incarnation,"parent_event":null,
            "candidate_id":candidate_id,"intent_id":intent,"intent_payload_digest":digest,"reason":"GENESIS","committed_sequence":"2"});
        let result = object!({"intent_id":intent,"workspace_id":workspace,"incarnation":incarnation,"genesis_event_id":genesis,
            "candidate_id":candidate_id,"committed_sequence":"2","owner_generation":"1"});
        let initial_view = object!({"workspace_id":workspace,"incarnation":incarnation,"generation":"1",
            "head_acceptance":genesis,"last_sequence":"2","profile_id":profile.profile_id,"record_count":"4","accepted_event_count":"1","candidate_output_count":"0"});
        let mut batch_bytes = 0_usize;
        for body in [
            &profile.payload,
            &policy,
            &candidate,
            &acceptance,
            request,
            &acceptance,
            &result,
            &initial_view,
        ] {
            batch_bytes = batch_bytes
                .checked_add(canonical(body, profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if batch_bytes > profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if profile.limit("transaction_batch_events")? < 2 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        admit_write(&self.root, &self.connection, profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        tx.execute_batch(sqlite::SCHEMA).map_err(db_error)?;
        tx.execute(
            "INSERT INTO schema_info VALUES(1,1,'SQLITE_WAL',?1)",
            [sqlite::physical_schema_digest()?],
        )
        .map_err(db_error)?;
        fact(
            &tx,
            1,
            &stamp,
            workspace,
            "WORKSPACE_INITIALIZED",
            request,
            profile,
        )?;
        fact(
            &tx,
            2,
            &stamp,
            genesis,
            "GENESIS_ACCEPTED",
            &acceptance,
            profile,
        )?;
        insert_record(
            &tx,
            &profile.profile_id,
            "profile",
            &profile.payload,
            1,
            profile,
        )?;
        insert_record(&tx, &policy_id, "policy", &policy, 1, profile)?;
        insert_record(&tx, &candidate_id, "candidate", &candidate, 2, profile)?;
        insert_record(&tx, genesis, "acceptance", &acceptance, 2, profile)?;
        tx.execute(
            "INSERT INTO candidates(candidate_id,base_acceptance,result_set_digest,policy_id) VALUES(?1,NULL,?2,?3)",
            params![candidate_id, identity::blob_digest(b"[]"), policy_id],
        )
        .map_err(db_error)?;
        receipt(
            &tx,
            Intent {
                id: intent,
                operation: "init",
                request_digest: digest,
            },
            incarnation,
            2,
            &result,
            profile,
        )?;
        tx.execute(
            "INSERT INTO accepted_events VALUES(?1,?2,NULL,?3,?4,?5,'GENESIS',2)",
            params![genesis, incarnation, candidate_id, intent, digest],
        )
        .map_err(db_error)?;
        tx.execute(
            "INSERT INTO workspace_header VALUES(1,?1,?2,1,'ACTIVE',?3,2,?4,4,1,0)",
            params![workspace, incarnation, genesis, profile.profile_id],
        )
        .map_err(db_error)?;
        projection(&tx, "workspace", 2, &state(&tx)?, profile)?;
        tx.commit().map_err(db_error)?;
        self.committed = Some(result);
        Ok(())
    }

    pub fn finish(mut self) -> Result<Value, Error> {
        // Phase 3: install/sync the matching format descriptor after SQL commit.
        // Seal failure retains the same genesis/bootstrap identity for retry.
        self.commit()?;
        self._owner.verify(&self.root)?;
        let data = state(&self.connection)?;
        let expected = object!({"schema_version":2,"schema_digest":sqlite::physical_schema_digest()?,"record_contracts":self.request["record_contracts"],"record_contracts_digest":self.request["record_contracts_digest"],"ddl_source_digest":self.request["ddl_source_digest"],
            "selected_store":"SQLITE_WAL","workspace_id":data["workspace_id"],"incarnation":data["incarnation"],"profile_id":self.profile.profile_id});
        // Also cover bootstrap replay without an installed format descriptor:
        // no contradictory default witness can be sealed into a usable store.
        check_header(&self.connection, &expected, self.profile)?;
        match header(&self.root, self.profile)? {
            Some(existing) if existing != expected => return Err(Error("CORRUPT_STORE")),
            Some(_) => (),
            None => {
                let mut bytes = crate::storage_format::HEADER_MAGIC.to_vec();
                bytes.extend(canonical(&expected, self.profile)?);
                self.root.install("format.json", &bytes)?;
            }
        }
        self.root.sync()?;
        self.root.validate_database_files()?;
        let receipt = self.committed.take().ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        // Phase 4: explicit SQLite close precedes final sync and receipt return;
        // struct field order also closes the connection before releasing locks
        // on error. No WAL/SHM is deleted to repair a live database.
        self.connection
            .close()
            .map_err(|(_, error)| db_error(error))?;
        self.root.sync()?;
        Ok(receipt)
    }
}

pub fn initialize(path: &Path, intent: &str, profile: &OperationalProfile) -> Result<Value, Error> {
    Initializer::prepare(path, intent, profile)?.finish()
}

pub struct Store<'a> {
    connection: Connection,
    _guard: ContentGuard,
    _owner: Owner,
    root: Root,
    profile: &'a OperationalProfile,
    stamp: OwnerStamp,
    owner_started: std::time::Instant,
}

fn acquire_generation(
    root: &Root,
    owner: &Owner,
    connection: &mut Connection,
    profile: &OperationalProfile,
) -> Result<OwnerStamp, Error> {
    owner.verify(root)?;
    let prior = stamp(connection)?;
    if prior.generation < 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut current = prior.clone();
    current.generation = current
        .generation
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    admit_write(root, connection, profile)?;
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != prior {
        return Err(Error("STALE_OWNER"));
    }
    let sequence: i64 = tx
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    let next = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    fact(
        &tx,
        next,
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &object!({"generation":current.generation.to_string()}),
        profile,
    )?;
    tx.execute(
        "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
        params![current.generation, next],
    )
    .map_err(db_error)?;
    projection(&tx, "workspace", next, &state(&tx)?, profile)?;
    tx.commit().map_err(db_error)?;
    Ok(current)
}

impl<'a> Store<'a> {
    pub fn open(path: &Path, profile: &'a OperationalProfile) -> Result<Self, Error> {
        let owner_started = std::time::Instant::now();
        admit(profile)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut connection = sqlite::connect(&root.sqlite_path()?, profile, true, false)?;
        sqlite::validate_schema(&connection)?;
        check_header(&connection, &header, profile)?;
        launch::reject_unfinished(&connection, profile)?;
        retention_state::reject_pending(&connection, profile)?;
        // A completed mapped admission can require the complete native prefix
        // even before a writer generation is acquired. Supply this caller's
        // actual Root for that read, without merging the later guard budgets.
        let operation = read_operation::Operation::begin_at_root(
            &connection,
            profile,
            &root,
            std::time::Instant::now(),
        )?;
        let result = runtime_admissions::ensure_free(&connection, profile).map_err(|error| {
            if error.0 == "RESOURCE_BUSY" {
                Error("UNFINISHED_ADMISSION")
            } else {
                error
            }
        });
        operation.finish(&connection, result)?;
        file_outputs::ensure_free(&connection, profile)?;
        let operation =
            read_operation::Operation::begin_at_root(&connection, profile, &root, owner_started)?;
        let result = workflows::ensure_free(&connection, profile);
        operation.finish(&connection, result)?;
        let operation =
            read_operation::Operation::begin_at_root(&connection, profile, &root, owner_started)?;
        let result = source_commands::ensure_free(&connection, profile);
        operation.finish(&connection, result)?;
        let current = acquire_generation(&root, &owner, &mut connection, profile)?;
        Ok(Self {
            connection,
            _guard: guard,
            _owner: owner,
            root,
            profile,
            stamp: current,
            owner_started,
        })
    }

    pub fn stamp(&self) -> OwnerStamp {
        self.stamp.clone()
    }

    pub fn settings(&self) -> Result<Value, Error> {
        sqlite::settings(&self.connection)
    }

    pub fn register_definition(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.register_context_record(expected, intent, record, "definition");
        operation.finish(&self.connection, result)
    }

    fn register_context_record(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
        domain: &str,
    ) -> Result<Value, Error> {
        self.register_context_record_with_reply(
            expected,
            intent,
            record,
            domain,
            ContextReply::Registration,
        )
    }

    fn register_context_record_with_reply(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
        domain: &str,
        reply: ContextReply,
    ) -> Result<Value, Error> {
        self.register_context_record_prepared(expected, intent, record, domain, reply, None)
    }

    fn register_prepared_materialization(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        prepared: &assets::PreparedMaterialization<'_, '_>,
    ) -> Result<Value, Error> {
        self.register_context_record_prepared(
            expected,
            intent,
            prepared.record(),
            "materialization",
            ContextReply::Materialization,
            Some(prepared),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn register_context_record_prepared(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
        domain: &str,
        reply: ContextReply,
        prepared: Option<&assets::PreparedMaterialization<'_, '_>>,
    ) -> Result<Value, Error> {
        // Phase 1: domain/input/identity/provenance checks. Source registration
        // verifies retained bytes here; preparation is not compiler authority.
        valid_intent(intent)?;
        self._owner.verify(&self.root)?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if prepared.is_some() && domain != "materialization" {
            return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
        }
        let (operation, fact_kind) = match domain {
            "definition" => {
                definition::validate(record, self.profile.limits)?;
                declared_expansions::require_definition(&self.connection, self.profile, record)?;
                // All ordinary registration/replay variants share this admission
                // before write admission, not only SOURCE construction.
                partition_domains::time_window::check_definition(
                    &self.connection,
                    self.profile,
                    &record["payload"],
                )?;
                ("register_definition", "DEFINITION_REGISTERED")
            }
            "environment" => {
                flow_model::environment::validate(record, self.profile.limits)?;
                constructions::require_layout_environment(&self.connection, self.profile, record)?;
                if record["payload"]["platform_profile_id"] != self.profile.profile_id {
                    return Err(Error("PROFILE_CONFLICT"));
                }
                ("register_environment", "ENVIRONMENT_REGISTERED")
            }
            "source_snapshot" => {
                flow_model::source::validate_snapshot(record, self.profile.limits)?;
                self.validate_source_snapshot_bytes(record)?;
                ("register_source_snapshot", "SOURCE_SNAPSHOT_REGISTERED")
            }
            "source_map" => {
                self.validate_source_map_bindings(record)?;
                ("register_source_map", "SOURCE_MAP_REGISTERED")
            }
            "policy" => {
                if record["payload"]["kind"] == flow_model::publication_policy::KIND {
                    let declaration =
                        flow_model::publication_policy::parse_record(record, self.profile.limits)?;
                    read_operation::bind_root(&self.connection, self.profile, &self.root)?;
                    publication::validate_policy_references(
                        &self.connection,
                        self.profile,
                        &self.stamp,
                        publication::cut(&self.connection)?,
                        &declaration,
                    )?;
                    (
                        "register_publication_policy",
                        "PUBLICATION_POLICY_REGISTERED",
                    )
                } else if record["payload"]["kind"] == flow_model::capture_policy::KIND {
                    flow_model::capture_policy::validate(record, self.profile)?;
                    (
                        "register_source_capture_policy",
                        "SOURCE_CAPTURE_POLICY_REGISTERED",
                    )
                } else {
                    flow_model::execution_policy::validate(record, self.profile)?;
                    (
                        "register_task_execution_policy",
                        "TASK_EXECUTION_POLICY_REGISTERED",
                    )
                }
            }
            domain if flow_model::asset::DOMAINS.contains(&domain) => {
                let parsed = flow_model::asset::parse_record(record, self.profile.limits)?;
                let cut = state(&self.connection)?["last_sequence"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(Error("CORRUPT_STORE"))?;
                read_operation::bind_root(&self.connection, self.profile, &self.root)?;
                if let Some(prepared) = prepared {
                    prepared.validate_closure(
                        &self.connection,
                        self.profile,
                        &self.stamp,
                        cut,
                        &parsed,
                    )?;
                } else {
                    assets::validate_closure(
                        &self.connection,
                        self.profile,
                        &self.stamp,
                        cut,
                        &parsed,
                    )?;
                }
                let id = record["record_id"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?;
                let exists: bool = self
                    .connection
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                        [id],
                        |row| row.get(0),
                    )
                    .map_err(db_error)?;
                if exists {
                    context_records::read(
                        &self.connection,
                        self.profile,
                        &self.stamp,
                        cut,
                        id,
                        context_records::Kind::Asset(assets::domain(id)?),
                    )?;
                }
                ("register_asset_record", "ASSET_RECORD_REGISTERED")
            }
            "contract" => {
                checks::validate_contract(&self.connection, self.profile, record)?;
                (
                    "register_native_check_contract",
                    "NATIVE_CHECK_CONTRACT_REGISTERED",
                )
            }
            "check" => {
                let cut = state(&self.connection)?["last_sequence"]
                    .as_str()
                    .and_then(|text| text.parse::<i64>().ok())
                    .ok_or(Error("CORRUPT_STORE"))?;
                checks::validate_evidence(
                    &self.connection,
                    self.profile,
                    &self.stamp,
                    cut,
                    record,
                )?;
                (
                    "register_native_check_evidence",
                    "NATIVE_CHECK_EVIDENCE_REGISTERED",
                )
            }
            _ => return Err(Error("UNSUPPORTED_RECORD")),
        };
        let id = record["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        if identity::content_id(domain, &record["payload"], self.profile.limits)? != id {
            return Err(Error("IDENTITY_MISMATCH"));
        }
        if domain == "environment" {
            self.validate_existing_environment(id)?;
        }
        if domain == "contract" || domain == "check" {
            let exists: bool = self
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                    [id],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            if exists {
                let cut = state(&self.connection)?["last_sequence"]
                    .as_str()
                    .and_then(|text| text.parse::<i64>().ok())
                    .ok_or(Error("CORRUPT_STORE"))?;
                context_records::read(
                    &self.connection,
                    self.profile,
                    &self.stamp,
                    cut,
                    id,
                    if domain == "contract" {
                        context_records::Kind::CheckContract
                    } else {
                        context_records::Kind::CheckEvidence
                    },
                )?;
            }
        }
        if domain == "source_snapshot" {
            self.validate_existing_source(id, context_records::Kind::SourceSnapshot)?;
        }
        if domain == "source_map" {
            self.validate_existing_source(id, context_records::Kind::SourceMap)?;
        }
        if domain == "policy" {
            self.validate_existing_policy(
                id,
                if record["payload"]["kind"] == flow_model::publication_policy::KIND {
                    context_records::Kind::PublicationPolicy
                } else if record["payload"]["kind"] == flow_model::capture_policy::KIND {
                    context_records::Kind::CapturePolicy
                } else {
                    context_records::Kind::ExecutionPolicy
                },
            )?;
        }
        let request = context_request_digest(operation, id, self.profile)?;
        // Phase 2: write admission can checkpoint; then recheck the owner and
        // replay or prepare the complete bounded reply/counter mutation in SQL.
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if let Some(result) = lookup(&tx, intent, &request, self.profile)? {
            if result["record_id"] != id {
                return Err(Error("CORRUPT_STORE"));
            }
            // Receipt replay cannot acknowledge a reference whose immutable
            // payload has disappeared or changed since the original commit.
            let expected_bytes = canonical(&record["payload"], self.profile)?;
            let complete: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1 AND domain=?2 AND format_major=1 AND canonical_body=?3 AND body_digest=?4)",
                params![id,domain,expected_bytes,identity::blob_digest(&expected_bytes)],|row|row.get(0)).map_err(db_error)?;
            if !complete {
                return Err(Error("CORRUPT_STORE"));
            }
            if let Some(data) = native_context_reply(domain, record, &result, reply) {
                read_operation::response(self.profile, &data)?;
            }
            return Ok(result);
        }
        let prior: i64 = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let result = object!({"intent_id":intent,"record_id":id,"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        if let Some(data) = native_context_reply(domain, record, &result, reply) {
            read_operation::response(self.profile, &data)?;
        }
        let mut next_state = state(&tx)?;
        next_state["last_sequence"] = next.to_string().into();
        let previous_count = next_state["record_count"]
            .as_str()
            .and_then(|text| text.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        next_state["record_count"] = previous_count
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        let mut batch_bytes = 0_usize;
        for body in [record, &record["payload"], &result, &result, &next_state] {
            batch_bytes = batch_bytes
                .checked_add(canonical(body, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if batch_bytes > self.profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        // Phase 3: record plus fact/receipt/projections commit atomically. A late
        // failure rolls back metadata, not a previously installed source blob.
        let inserted = insert_record(&tx, id, domain, &record["payload"], next, self.profile)?;
        if !inserted {
            next_state["record_count"] = previous_count.to_string().into();
        }
        fact(&tx, next, &self.stamp, id, fact_kind, &result, self.profile)?;
        receipt(
            &tx,
            Intent {
                id: intent,
                operation,
                request_digest: &request,
            },
            &self.stamp.incarnation,
            next,
            &result,
            self.profile,
        )?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1,record_count=record_count+?2 WHERE singleton=1",
            params![next,if inserted {1_i64} else {0}],
        )
        .map_err(db_error)?;
        projection(&tx, id, next, record, self.profile)?;
        projection(&tx, "workspace", next, &next_state, self.profile)?;
        read_operation::commit_handoff(&tx)?;
        tx.commit().map_err(db_error)?;
        // Phase 4: path validation is after commit; a returned error here leaves
        // the durable intent authoritative and does not authorize reexecution.
        self.root.validate_database_files()?;
        Ok(result)
    }
}

/// Borrowed authenticated context reader. It neither opens a connection nor
/// owns a scheduler/writer; public callers supply their complete operation.
struct ContextInspection<'a> {
    connection: &'a Connection,
    _root: &'a Root,
    profile: &'a OperationalProfile,
    cut: i64,
    header: &'a Value,
}

pub struct Snapshot<'a> {
    task_logs: Result<task_logs::Inventory, Error>,
    connection: Connection,
    _guard: ContentGuard,
    _root: Root,
    profile: &'a OperationalProfile,
    cut: i64,
    header: Value,
    restored: bool,
    opened_at: std::time::Instant,
}
impl<'a> Snapshot<'a> {
    /// Root is IO context for cold dependency proofs, never proof by itself.
    fn read_operation(&self) -> Result<read_operation::Operation, Error> {
        self._guard.verify(&self._root)?;
        let operation =
            read_operation::Operation::begin(&self.connection, self.profile, self.opened_at)?;
        if operation.created_profile().is_some() {
            // The already-held header and private historical-opening envelopes
            // remain live during every later observation phase of this operation.
            read_operation::native_owned_memory(
                &self.connection,
                self._root
                    .copied_memory()
                    .checked_add(65536)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        read_operation::bind_root(&self.connection, self.profile, &self._root)?;
        Ok(operation)
    }
    pub fn open(path: &Path, profile: &'a OperationalProfile) -> Result<Self, Error> {
        admit(profile)?;
        let root = Root::open(path, false)?;
        Self::open_root(root, profile)
    }

    fn open_root(root: Root, profile: &'a OperationalProfile) -> Result<Self, Error> {
        let opened_at = std::time::Instant::now();
        root.filesystem(0)?;
        if restore::is_restored(&root)? {
            return restore::open(root, profile, opened_at);
        }
        root.reject_historical_layout()?;
        let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut connection = sqlite::connect(&root.sqlite_path()?, profile, false, false)?;
        sqlite::validate_schema(&connection)?;
        let tx = connection.transaction().map_err(db_error)?;
        check_header(&tx, &header, profile)?;
        let cut = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        let task_logs = task_logs::inventory(&root, profile);
        Ok(Self {
            task_logs,
            connection,
            _guard: guard,
            _root: root,
            profile,
            cut,
            header,
            restored: false,
            opened_at,
        })
    }

    pub fn summary(&self) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.summary_fields().and_then(|mut data| {
            data["engine"] = sqlite::preflight_connection(&self.connection)?.as_json();
            if let Some(restoration) = restore::identity(&self._root, self.profile)? {
                data["restoration"] = restoration;
                data["identity_scope"] = "HISTORICAL_SOURCE_WITH_SEPARATE_INACTIVE_RESTORE".into();
            }
            read_operation::response(self.profile, &data)?;
            Ok(data)
        });
        operation.finish(&self.connection, result)
    }

    /// Authenticate cut-pinned fields without constructing a public engine
    /// report. Callers retain their own operation and response boundaries.
    fn summary_fields(&self) -> Result<Value, Error> {
        self.context_inspection().summary_fields()
    }

    fn context_inspection(&self) -> ContextInspection<'_> {
        ContextInspection {
            connection: &self.connection,
            _root: &self._root,
            profile: self.profile,
            cut: self.cut,
            header: &self.header,
        }
    }
}

impl ContextInspection<'_> {
    fn summary_fields(&self) -> Result<Value, Error> {
        let length: i64 = self.connection.query_row("SELECT length(body) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from<=?1 AND (valid_to IS NULL OR ?1<valid_to) ORDER BY valid_from DESC LIMIT 1",[self.cut],|row|row.get(0)).map_err(db_error)?;
        if length < 0 || length as u64 > self.profile.limits.bytes as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let (bytes,digest): (Vec<u8>,String) = self.connection.query_row("SELECT body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from<=?1 AND (valid_to IS NULL OR ?1<valid_to) ORDER BY valid_from DESC LIMIT 1",[self.cut],|row|Ok((row.get(0)?,row.get(1)?))).map_err(db_error)?;
        if identity::blob_digest(&bytes) != digest {
            return Err(Error("CORRUPT_STORE"));
        }
        let mut data = json::parse(&bytes, self.profile.limits)?;
        exact_fields(
            data.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &[
                "workspace_id",
                "incarnation",
                "generation",
                "head_acceptance",
                "last_sequence",
                "profile_id",
                "record_count",
                "accepted_event_count",
                "candidate_output_count",
            ],
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        for field in ["workspace_id", "incarnation", "profile_id"] {
            if data[field] != self.header[field] {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let positive_counter = |value: &Value| -> Result<i64, Error> {
            let text = value.as_str().ok_or(Error("CORRUPT_STORE"))?;
            if text.starts_with('0') || !text.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error("CORRUPT_STORE"));
            }
            text.parse::<i64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or(Error("CORRUPT_STORE"))
        };
        if positive_counter(&data["last_sequence"])? != self.cut {
            return Err(Error("CORRUPT_STORE"));
        }
        let fact_generation: i64 = self
            .connection
            .query_row(
                "SELECT owner_generation FROM facts WHERE sequence=?1",
                [self.cut],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if positive_counter(&data["generation"])? != fact_generation {
            return Err(Error("CORRUPT_STORE"));
        }
        if positive_counter(&data["record_count"])? < 4
            || positive_counter(&data["accepted_event_count"])? < 1
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if data["candidate_output_count"] != "0" {
            positive_counter(&data["candidate_output_count"])?;
        }
        let head: String = self.connection.query_row("SELECT event_id FROM accepted_events WHERE committed_sequence<=?1 ORDER BY committed_sequence DESC LIMIT 1",[self.cut],|row|row.get(0)).map_err(db_error)?;
        if data["head_acceptance"] != head {
            return Err(Error("CORRUPT_STORE"));
        }
        data["selected_store"] = "SQLITE_WAL".into();
        data["genesis_policy_id"] = self.connection.query_row("SELECT c.policy_id FROM accepted_events a JOIN candidates c ON a.candidate_id=c.candidate_id WHERE a.reason='GENESIS' AND a.committed_sequence<=?1",[self.cut],|row|row.get::<_,String>(0)).map_err(db_error)?.into();
        data["read_cut"] = self.cut.to_string().into();
        Ok(data)
    }
}

pub fn inspect(path: &Path, profile: &OperationalProfile) -> Result<Value, Error> {
    Snapshot::open(path, profile)?.summary()
}
