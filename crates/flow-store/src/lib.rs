//! Native task coordination and candidate workspace storage. No worker execution.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod advisory_lock;
pub mod artifact_verification;
#[cfg(target_os = "linux")]
mod capture_prefix;
mod ddl;
mod deadline_clock;
pub mod destination_inbox;
pub mod expansion_spool;
#[cfg(target_os = "linux")]
pub mod native_artifacts;
pub mod native_history;
pub mod native_task;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub mod ordinary_output_stage;
#[cfg(target_os = "linux")]
mod owner;
#[cfg(target_os = "linux")]
mod path;
#[cfg(target_os = "linux")]
pub mod protected_publication;
pub mod publication_map;
#[doc(hidden)]
pub mod schedule_wake;
pub mod sqlite;
#[cfg(target_os = "linux")]
mod storage_capability;
pub mod storage_format;
#[cfg(all(test, target_os = "linux"))]
mod test_profiles;
#[cfg(all(test, target_os = "linux"))]
mod test_scratch;
pub mod v2;
pub mod worker_checkpoint;
#[cfg(target_os = "linux")]
mod workspace;
#[cfg(all(target_os = "linux", feature = "invocation-clock-fixture"))]
pub use workspace::invocation_clock_fixture;
#[cfg(target_os = "linux")]
pub use workspace::{
    AdmissionSpec, AdmittedTask, ArchivePayloadReader, ArchiveWorkflow, ArtifactStage,
    AssetDeclarationProposal, BlobDeletion, CommittedPermit, CompileAuthorization, CompileInputs,
    ConstructedNamedConsumer, ConstructedNamedPlan, ControllerAttestedCompletedTaskLogs,
    ControllerAttestedDriverReport, ControllerAttestedTaskLogs, DeletionPreview,
    DriverExecutionLease, ExpansionChildRequest, ExpansionFamilyStep, FileOutputIntent,
    IndexedContext, IndexedTurnInput, Initializer, InstalledBlob, InvocationDeadline,
    KeyedExpansionRequest, LaunchIntent, MappedConditionQuery, MappedHistoryCut, MappedPairQuery,
    ObservationOutcomeInput, OwnerStamp, PreparedKeyedDiscovery, PreparedKeyedExpansion,
    PreparedKeyedExpansions, PreparedSourceCapture, PreparedStageQuarantine,
    PreparedWorkflowKeyedExpansion, PreparedWorkflowKeyedExpansions, PublicationLookup,
    PublicationPage, RegisteredPortOrigin, RetainedMappedPair, RetainedStageQuarantine,
    RetainedTaskStage, RetentionPinAction, RetentionPinPreview, RetentionRoot, Snapshot, Store,
    TaskExecutionPermit, VirtualAliasProposal, WorkflowInitialView, WorkflowProgressView, backup,
    initialize, inspect, observation_intent, observation_physical_key, prepare_stage_quarantine,
    restore, source_capture_budget,
};
