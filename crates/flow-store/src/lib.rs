//! One fenced metadata writer and passive read handles. No worker execution.
#![forbid(unsafe_code)]

mod ddl;
pub mod expansion_spool;
#[cfg(target_os = "linux")]
mod owner;
#[cfg(target_os = "linux")]
mod path;
#[cfg(target_os = "linux")]
pub mod protected_publication;
pub mod publication_map;
pub mod sqlite;
pub mod storage_format;
#[cfg(all(test, target_os = "linux"))]
mod test_scratch;
#[cfg(target_os = "linux")]
mod workspace;
#[cfg(target_os = "linux")]
pub use workspace::{
    ArchiveWorkflow, ArchivePayloadReader,
    AdmissionSpec, AdmittedTask, ArtifactStage, AssetDeclarationProposal, BlobDeletion, DeletionPreview, RetentionPinAction, RetentionPinPreview, RetentionRoot, CommittedPermit,
    CompileAuthorization, CompileInputs, ControllerAttestedCompletedTaskLogs,
    ControllerAttestedDriverReport, ControllerAttestedTaskLogs, DriverExecutionLease,
    ExpansionChildRequest, ExpansionFamilyStep, FileOutputIntent, Initializer, InstalledBlob,
    IndexedContext, InvocationDeadline, KeyedExpansionRequest, LaunchIntent, OwnerStamp, PreparedKeyedDiscovery,
    PreparedKeyedExpansion, PreparedKeyedExpansions, PreparedSourceCapture,
    PreparedStageQuarantine, PreparedWorkflowKeyedExpansion, PreparedWorkflowKeyedExpansions,
    PublicationLookup, PublicationPage, RetainedStageQuarantine, RetainedTaskStage, Snapshot,
    Store, TaskExecutionPermit, VirtualAliasProposal, WorkflowInitialView, WorkflowProgressView,
    initialize, inspect, prepare_stage_quarantine, source_capture_budget,
    backup, restore,
    observation_intent, observation_physical_key,
};
