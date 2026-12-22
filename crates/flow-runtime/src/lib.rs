//! Runtime mechanics, separate from semantic decisions and metadata authority.
#![forbid(unsafe_code)]
#[cfg(target_os = "linux")]
pub mod backfill_target;
#[cfg(target_os = "linux")]
mod candidate_slot;
#[cfg(target_os = "linux")]
pub mod capture_inbox;
#[cfg(target_os = "linux")]
pub mod combined_consumption;
pub mod destination_inbox;
pub mod driver_authority;
#[cfg(unix)]
pub mod exec;
/// The artifact stores of [`exec`], for embedders that configure a worker.
pub use flow_artifacts;
pub mod gated_once_worker;
#[cfg(unix)]
pub mod ipc;
pub mod metrics;
pub mod native_worker;
#[cfg(target_os = "linux")]
pub mod observation;
pub mod operator_recovery;
#[cfg(target_os = "linux")]
pub mod orders_snapshot;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub mod orders_target;
#[cfg(target_os = "linux")]
pub mod output;
pub mod partitioned_once;
pub mod protected_consumption;
#[cfg(target_os = "linux")]
mod provider_ipc;
#[cfg(target_os = "linux")]
pub mod provider_read;
pub mod provider_registry;
#[cfg(target_os = "linux")]
pub mod provider_upload;
#[cfg(target_os = "linux")]
pub mod python;
#[cfg(target_os = "linux")]
pub mod python_builder;
pub mod python_environment;
mod python_location;
#[cfg(target_os = "linux")]
pub mod python_worker;
pub mod replacement_worker;
#[cfg(target_os = "linux")]
pub mod s3_client;
pub mod saved_plan;
pub mod sdk_bundle;
pub mod secrets;
pub mod source;
mod source_handle;
#[cfg(target_os = "linux")]
pub mod supervisor;
#[cfg(target_os = "linux")]
pub mod task_worker;
