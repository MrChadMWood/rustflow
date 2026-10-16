//! One fenced metadata writer and passive read handles. No worker execution.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod owner;
#[cfg(target_os = "linux")]
mod path;
pub mod sqlite;
#[cfg(target_os = "linux")]
mod workspace;
#[cfg(target_os = "linux")]
pub use workspace::{Initializer, OwnerStamp, Snapshot, Store, initialize, inspect};
