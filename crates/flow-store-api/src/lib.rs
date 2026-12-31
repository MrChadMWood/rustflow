//! The store contract of the single execution path: row types, the
//! transactional row interface, and the schema both SQL backends render.
//!
//! `flow-engine` decides; implementations of [`Store`]/[`Tx`] only lock, load
//! and write. `ARCHITECTURE.md` beside this crate states the contract a
//! backend must meet, including the canonical lock order.

pub mod automation;
pub mod consumers;
pub mod history;
pub mod limits;
pub mod lineage;
pub mod lineage_import;
pub mod memory;
pub mod orders;
pub mod partitions;
pub mod read;
pub mod retention;
pub mod rows;
pub mod run_list;
pub mod schema;
pub mod sources;
pub mod testkit;
mod tx;
pub mod values;

pub use rows::*;
pub use tx::*;
