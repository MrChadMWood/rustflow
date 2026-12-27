//! Pure semantic operations; no clock, filesystem, process or writer authority.
#![forbid(unsafe_code)]
pub mod authoring_diagnostic;
pub mod binding;
pub mod blueprint;
pub mod capture_order;
pub mod check;
pub mod config;
pub mod contract_report;
pub mod control;
pub mod cycle_diagnostic;
pub mod expansion;
pub mod normalize;
pub mod observation;
pub mod ordinary_named;
pub mod output_schema_check;
pub mod partition;
pub mod reuse;
pub mod schedule;
pub mod slices;
pub mod task_config;
pub mod tick;
pub mod worker_policy;
