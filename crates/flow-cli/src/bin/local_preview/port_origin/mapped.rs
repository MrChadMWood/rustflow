//! Owner-provisioned SQLite window and partition registry routes.
use super::Plan;

#[path = "mapped_operator.rs"]
pub(crate) mod operator;
#[path = "ordinary_window.rs"]
pub(in crate::runner) mod ordinary_window;
