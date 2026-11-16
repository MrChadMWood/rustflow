//! One shared portable predicate for the existing native frontier.
//!
//! The implementation lives with its model types so the legacy model frontier
//! can use it without a model-to-core dependency or a second predicate engine.
//! Core/runtime admission must still enforce the separate safety/data/resource
//! guards; a satisfied predicate is never dispatch authority.
pub use flow_model::control::{ControlDecision, evaluate, evaluate_with_meter};
