//! Finite read-only source mechanics. These do not publish observations.
//!
//! File framing, completion authentication and semantic receipt publication are
//! deliberately separate from a successful immutable-byte capture.
mod files;
pub mod indexed;
#[cfg(feature = "operator-observation-reader")]
pub mod operator;
mod replay;
pub mod sealed_s3;
pub use replay::{discover, register, replay};
