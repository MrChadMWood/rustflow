//! Finite read-only source mechanics. These do not publish observations.
//!
//! File framing, completion authentication and semantic receipt publication are
//! deliberately separate from a successful immutable-byte capture.
pub mod files;
