//! Runtime mechanics, separate from semantic decisions and metadata authority.
#![forbid(unsafe_code)]
#[cfg(unix)]
pub mod ipc;
