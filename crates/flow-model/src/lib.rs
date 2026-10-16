//! Pure, bounded interchange and identity primitives. No execution authority.
#![forbid(unsafe_code)]

pub mod command;
pub mod definition;
pub mod identity;
pub mod json;
pub mod profile;
pub mod value;
pub mod worker;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error(pub &'static str);

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for Error {}

/// Explicit caller-supplied bounds; no zero or omitted field means unlimited.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub bytes: usize,
    pub depth: usize,
    pub nodes: usize,
    pub integer_digits: usize,
}

impl Limits {
    pub fn validate(self) -> Result<Self, Error> {
        if self.bytes == 0 || self.depth == 0 || self.nodes == 0 || self.integer_digits == 0 {
            return Err(Error("INVALID_LIMITS"));
        }
        // A recursive visitor cannot promise arbitrary caller-selected stack use.
        if self.depth > 64 {
            return Err(Error("UNSUPPORTED_DEPTH"));
        }
        Ok(self)
    }
}
