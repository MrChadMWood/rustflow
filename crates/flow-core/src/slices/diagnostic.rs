//! Partition diagnostics: stable codes plus a message for people.

use std::fmt;

/// A stable diagnostic code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Code {
    /// A domain definition is malformed (grain options, keys, dimensions).
    DomainInvalid,
    /// A domain name is not registered.
    DomainUnknown,
    /// A registered domain's definition differs from the one a plan names.
    DomainConflict,
    /// A key is not a key of its domain (charset, shape, a skipped day).
    KeyInvalid,
    /// A key or window lies past the pinned offset table; never guessed.
    Horizon,
    /// A mapping cannot be evaluated; never an empty result.
    MappingUnresolved,
    /// A mapping does not fit the two domains (e.g. identity across key spaces).
    MappingIncompatible,
    /// An upstream dimension has no downstream source and no explicit `all`.
    BroadcastRequired,
    /// A cycle through assets with no edge lying wholly before its downstream.
    Cycle,
    /// One asset bound to two domains or extents.
    AssetPartitionConflict,
    /// More slices than [`super::PORT_SLICES`] on one port.
    SelectionTooLarge,
    /// A partitioned port needs a selection the run does not make.
    SelectionRequired,
    /// `context.partitions` is malformed.
    SelectionInvalid,
    /// A range over keys with no order, or with its ends reversed.
    RangeUnordered,
    /// A selection the library refuses to enumerate (e.g. `all` over multi).
    SelectionUnbounded,
}

impl Code {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DomainInvalid => "PARTITION_DOMAIN_INVALID",
            Self::DomainUnknown => "PARTITION_DOMAIN_UNKNOWN",
            Self::DomainConflict => "PARTITION_DOMAIN_CONFLICT",
            Self::KeyInvalid => "PARTITION_KEY_INVALID",
            Self::Horizon => "PARTITION_HORIZON",
            Self::MappingUnresolved => "PARTITION_MAPPING_UNRESOLVED",
            Self::MappingIncompatible => "PARTITION_MAPPING_INCOMPATIBLE",
            Self::BroadcastRequired => "PARTITION_BROADCAST_REQUIRED",
            Self::Cycle => "PARTITION_CYCLE",
            Self::AssetPartitionConflict => "ASSET_PARTITION_CONFLICT",
            Self::SelectionTooLarge => "PARTITION_SELECTION_TOO_LARGE",
            Self::SelectionRequired => "PARTITION_SELECTION_REQUIRED",
            Self::SelectionInvalid => "PARTITION_SELECTION_INVALID",
            Self::RangeUnordered => "PARTITION_RANGE_UNORDERED",
            Self::SelectionUnbounded => "PARTITION_SELECTION_UNBOUNDED",
        }
    }
}

/// A plan or evaluation diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: Code,
    pub message: String,
}

impl Diagnostic {
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.message)
    }
}

/// A library error: a diagnostic, or a failure of the caller's membership
/// source (for example a store read), passed through unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Diagnostic(Diagnostic),
    Membership(String),
}

impl Error {
    /// The diagnostic code, when this is a diagnostic.
    pub fn code(&self) -> Option<Code> {
        match self {
            Self::Diagnostic(diagnostic) => Some(diagnostic.code),
            Self::Membership(_) => None,
        }
    }
}

impl From<Diagnostic> for Error {
    fn from(diagnostic: Diagnostic) -> Self {
        Self::Diagnostic(diagnostic)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Diagnostic(diagnostic) => diagnostic.fmt(f),
            Self::Membership(message) => write!(f, "partition membership: {message}"),
        }
    }
}

pub(crate) fn fail<T>(code: Code, message: impl Into<String>) -> Result<T, Error> {
    Err(Diagnostic::new(code, message).into())
}
