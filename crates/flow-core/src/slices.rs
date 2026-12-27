//! Partition slices (R32-M4-01, PT-02): domains, canonical keys, time
//! windows, run selections, port mappings and the partition cycle check.
//!
//! Pure: no clock, no store, no ambient timezone. Time domains read a pinned
//! offset table through [`crate::tick::Offsets`] (compiled from
//! `flow_model::calendar::PinnedCalendar`), and dynamic membership is an
//! input ([`Membership`]) answered by the caller at a pinned revision.
//!
//! - A *domain* is a key space: [`TimeDomain`] (hour, day, week, month),
//!   static, dynamic, or multi (dimensions of the other kinds).
//! - A *slice* is `(asset, key)`; its state against an asset's [`Extent`]
//!   and the pinned membership is a [`SliceState`].
//! - A *selection* names a run's keys per domain ([`Selections`]).
//! - A *mapping* turns a port's downstream keys into upstream slices
//!   ([`Mapping`], [`map_slices`]).
//!
//! Every iteration is driven by a selection, a mapping of given keys, or a
//! bounded page; nothing enumerates a multi product or an unbounded range.

pub mod cycle;
pub mod diagnostic;
pub mod domain;
pub mod key;
pub mod mapping;
pub mod selection;
pub mod time;

pub use cycle::{AssetEdge, check_cycles};
pub use diagnostic::{Code, Diagnostic, Error};
pub use domain::{
    Binding, Domain, Domains, Extent, Members, Membership, MultiDomain, Pinned, Slice, SliceState,
    StaticDomain, check_bindings,
};
pub use mapping::{
    DimensionSource, Mapping, StaticRelation, infer, lies_before, map_slices, validate,
};
pub use selection::{Page, Selection, Selections, page};
pub use time::{Grain, TimeDomain, TimeSpec, WeekStart, Window};

/// The most slices one invocation's port may require (`Limits::port_slices`
/// in the design); more is `PARTITION_SELECTION_TOO_LARGE`.
pub const PORT_SLICES: usize = 4096;
