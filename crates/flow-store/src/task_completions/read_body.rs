//! Same-call completion prefix DATA, not native authority or an owned receipt.
//! Structural parse, root closure and canonical screening retain separate gates.
use super::*;
use json_read::JsonRead;
use std::borrow::Cow;

const CORRUPT: Error = Error("CORRUPT_STORE");
const ALL_FIELDS: usize = FIELDS.len() + 2;

fn names() -> [&'static str; ALL_FIELDS] {
    std::array::from_fn(|index| {
        if index < FIELDS.len() {
            FIELDS[index]
        } else if index == FIELDS.len() {
            "producer_owner_generation"
        } else {
            "recovery"
        }
    })
}

pub(super) struct StructuralRoot<'a> {
    bytes: &'a [u8],
    limits: flow_model::Limits,
    stats: json::StructuralStats,
    count: Option<usize>,
    present: [bool; ALL_FIELDS],
}

impl<'a> StructuralRoot<'a> {
    pub(super) fn inspect(bytes: &'a [u8], limits: flow_model::Limits) -> Result<Self, Error> {
        let (stats, count, present) =
            json::inspect_root_members(bytes, limits, names()).map_err(|_| CORRUPT)?;
        Ok(Self {
            bytes,
            limits,
            stats,
            count,
            present,
        })
    }

    pub(super) fn close(self) -> Result<ClosedRoot<'a>, Error> {
        // get("recovery") meant presence, INCLUDING null, in the old tree.
        let recovery = self.present[FIELDS.len() + 1];
        let expected = FIELDS.len() + if recovery { 2 } else { 0 };
        if self.count != Some(expected)
            || self.present[..FIELDS.len()].iter().any(|present| !present)
            || (recovery && !self.present[FIELDS.len()])
        {
            return Err(CORRUPT);
        }
        Ok(ClosedRoot {
            bytes: self.bytes,
            limits: self.limits,
            stats: self.stats,
        })
    }
}

pub(super) struct ClosedRoot<'a> {
    bytes: &'a [u8],
    limits: flow_model::Limits,
    stats: json::StructuralStats,
}

impl<'a> ClosedRoot<'a> {
    pub(super) fn canonical(self) -> Result<RootCandidate<'a>, Error> {
        // After successful structural admission at these SAME limits, the old
        // encoder cannot fail: nodes/depth and structural integers already fit,
        // and canonical escapes/punctuation cannot exceed their input encoding.
        // Remaining rejection is the old byte inequality, hence Corrupt. Keep
        // this after closure; do not mint Canonical views from syntax alone.
        #[cfg(test)]
        let measurement = runtime_admissions::scan_controls::begin(1, self.bytes.len());
        let selected = json::CanonicalSlice::object_members(self.bytes, self.limits, names());
        #[cfg(test)]
        runtime_admissions::scan_controls::end(measurement);
        let (root, _, fields) = selected.map_err(|_| CORRUPT)?;
        Ok(RootCandidate {
            root,
            limits: self.limits,
            fields,
            stats: self.stats,
        })
    }
}

pub(super) struct RootCandidate<'a> {
    // A checked SOURCE-canonical view for portable Model consumers. This is DATA
    // only, constructed at the existing canonical gate, not native authority or
    // permission to move CURRENT semantic/encoding limits earlier.
    root: json::CanonicalSlice<'a>,
    limits: flow_model::Limits,
    fields: [Option<json::FieldRead<'a>>; ALL_FIELDS],
    stats: json::StructuralStats,
}

/// Immutable completion DATA after the reader's native checks. This owner does
/// not grant freshness or producer authority. History still checks its origin,
/// current native sequences and cuts before lending it to another consumer.
#[derive(Clone)]
pub(in crate::workspace) struct CompletionData(std::sync::Arc<CompletionBacking>);

struct CompletionBacking {
    bytes: std::sync::Arc<Vec<u8>>,
    limits: flow_model::Limits,
    stats: json::StructuralStats,
    sequence: i64,
    owned: std::sync::OnceLock<read_operation::ReadValue>,
}

#[cfg(test)]
thread_local! {
    static COMPLETION_DATA_PROBE: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
pub(super) fn take_completion_data_probe() -> (usize, usize) {
    COMPLETION_DATA_PROBE.with(std::cell::Cell::take)
}

impl std::fmt::Debug for CompletionData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompletionData").finish_non_exhaustive()
    }
}

impl CompletionData {
    pub(in crate::workspace) fn field_read(&self) -> Result<json::FieldRead<'_>, Error> {
        json::CanonicalSlice::new(&self.0.bytes, self.0.limits).map(json::FieldRead::Canonical)
    }

    pub(in crate::workspace) fn encoded_bytes(&self) -> usize {
        self.0.bytes.len()
    }
    pub(in crate::workspace) fn sequence(&self) -> i64 {
        self.0.sequence
    }

    #[cfg(test)]
    pub(in crate::workspace) fn view(&self) -> JsonRead<'_> {
        JsonRead::Canonical {
            raw: &self.0.bytes,
            limits: self.0.limits,
        }
    }

    /// Reserve raw backing, shells, and one eventual compatibility tree/parser
    /// component. The structural summary was computed on these exact bytes at
    /// the original parse gate; no owned-tree capacity walk is executed here.
    pub(in crate::workspace) fn retained_bytes(&self) -> Result<usize, Error> {
        let stats = self.0.stats;
        stats
            .nodes()
            .checked_mul(4 * std::mem::size_of::<Value>())
            .and_then(|n| {
                n.checked_add(
                    stats
                        .objects()
                        .checked_add(stats.object_entries())?
                        .checked_mul(16 * std::mem::size_of::<(String, Value, usize)>())?,
                )
            })
            .and_then(|n| n.checked_add(self.0.bytes.len().checked_mul(4)?))
            .and_then(|n| n.checked_add(self.0.bytes.capacity()))
            .and_then(|n| n.checked_add(std::mem::size_of::<CompletionBacking>()))
            .and_then(|n| {
                n.checked_add(std::mem::size_of::<Vec<u8>>() + 4 * std::mem::size_of::<usize>())
            })
            .ok_or(Error("RESOURCE_LIMIT"))
    }

    /// Explicit owned/Value API boundary, never an infallible lazy Deref. The
    /// history retention gate admits the complete compatibility component first.
    pub(in crate::workspace) fn value(&self, c: &Connection) -> Result<&Value, Error> {
        if self.0.owned.get().is_none() {
            read_operation::step(c, 0)?;
            let value = json::parse(&self.0.bytes, self.0.limits).map_err(|_| CORRUPT)?;
            read_operation::step(c, 0)?;
            let _ = self.0.owned.set(read_operation::ReadValue::with_size_bound(
                value,
                self.0.bytes.len(),
            ));
            #[cfg(test)]
            COMPLETION_DATA_PROBE.with(|probe| {
                let (raw, hydrated) = probe.get();
                probe.set((raw, hydrated + 1));
            });
        }
        self.0.owned.get().map(|value| &**value).ok_or(CORRUPT)
    }

    pub(in crate::workspace) fn shared_read_value(
        &self,
        c: &Connection,
    ) -> Result<read_operation::ReadValue, Error> {
        self.value(c)?;
        self.0.owned.get().cloned().ok_or(CORRUPT)
    }

    #[cfg(test)]
    pub(in crate::workspace) fn backing_identity(&self) -> usize {
        std::sync::Arc::as_ptr(&self.0) as usize
    }

    #[cfg(test)]
    pub(in crate::workspace) fn is_hydrated(&self) -> bool {
        self.0.owned.get().is_some()
    }
}

impl<'a> RootCandidate<'a> {
    pub(super) fn retain_backing(
        &self,
        c: &Connection,
        bytes: std::sync::Arc<Vec<u8>>,
    ) -> Result<CompletionData, Error> {
        // Reject even an equal but unrelated backing. These live immutable
        // owners must be the exact bytes inspected by this RootCandidate.
        if self.root.bytes().as_ptr() != bytes.as_ptr() || self.root.bytes().len() != bytes.len() {
            return Err(CORRUPT);
        }
        let sequence = self
            .field("committed_sequence")
            .ok_or(CORRUPT)?
            .text(CORRUPT)?
            .parse::<i64>()
            .map_err(|_| CORRUPT)?;
        // Fixed typed-metadata handoff work replaces the removed proportional
        // owned-tree capacity walk. Do not delete charges for that new owner.
        read_operation::step(c, std::mem::size_of::<CompletionBacking>())?;
        #[cfg(test)]
        COMPLETION_DATA_PROBE.with(|probe| {
            let (raw, hydrated) = probe.get();
            probe.set((raw + 1, hydrated));
        });
        Ok(CompletionData(std::sync::Arc::new(CompletionBacking {
            bytes,
            limits: self.limits,
            stats: self.stats,
            sequence,
            owned: std::sync::OnceLock::new(),
        })))
    }

    pub(super) fn portable_field(&self, name: &str) -> Result<Option<json::FieldRead<'a>>, Error> {
        Ok(self.selected(name))
    }
    pub(super) fn view(&self) -> JsonRead<'a> {
        JsonRead::Canonical {
            raw: self.root.bytes(),
            limits: self.limits,
        }
    }

    fn selected(&self, name: &str) -> Option<json::FieldRead<'a>> {
        names()
            .iter()
            .position(|candidate| *candidate == name)
            .and_then(|index| self.fields[index])
    }

    pub(super) fn field(&self, name: &str) -> Option<JsonRead<'a>> {
        self.selected(name).map(|field| match field {
            json::FieldRead::Value(value) => JsonRead::Value(value),
            json::FieldRead::Canonical(slice) => JsonRead::Canonical {
                raw: slice.bytes(),
                limits: self.limits,
            },
        })
    }

    pub(super) fn verify_header(
        &self,
        p: &OperationalProfile,
        id: &str,
        sequence: i64,
    ) -> Result<(), Error> {
        let matches = |name, value: Value| json_read::indexed_matches(self.field(name), &value);
        if !matches("command_id", Value::String(id.to_owned()))?
            || !matches("profile_id", Value::String(p.profile_id.clone()))?
            || !matches("committed_sequence", Value::String(sequence.to_string()))?
            || !matches("completion_committed", Value::Bool(true))?
            || !matches("resources_released", Value::Bool(true))?
            || !matches("release_scope", Value::from("LOCAL_RUNTIME_RESERVATION"))?
            || !matches("shutdown", Value::from("QUIESCENT"))?
            || !matches("checks", Value::from("NOT_RUN"))?
            || !matches("publication", Value::from("NOT_PUBLISHED"))?
            || !matches("external_effects", Value::from("NOT_RECONCILED"))?
        {
            return Err(CORRUPT);
        }
        Ok(())
    }

    pub(super) fn process_field(&self, name: &str) -> Result<Option<JsonRead<'a>>, Error> {
        match self.field("process_receipt") {
            Some(process) => process.member(name),
            None => Ok(None),
        }
    }

    pub(super) fn launch_id(&self) -> Result<Cow<'a, str>, Error> {
        self.process_field("launch_id")?
            .ok_or(CORRUPT)?
            .text(CORRUPT)
    }
}

#[cfg(test)]
#[path = "read_body_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "history_read_body_tests.rs"]
mod history_tests;
