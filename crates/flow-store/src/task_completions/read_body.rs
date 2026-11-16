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
    count: Option<usize>,
    present: [bool; ALL_FIELDS],
}

impl<'a> StructuralRoot<'a> {
    pub(super) fn inspect(bytes: &'a [u8], limits: flow_model::Limits) -> Result<Self, Error> {
        let (_, count, present) =
            json::inspect_root_members(bytes, limits, names()).map_err(|_| CORRUPT)?;
        Ok(Self {
            bytes,
            limits,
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
        })
    }
}

pub(super) struct ClosedRoot<'a> {
    bytes: &'a [u8],
    limits: flow_model::Limits,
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
}

impl<'a> RootCandidate<'a> {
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
