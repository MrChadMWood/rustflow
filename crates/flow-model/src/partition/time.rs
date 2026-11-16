//! Explicit TIME_INSTANTS binding over an existing sparse space. Portable shape
//! is distinct from native registration/calendar/membership validation.
use super::*;
use crate::calendar::PinnedCalendar;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeAxisBinding {
    pub space_revision_id: String,
    pub axis: String,
    pub tzif_hex: String,
    pub start_utc: String,
    pub end_utc: String,
}

pub struct TimeAxisFields<'a> {
    space_revision_id: &'a str,
    axis: &'a str,
    hex: &'a str,
    start: i64,
    end: i64,
}

/// Immutable syntax/identity-validated binding content, not registered space,
/// calendar, owner/cut or execution authority. Native readers retain this beside
/// the already admitted wire record instead of discarding and reparsing it.
#[derive(Debug)]
pub struct ValidatedTimeAxis {
    binding: TimeAxisBinding,
    start: i64,
    end: i64,
}

impl ValidatedTimeAxis {
    pub fn from_record(record: &Value, limits: Limits) -> Result<Self, Error> {
        let asset::AssetPayload::TimeAxis(binding) = asset::parse_record(record, limits)? else {
            return Err(Error("INVALID_TIME_AXIS_BINDING"));
        };
        let start = seconds(&binding.start_utc)?;
        let end = seconds(&binding.end_utc)?;
        Ok(Self {
            binding,
            start,
            end,
        })
    }

    pub fn fields(&self) -> TimeAxisFields<'_> {
        TimeAxisFields {
            space_revision_id: &self.binding.space_revision_id,
            axis: &self.binding.axis,
            hex: &self.binding.tzif_hex,
            start: self.start,
            end: self.end,
        }
    }
}

pub fn seconds(text: &str) -> Result<i64, Error> {
    if text.len() > 20 {
        return Err(Error("INVALID_TIME_AXIS_SECONDS"));
    }
    let value = text
        .parse::<i64>()
        .map_err(|_| Error("INVALID_TIME_AXIS_SECONDS"))?;
    if value.to_string() != text {
        return Err(Error("INVALID_TIME_AXIS_SECONDS"));
    }
    Ok(value)
}

impl TimeAxisBinding {
    pub fn fields(
        &self,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<TimeAxisFields<'_>, Error> {
        let fields = TimeAxisFields::checked(
            &self.space_revision_id,
            &self.axis,
            &self.tzif_hex,
            &self.start_utc,
            &self.end_utc,
            limits,
            charge,
        )?;
        admit(self, 6, 1, limits)?;
        Ok(fields)
    }

    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        // Nodes describe the six-node wire shape, not its string-byte work.
        // Native consumers separately inherit the operation callback in fields().
        admit(self, 6, 1, limits)?;
        TimeAxisFields::checked(
            &self.space_revision_id,
            &self.axis,
            &self.tzif_hex,
            &self.start_utc,
            &self.end_utc,
            limits,
            &mut |_| Ok(()),
        )?;
        Ok(())
    }
}

impl<'a> TimeAxisFields<'a> {
    pub fn space_revision_id(&self) -> &str {
        self.space_revision_id
    }
    pub fn axis(&self) -> &str {
        self.axis
    }
    pub fn parse(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        crate::value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_TIME_AXIS_BINDING"))?,
            &[
                "space_revision_id",
                "axis",
                "tzif_hex",
                "start_utc",
                "end_utc",
            ],
        )?;
        let text = |name| {
            input[name]
                .as_str()
                .ok_or(Error("INVALID_TIME_AXIS_BINDING"))
        };
        let fields = Self::checked(
            text("space_revision_id")?,
            text("axis")?,
            text("tzif_hex")?,
            text("start_utc")?,
            text("end_utc")?,
            limits,
            charge,
        )?;
        admit(input, 6, 1, limits)?;
        Ok(fields)
    }

    fn checked(
        space_revision_id: &'a str,
        axis: &'a str,
        hex: &'a str,
        start: &str,
        end: &str,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        limits.validate()?;
        let work = hex
            .len()
            .checked_add(space_revision_id.len())
            .and_then(|n| n.checked_add(axis.len()))
            .and_then(|n| n.checked_add(start.len()))
            .and_then(|n| n.checked_add(end.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(
            work.checked_mul(2)
                .and_then(|n| n.checked_add(128))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if hex.len() > limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if hex.is_empty()
            || !hex.len().is_multiple_of(2)
            || !hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error("INVALID_CALENDAR_HEX"));
        }
        asset::content_ref(space_revision_id, "partition_space")?;
        asset::identifier(axis, limits)?;
        let (start, end) = (seconds(start)?, seconds(end)?);
        if start >= end {
            return Err(Error("INVALID_CALENDAR_HORIZON"));
        }
        Ok(Self {
            space_revision_id,
            axis,
            hex,
            start,
            end,
        })
    }

    pub fn compile(
        &self,
        space: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PinnedCalendar, Error> {
        self.compile_mode(space, limits, charge, false)
    }

    /// Future-rule-aware portable semantics. Native callers require a matched
    /// partition-time:2 workspace before selecting this compiler.
    pub fn compile_with_future_rules(
        &self,
        space: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PinnedCalendar, Error> {
        self.compile_mode(space, limits, charge, true)
    }

    fn compile_mode(
        &self,
        space: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        future_rules: bool,
    ) -> Result<PinnedCalendar, Error> {
        self.validate_space(space, charge)?;
        let calendar = self.compile_calendar(limits, charge, future_rules)?;
        self.validate_members(space, charge)?;
        Ok(calendar)
    }

    /// Exact validated encoded source, not registration or membership authority.
    pub fn source_hex(&self) -> &str {
        self.hex
    }

    pub fn horizon(&self) -> (i64, i64) {
        (self.start, self.end)
    }

    /// Validate this binding's complete immutable space association independently
    /// of calendar computation. A shared calendar cannot supply this proof.
    pub fn validate_membership(
        &self,
        space: &PinnedSpace,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.validate_space(space, charge)?;
        self.validate_members(space, charge)
    }

    /// Compile only source/horizon semantics. Callers MUST separately validate
    /// the exact space, named axis and every member before consuming the result.
    pub fn compile_calendar_with_future_rules(
        &self,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PinnedCalendar, Error> {
        self.compile_calendar(limits, charge, true)
    }

    fn validate_space(
        &self,
        space: &PinnedSpace,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        charge(self.space_revision_id.len() + space.id().len() + self.axis.len())?;
        if self.space_revision_id != space.id() {
            return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
        }
        let mut found = false;
        for axis in &space.space().axes {
            charge(axis.len() + self.axis.len())?;
            found |= axis == self.axis;
        }
        if !found {
            return Err(Error("TIME_AXIS_NOT_IN_SPACE"));
        }
        Ok(())
    }

    fn compile_calendar(
        &self,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        future_rules: bool,
    ) -> Result<PinnedCalendar, Error> {
        charge(self.hex.len() + self.hex.len() / 2)?;
        let nibble = |b: u8| {
            if b.is_ascii_digit() {
                b - b'0'
            } else {
                b - b'a' + 10
            }
        };
        let mut raw = Vec::with_capacity(self.hex.len() / 2);
        for pair in self.hex.as_bytes().as_chunks::<2>().0 {
            raw.push(nibble(pair[0]) * 16 + nibble(pair[1]));
        }
        if future_rules {
            PinnedCalendar::from_tzif_with_future_rules(&raw, self.start, self.end, limits, charge)
        } else {
            PinnedCalendar::from_tzif(&raw, self.start, self.end, limits, charge)
        }
    }

    fn validate_members(
        &self,
        space: &PinnedSpace,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        for member in &space.space().members {
            charge(self.axis.len() + 1)?;
            let value = member
                .get(self.axis)
                .ok_or(Error("INVALID_TIME_AXIS_VALUE"))?;
            let utc = utc_value(value, charge)?;
            if utc < self.start || utc >= self.end {
                return Err(Error("TIME_AXIS_OUTSIDE_HORIZON"));
            }
        }
        Ok(())
    }
}

pub fn utc_value(
    value: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<i64, Error> {
    charge(1)?;
    if value["tag"] != "int" {
        return Err(Error("INVALID_TIME_AXIS_VALUE"));
    }
    let text = value["decimal"]
        .as_str()
        .ok_or(Error("INVALID_TIME_AXIS_VALUE"))?;
    charge(text.len())?;
    seconds(text)
}

pub struct TimeAxisQuery<'a> {
    pub axis_binding_id: &'a str,
    pub local_seconds: i64,
}

/// Immutable derived invocation semantics. Native registration/birth/cut proofs
/// remain the store's responsibility; this type checks their portable meaning.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvocationTimePin {
    axis_binding_id: String,
    space_revision_id: String,
    axis: String,
    calendar_contract_id: String,
    source_digest: String,
    start_utc: String,
    end_utc: String,
}

/// Borrowed invocation semantics for proof-only consumers. Parsing validates the
/// complete wire meaning, but grants no native registration or membership proof.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct InvocationTimePinFields<'a> {
    axis_binding_id: &'a str,
    space_revision_id: &'a str,
    axis: &'a str,
    calendar_contract_id: &'a str,
    source_digest: &'a str,
    start_utc: &'a str,
    end_utc: &'a str,
}

impl<'a> InvocationTimePinFields<'a> {
    pub fn parse(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, limits, charge, false)
    }

    fn parse_inner(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        owned: bool,
    ) -> Result<Self, Error> {
        charge(1)?;
        let fields = input.as_object().ok_or(Error("INVALID_TIME_AXIS_PIN"))?;
        crate::value::exact_fields(
            fields,
            &[
                "axis_binding_id",
                "space_revision_id",
                "axis",
                "calendar_contract_id",
                "source_digest",
                "start_utc",
                "end_utc",
            ],
        )?;
        for value in fields.values() {
            let bytes = value.as_str().ok_or(Error("INVALID_TIME_AXIS_PIN"))?.len();
            // The owned parser retains its existing complete string-copy
            // admission. Proof-only callers do not allocate those strings.
            charge(
                bytes
                    .checked_add(if owned { 128 } else { 0 })
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        admit(input, 8, 1, limits)?;
        let text = |name| input[name].as_str().ok_or(Error("INVALID_TIME_AXIS_PIN"));
        let pin = Self {
            axis_binding_id: text("axis_binding_id")?,
            space_revision_id: text("space_revision_id")?,
            axis: text("axis")?,
            calendar_contract_id: text("calendar_contract_id")?,
            source_digest: text("source_digest")?,
            start_utc: text("start_utc")?,
            end_utc: text("end_utc")?,
        };
        pin.validate(limits)?;
        Ok(pin)
    }

    fn validate(&self, limits: Limits) -> Result<(), Error> {
        admit(self, 8, 1, limits)?;
        asset::content_ref(self.axis_binding_id, "partition_time_axis")?;
        asset::content_ref(self.space_revision_id, "partition_space")?;
        asset::content_ref(self.calendar_contract_id, "contract")?;
        asset::identifier(self.axis, limits)?;
        if !self
            .source_digest
            .strip_prefix("sha256:")
            .is_some_and(|suffix| {
                suffix.len() == 64
                    && suffix
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(Error("INVALID_TIME_AXIS_PIN"));
        }
        let (start, end) = self.horizon()?;
        if start >= end {
            return Err(Error("INVALID_CALENDAR_HORIZON"));
        }
        Ok(())
    }

    pub fn horizon(&self) -> Result<(i64, i64), Error> {
        Ok((seconds(self.start_utc)?, seconds(self.end_utc)?))
    }

    pub fn validate_selection(
        &self,
        selected: &PartitionSelection,
        space: &PinnedSpace,
    ) -> Result<(), Error> {
        let member = selected.member(space)?;
        self.validate_member(selected, space.id(), member)
    }

    pub(super) fn validate_member(
        &self,
        selected: &PartitionSelection,
        space_id: &str,
        member: &std::collections::BTreeMap<String, Value>,
    ) -> Result<(), Error> {
        if selected.time_axis_binding_id() != Some(self.axis_binding_id)
            || space_id != self.space_revision_id
        {
            return Err(Error("TIME_AXIS_SELECTION_MISMATCH"));
        }
        let value = member
            .get(self.axis)
            .ok_or(Error("TIME_AXIS_NOT_IN_SPACE"))?;
        let utc = utc_value(value, &mut |_| Ok(()))?;
        let (start, end) = self.horizon()?;
        if utc < start || utc >= end {
            return Err(Error("TIME_AXIS_OUTSIDE_HORIZON"));
        }
        Ok(())
    }

    pub(super) fn matches_tagged(&self, input: &Value) -> Result<bool, Error> {
        crate::value::exact_fields(
            input.as_object().ok_or(Error("INVALID_TIME_AXIS_PIN"))?,
            &["tag", "entries"],
        )?;
        if input["tag"] != "map" {
            return Ok(false);
        }
        let entries = input["entries"]
            .as_object()
            .ok_or(Error("INVALID_TIME_AXIS_PIN"))?;
        if entries.len() != 7 {
            return Ok(false);
        }
        for (name, expected) in [
            ("axis_binding_id", self.axis_binding_id),
            ("space_revision_id", self.space_revision_id),
            ("axis", self.axis),
            ("calendar_contract_id", self.calendar_contract_id),
            ("source_digest", self.source_digest),
            ("start_utc", self.start_utc),
            ("end_utc", self.end_utc),
        ] {
            let actual = entries.get(name).ok_or(Error("INVALID_TIME_AXIS_PIN"))?;
            crate::value::exact_fields(
                actual.as_object().ok_or(Error("INVALID_TIME_AXIS_PIN"))?,
                &["tag", "value"],
            )?;
            if actual["tag"] != "text" || actual["value"].as_str() != Some(expected) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Compare a canonical wire projection, never derive native pin authority
    /// from it. Only scalar strings are decoded; no candidate tag tree is built.
    pub(super) fn matches_tagged_canonical(
        &self,
        raw: &[u8],
        limits: Limits,
    ) -> Result<bool, Error> {
        use super::raw_runtime::{fields, text_equals};
        let error = Error("INVALID_TIME_AXIS_PIN");
        let [tag, entries] = fields(raw, limits, ["tag", "entries"], error)?;
        if !text_equals(tag, "map") {
            return Ok(false);
        }
        let (count, ranges) = crate::json::canonical_object_members(
            entries,
            limits,
            [
                "axis_binding_id",
                "space_revision_id",
                "axis",
                "calendar_contract_id",
                "source_digest",
                "start_utc",
                "end_utc",
            ],
        )?;
        if count != 7 {
            return Ok(false);
        }
        for (range, expected) in ranges.into_iter().zip([
            self.axis_binding_id,
            self.space_revision_id,
            self.axis,
            self.calendar_contract_id,
            self.source_digest,
            self.start_utc,
            self.end_utc,
        ]) {
            let [tag, value] = fields(
                &entries[range.ok_or(error)?],
                limits,
                ["tag", "value"],
                error,
            )?;
            if !text_equals(tag, "text") || !text_equals(value, expected) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl InvocationTimePin {
    /// Retained typed allocation, including string capacity. No native authority.
    pub fn retained_bytes(&self) -> Result<usize, Error> {
        [
            &self.axis_binding_id,
            &self.space_revision_id,
            &self.axis,
            &self.calendar_contract_id,
            &self.source_digest,
            &self.start_utc,
            &self.end_utc,
        ]
        .iter()
        .try_fold(std::mem::size_of::<Self>(), |size, text| {
            size.checked_add(text.capacity())
                .ok_or(Error("RESOURCE_LIMIT"))
        })
    }

    pub fn from_calendar(
        binding_id: &str,
        space: &PinnedSpace,
        axis: &str,
        calendar: &PinnedCalendar,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let start = calendar
            .intervals()
            .first()
            .ok_or(Error("INVALID_CALENDAR_HORIZON"))?
            .start_utc;
        let end = calendar
            .intervals()
            .last()
            .ok_or(Error("INVALID_CALENDAR_HORIZON"))?
            .end_utc;
        charge(
            binding_id.len()
                + space.id().len()
                + axis.len()
                + calendar.contract_id().len()
                + calendar.source_digest().len()
                + 256,
        )?;
        let pin = Self {
            axis_binding_id: binding_id.into(),
            space_revision_id: space.id().into(),
            axis: axis.into(),
            calendar_contract_id: calendar.contract_id().into(),
            source_digest: calendar.source_digest().into(),
            start_utc: start.to_string(),
            end_utc: end.to_string(),
        };
        pin.validate(limits)?;
        Ok(pin)
    }
    pub fn parse(
        input: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let fields = InvocationTimePinFields::parse_inner(input, limits, charge, true)?;
        Ok(Self {
            axis_binding_id: fields.axis_binding_id.to_owned(),
            space_revision_id: fields.space_revision_id.to_owned(),
            axis: fields.axis.to_owned(),
            calendar_contract_id: fields.calendar_contract_id.to_owned(),
            source_digest: fields.source_digest.to_owned(),
            start_utc: fields.start_utc.to_owned(),
            end_utc: fields.end_utc.to_owned(),
        })
    }
    fn validate(&self, limits: Limits) -> Result<(), Error> {
        self.fields().validate(limits)
    }
    pub fn fields(&self) -> InvocationTimePinFields<'_> {
        InvocationTimePinFields {
            axis_binding_id: &self.axis_binding_id,
            space_revision_id: &self.space_revision_id,
            axis: &self.axis,
            calendar_contract_id: &self.calendar_contract_id,
            source_digest: &self.source_digest,
            start_utc: &self.start_utc,
            end_utc: &self.end_utc,
        }
    }
    pub fn binding_id(&self) -> &str {
        &self.axis_binding_id
    }
    pub fn space_revision_id(&self) -> &str {
        &self.space_revision_id
    }
    pub fn axis(&self) -> &str {
        &self.axis
    }
    pub fn horizon(&self) -> Result<(i64, i64), Error> {
        Ok((seconds(&self.start_utc)?, seconds(&self.end_utc)?))
    }
    pub fn copy_work(&self) -> Result<usize, Error> {
        // Two admitted copies: construction of the runtime pin and binding it
        // into task input. IDs/digests/canonical seconds are validated ASCII,
        // not arbitrary strings requiring six-byte JSON escapes. Only the axis
        // needs the conservative escaping bound; fixed map/tag costs stay here.
        [
            &self.axis_binding_id,
            &self.space_revision_id,
            &self.calendar_contract_id,
            &self.source_digest,
            &self.start_utc,
            &self.end_utc,
        ]
        .iter()
        .try_fold(1024usize, |sum, s| {
            s.len()
                .checked_mul(2)
                .and_then(|n| sum.checked_add(n))
                .ok_or(Error("RESOURCE_LIMIT"))
        })
        .and_then(|n| {
            self.axis
                .len()
                .checked_mul(12)
                .and_then(|axis| n.checked_add(axis))
                .ok_or(Error("RESOURCE_LIMIT"))
        })
    }
    fn plain_copy_work(&self) -> Result<usize, Error> {
        // A plain provenance projection has one string copy and no tagged
        // runtime wrapper/input copy. Do not bill it as the latter operation.
        [
            &self.axis_binding_id,
            &self.space_revision_id,
            &self.calendar_contract_id,
            &self.source_digest,
            &self.start_utc,
            &self.end_utc,
        ]
        .iter()
        .try_fold(512usize, |sum, s| {
            sum.checked_add(s.len()).ok_or(Error("RESOURCE_LIMIT"))
        })
        .and_then(|n| {
            self.axis
                .len()
                .checked_mul(6)
                .and_then(|axis| n.checked_add(axis))
                .ok_or(Error("RESOURCE_LIMIT"))
        })
    }
    pub fn value(
        &self,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Value, Error> {
        charge(self.plain_copy_work()?)?;
        admit(self, 8, 1, limits)?;
        serde_json::to_value(self).map_err(|_| Error("INVALID_TIME_AXIS_PIN"))
    }
    pub(super) fn tagged_value(&self) -> Value {
        let mut entries = serde_json::Map::new();
        for (name, value) in [
            ("axis_binding_id", &self.axis_binding_id),
            ("space_revision_id", &self.space_revision_id),
            ("axis", &self.axis),
            ("calendar_contract_id", &self.calendar_contract_id),
            ("source_digest", &self.source_digest),
            ("start_utc", &self.start_utc),
            ("end_utc", &self.end_utc),
        ] {
            entries.insert(name.into(), serde_json::json!({"tag":"text","value":value}));
        }
        let mut tagged = serde_json::Map::new();
        tagged.insert("tag".into(), Value::String("map".into()));
        tagged.insert("entries".into(), Value::Object(entries));
        Value::Object(tagged)
    }
}

impl<'a> TimeAxisQuery<'a> {
    pub fn parse(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        crate::value::exact_fields(
            input.as_object().ok_or(Error("INVALID_TIME_AXIS_QUERY"))?,
            &["axis_binding_id", "local_seconds"],
        )?;
        let id = input["axis_binding_id"]
            .as_str()
            .ok_or(Error("INVALID_TIME_AXIS_QUERY"))?;
        let local = input["local_seconds"]
            .as_str()
            .ok_or(Error("INVALID_TIME_AXIS_QUERY"))?;
        charge(
            id.len()
                .checked_add(local.len())
                .and_then(|n| n.checked_add(64))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        admit(input, 3, 1, limits)?;
        asset::content_ref(id, "partition_time_axis")?;
        Ok(Self {
            axis_binding_id: id,
            local_seconds: seconds(local)?,
        })
    }
}
