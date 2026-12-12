//! Finite offset calendars pinned to exact TZif bytes, without ambient timezone
//! lookup. Legacy explicit-only and opt-in finite future-rule compilers retain
//! distinct semantics; native future callers require a matched workspace fence.
//! Leap-second calendars refuse.
use crate::{Error, Limits, identity};
use serde::Serialize;
use serde_json::json;

pub(crate) mod civil;
pub use civil::day_of_month;
pub mod posix;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct OffsetInterval {
    pub start_utc: i64,
    pub end_utc: i64,
    pub offset_seconds: i32,
}

#[derive(Clone, Debug)]
pub struct PinnedCalendar {
    contract_id: String,
    source_digest: String,
    fixed_utc: bool,
    intervals: Vec<OffsetInterval>,
    local_start: i64,
    local_end: i64,
    // The exclusive endpoint is not covered by the last interval. Monthly
    // boundary proof must use the actual pinned type/rule at that instant.
    end_offset: Option<i32>,
    end_future: Option<posix::PosixTimeZone>,
}

#[derive(Clone, Copy)]
struct Counts {
    utc: usize,
    standard: usize,
    leaps: usize,
    times: usize,
    types: usize,
    chars: usize,
}

fn range(bytes: &[u8], start: usize, count: usize) -> Result<&[u8], Error> {
    bytes
        .get(start..start.checked_add(count).ok_or(Error("RESOURCE_LIMIT"))?)
        .ok_or(Error("INVALID_TZIF"))
}

fn header(bytes: &[u8], start: usize, limits: Limits) -> Result<(u8, Counts), Error> {
    let raw = range(bytes, start, 44)?;
    if &raw[..4] != b"TZif" || !raw[5..20].iter().all(|byte| *byte == 0) {
        return Err(Error("INVALID_TZIF"));
    }
    if ![0, b'2', b'3'].contains(&raw[4]) {
        return Err(Error("UNSUPPORTED_TZIF_VERSION"));
    }
    let number =
        |at: usize| u32::from_be_bytes(raw[at..at + 4].try_into().expect("fixed header")) as usize;
    let counts = Counts {
        utc: number(20),
        standard: number(24),
        leaps: number(28),
        times: number(32),
        types: number(36),
        chars: number(40),
    };
    if counts.types == 0
        || ![0, counts.types].contains(&counts.utc)
        || ![0, counts.types].contains(&counts.standard)
        || counts.chars == 0
    {
        return Err(Error("INVALID_TZIF"));
    }
    if counts.leaps != 0 {
        return Err(Error("UNSUPPORTED_CALENDAR_LEAP_SECONDS"));
    }
    if counts.times > limits.nodes || counts.types > limits.nodes || counts.chars > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok((raw[4], counts))
}

fn block_len(counts: Counts, width: usize) -> Result<usize, Error> {
    counts
        .times
        .checked_mul(width + 1)
        .and_then(|n| {
            counts
                .types
                .checked_mul(6)
                .and_then(|types| n.checked_add(types))
        })
        .and_then(|n| n.checked_add(counts.chars))
        .and_then(|n| n.checked_add(counts.standard))
        .and_then(|n| n.checked_add(counts.utc))
        .ok_or(Error("RESOURCE_LIMIT"))
}

impl PinnedCalendar {
    /// Conservative retained allocation size for operation-local immutable views.
    /// This is memory accounting, not serialization or calendar authority.
    pub fn retained_bytes(&self) -> Result<usize, Error> {
        self.intervals
            .capacity()
            .checked_mul(std::mem::size_of::<OffsetInterval>())
            .and_then(|n| n.checked_add(self.contract_id.capacity()))
            .and_then(|n| n.checked_add(self.source_digest.capacity()))
            .and_then(|n| n.checked_add(std::mem::size_of::<Self>()))
            .ok_or(Error("RESOURCE_LIMIT"))
    }

    pub fn from_tzif(
        bytes: &[u8],
        start_utc: i64,
        end_utc: i64,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::compile_tzif(bytes, start_utc, end_utc, limits, charge, false)
    }

    /// Portable opt-in compilation of exact TZif v2/v3 POSIX future rules.
    /// This grants no native registration or reader compatibility authority.
    /// Empty-footer inputs preserve the explicit-only contract and work stream.
    pub fn from_tzif_with_future_rules(
        bytes: &[u8],
        start_utc: i64,
        end_utc: i64,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::compile_tzif(bytes, start_utc, end_utc, limits, charge, true)
    }

    fn compile_tzif(
        bytes: &[u8],
        start_utc: i64,
        end_utc: i64,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        future_rules: bool,
    ) -> Result<Self, Error> {
        limits.validate()?;
        if bytes.len() > limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if start_utc >= end_utc {
            return Err(Error("INVALID_CALENDAR_HORIZON"));
        }
        charge(bytes.len())?;
        let (version, first) = header(bytes, 0, limits)?;
        let (body, width, counts) = if version == 0 {
            (44, 4, first)
        } else {
            let second = 44usize
                .checked_add(block_len(first, 4)?)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            range(bytes, 44, block_len(first, 4)?)?;
            let (next, counts) = header(bytes, second, limits)?;
            if next != version {
                return Err(Error("INVALID_TZIF"));
            }
            (
                second.checked_add(44).ok_or(Error("RESOURCE_LIMIT"))?,
                8,
                counts,
            )
        };
        let size = block_len(counts, width)?;
        let raw = range(bytes, body, size)?;
        let tail = &bytes[body + size..];
        if version == 0 {
            if !tail.is_empty() {
                return Err(Error("INVALID_TZIF"));
            }
        } else if tail.len() < 2
            || tail.first() != Some(&b'\n')
            || tail.last() != Some(&b'\n')
            || tail[1..tail.len() - 1].contains(&b'\n')
        {
            return Err(Error("INVALID_TZIF"));
        }
        let future = if version != 0 && tail != b"\n\n" {
            if !tail[1..tail.len() - 1]
                .iter()
                .all(|byte| (32..127).contains(byte))
            {
                return Err(Error("INVALID_TZIF"));
            }
            if !future_rules {
                return Err(Error("UNSUPPORTED_CALENDAR_FUTURE_RULES"));
            }
            let text =
                std::str::from_utf8(&tail[1..tail.len() - 1]).map_err(|_| Error("INVALID_TZIF"))?;
            Some(posix::PosixTimeZone::parse(text, version, limits, charge)?)
        } else {
            None
        };
        // Without a footer the complete horizon still requires explicit proof.
        // A footer extends only the future, not the pre-first-transition past.
        let at = |index: usize| -> i64 {
            let offset = index * width;
            if width == 8 {
                i64::from_be_bytes(raw[offset..offset + 8].try_into().expect("checked block"))
            } else {
                i32::from_be_bytes(raw[offset..offset + 4].try_into().expect("checked block"))
                    as i64
            }
        };
        if counts.times == 0 {
            if future.is_none() && counts.types != 1 {
                return Err(Error("CALENDAR_HORIZON_UNPROVEN"));
            }
        } else if start_utc < at(0) || (future.is_none() && end_utc > at(counts.times - 1)) {
            return Err(Error("CALENDAR_HORIZON_UNPROVEN"));
        }
        let indexes = counts.times * width;
        let types = indexes + counts.times;
        let chars = types + counts.types * 6;
        if raw[chars + counts.chars - 1] != 0 {
            return Err(Error("INVALID_TZIF"));
        }
        let (mut min_offset, mut max_offset) = (i32::MAX, i32::MIN);
        charge(counts.types)?;
        let mut unspecified = Vec::with_capacity(counts.types);
        for index in 0..counts.types {
            charge(1)?;
            let record = &raw[types + index * 6..types + (index + 1) * 6];
            let offset = i32::from_be_bytes(record[..4].try_into().expect("checked type"));
            if offset == i32::MIN {
                return Err(Error("INVALID_TZIF"));
            }
            min_offset = min_offset.min(offset);
            max_offset = max_offset.max(offset);
            if record[4] > 1 || record[5] as usize >= counts.chars {
                return Err(Error("INVALID_TZIF"));
            }
            let abbreviation = &raw[chars + record[5] as usize..chars + counts.chars];
            let mut terminated = false;
            for byte in abbreviation {
                charge(1)?;
                if *byte == 0 {
                    terminated = true;
                    break;
                }
                if !(32..127).contains(byte) {
                    return Err(Error("INVALID_TZIF"));
                }
            }
            if !terminated {
                return Err(Error("INVALID_TZIF"));
            }
            unspecified.push(abbreviation.starts_with(b"-00\0"));
        }
        let flags = &raw[chars + counts.chars..];
        if !flags.iter().all(|flag| *flag <= 1) {
            return Err(Error("INVALID_TZIF"));
        }
        for index in 0..counts.utc {
            charge(1)?;
            if flags[counts.standard + index] == 1 && (counts.standard == 0 || flags[index] != 1) {
                return Err(Error("INVALID_TZIF"));
            }
        }
        let offset = |kind: usize| {
            i32::from_be_bytes(
                raw[types + kind * 6..types + kind * 6 + 4]
                    .try_into()
                    .expect("checked type"),
            )
        };
        if let Some(future) = &future {
            let (minimum, maximum) = future.offset_bounds();
            if counts.times == 0 {
                // With no explicit transitions the footer governs all time.
                // Unused placeholder table types cannot narrow its local proof.
                (min_offset, max_offset) = (minimum, maximum);
            } else {
                min_offset = min_offset.min(minimum);
                max_offset = max_offset.max(maximum);
            }
            if counts.times != 0 {
                let last_kind = raw[indexes + counts.times - 1] as usize;
                // Validate the index before it is used, even when the selected
                // horizon ends before this final stored transition.
                if last_kind >= counts.types {
                    return Err(Error("INVALID_TZIF"));
                }
                let last = at(counts.times - 1);
                // i64::MAX has no representable second after it, so no future
                // interval can be requested. Validate other boundaries exactly.
                if last != i64::MAX {
                    let boundary = future.compile(last, last + 1, limits, charge)?;
                    if unspecified[last_kind] || boundary[0].offset_seconds != offset(last_kind) {
                        return Err(Error("TZIF_FOOTER_BOUNDARY_MISMATCH"));
                    }
                }
            }
        }
        let mut intervals = Vec::new();
        let (mut cursor, mut kind) = (start_utc, 0usize);
        let mut end_kind = 0usize;
        let mut previous = None;
        for index in 0..counts.times {
            charge(2)?; // Existing transition processing plus endpoint-type tracking.
            let time = at(index);
            if previous.is_some_and(|prior| prior >= time)
                || raw[indexes + index] as usize >= counts.types
            {
                return Err(Error("INVALID_TZIF"));
            }
            previous = Some(time);
            if time <= end_utc {
                end_kind = raw[indexes + index] as usize;
            }
            if time <= start_utc {
                kind = raw[indexes + index] as usize;
                continue;
            }
            if time < end_utc {
                if unspecified[kind] {
                    return Err(Error("CALENDAR_LOCAL_TIME_UNSPECIFIED"));
                }
                admit_interval(
                    &mut intervals,
                    OffsetInterval {
                        start_utc: cursor,
                        end_utc: time,
                        offset_seconds: offset(kind),
                    },
                    limits,
                    charge,
                )?;
                cursor = time;
                kind = raw[indexes + index] as usize;
            }
        }
        let use_future = future
            .as_ref()
            .filter(|_| counts.times == 0 || end_utc > at(counts.times - 1));
        if let Some(future) = use_future {
            future.append(cursor, end_utc, limits, charge, &mut intervals)?;
        } else {
            if unspecified[kind] {
                return Err(Error("CALENDAR_LOCAL_TIME_UNSPECIFIED"));
            }
            admit_interval(
                &mut intervals,
                OffsetInterval {
                    start_utc: cursor,
                    end_utc,
                    offset_seconds: offset(kind),
                },
                limits,
                charge,
            )?;
        }
        // Fixed ASCII, one 71-byte digest and two i64 decimal strings (at most
        // 20 bytes each): reserve construction, encoding and hashing up front.
        let (kind, mode) = if future.is_some() {
            ("PINNED_TZIF_CALENDAR_V2", "POSIX_TZIF_V2_V3_FINITE")
        } else {
            ("PINNED_TZIF_CALENDAR_V1", "EXPLICIT_TRANSITIONS_ONLY")
        };
        let descriptor_bound = br#"{"kind":"","source_digest":"","start_utc":"","end_utc":"","future_rules":"","leap_seconds":"REFUSED"}"#.len()+kind.len()+mode.len()+71+40;
        charge(bytes.len())?;
        charge(descriptor_bound * 3 + 128)?;
        let source_digest = identity::blob_digest(bytes);
        let descriptor = json!({"kind":kind,"source_digest":source_digest,
            "start_utc":start_utc.to_string(),"end_utc":end_utc.to_string(),"future_rules":mode,"leap_seconds":"REFUSED"});
        let contract_id = identity::content_id("contract", &descriptor, limits)?;
        let local_start = start_utc
            .checked_add(i64::from(max_offset))
            .ok_or(Error("INVALID_CALENDAR_HORIZON"))?;
        let local_end = end_utc
            .checked_add(i64::from(min_offset))
            .ok_or(Error("INVALID_CALENDAR_HORIZON"))?;
        let end_future = future.filter(|_| counts.times == 0 || end_utc >= at(counts.times - 1));
        let end_offset = (!unspecified[end_kind]).then(|| offset(end_kind));
        Ok(Self {
            contract_id,
            source_digest,
            fixed_utc: min_offset == 0 && max_offset == 0,
            intervals,
            local_start,
            local_end,
            end_offset,
            end_future,
        })
    }
    pub fn contract_id(&self) -> &str {
        &self.contract_id
    }

    /// The pinned offset rules are UTC, even outside the selected horizon.
    /// A season with zero offset in a changing timezone is not fixed UTC.
    pub fn is_fixed_utc(&self) -> bool {
        self.fixed_utc
    }
    pub fn source_digest(&self) -> &str {
        &self.source_digest
    }
    pub fn intervals(&self) -> &[OffsetInterval] {
        &self.intervals
    }

    /// Resolve an entire local-clock window without choosing a fold branch or
    /// extrapolating beyond the same conservative horizon as point resolution.
    /// UTC intersections retain transition boundaries, even when they touch.
    pub fn resolve_local_window(
        &self,
        window: crate::partition::window::LocalWindow,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Vec<OffsetInterval>, Error> {
        self.validate_local_window(window, limits, charge)?;
        let mut intervals = Vec::new();
        for interval in &self.intervals {
            charge(1)?;
            // Translate in wide arithmetic before clipping to a proven UTC
            // interval: valid intersections near i64 edges must not wrap.
            let offset = i128::from(interval.offset_seconds);
            let start = (i128::from(window.start()) - offset).max(i128::from(interval.start_utc));
            let end = (i128::from(window.end()) - offset).min(i128::from(interval.end_utc));
            if start < end {
                admit_interval(
                    &mut intervals,
                    OffsetInterval {
                        start_utc: start.try_into().map_err(|_| Error("INVALID_TIME_WINDOW"))?,
                        end_utc: end.try_into().map_err(|_| Error("INVALID_TIME_WINDOW"))?,
                        offset_seconds: interval.offset_seconds,
                    },
                    limits,
                    charge,
                )?;
            }
        }
        Ok(intervals)
    }

    /// Monthly interval boundaries must denote unique instants. Internal DST
    /// transitions remain explicit intersections, not fixed elapsed durations.
    /// An exclusive horizon endpoint requires its actual pinned offset, never
    /// the offset of the interval immediately before it.
    pub fn resolve_local_window_unique_boundaries(
        &self,
        window: crate::partition::window::LocalWindow,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Vec<OffsetInterval>, Error> {
        self.validate_local_window(window, limits, charge)?;
        let closing = if window.end() == self.local_end {
            Some(self.offset_at_horizon_end(limits, charge)?)
        } else {
            None
        };
        for local in [window.start(), window.end()] {
            let mut candidates = 0usize;
            for interval in &self.intervals {
                charge(8)?;
                let utc = i128::from(local) - i128::from(interval.offset_seconds);
                if i128::from(interval.start_utc) <= utc && utc < i128::from(interval.end_utc) {
                    candidates += 1;
                }
            }
            if local == window.end()
                && let Some(offset) = closing
            {
                charge(8)?;
                let end = self
                    .intervals
                    .last()
                    .ok_or(Error("INVALID_CALENDAR_HORIZON"))?
                    .end_utc;
                if i128::from(local) - i128::from(offset) == i128::from(end) {
                    candidates += 1;
                }
            }
            match candidates {
                0 => return Err(Error("NONEXISTENT_CALENDAR_BOUNDARY")),
                1 => (),
                _ => return Err(Error("AMBIGUOUS_CALENDAR_BOUNDARY")),
            }
        }
        self.resolve_local_window(window, limits, charge)
    }

    fn offset_at_horizon_end(
        &self,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<i32, Error> {
        charge(8)?;
        if let Some(future) = self.end_future {
            let (minimum, maximum) = future.offset_bounds();
            if minimum == maximum {
                return Ok(minimum);
            }
            let end = self
                .intervals
                .last()
                .ok_or(Error("INVALID_CALENDAR_HORIZON"))?
                .end_utc;
            let after = end
                .checked_add(1)
                .ok_or(Error("CALENDAR_HORIZON_UNPROVEN"))?;
            // Reuse the same finite pinned-rule compiler and inherited budget.
            let point = future.compile(end, after, limits, charge)?;
            return point
                .first()
                .map(|interval| interval.offset_seconds)
                .ok_or(Error("CALENDAR_HORIZON_UNPROVEN"));
        }
        self.end_offset.ok_or(Error("CALENDAR_HORIZON_UNPROVEN"))
    }

    /// Prove the whole finite civil range without allocating its UTC projection.
    /// This establishes calendar horizon only, not membership or native authority.
    pub fn validate_local_window(
        &self,
        window: crate::partition::window::LocalWindow,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        charge(1)?;
        limits.validate()?;
        if window.start() < self.local_start || window.end() > self.local_end {
            return Err(Error("CALENDAR_HORIZON_UNPROVEN"));
        }
        Ok(())
    }

    pub fn resolve_local(
        &self,
        local_seconds: i64,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Vec<i64>, Error> {
        charge(1)?;
        if local_seconds < self.local_start || local_seconds >= self.local_end {
            return Err(Error("CALENDAR_HORIZON_UNPROVEN"));
        }
        let mut candidates = Vec::new();
        for interval in &self.intervals {
            charge(1)?;
            if let Some(utc) = local_seconds.checked_sub(i64::from(interval.offset_seconds))
                && interval.start_utc <= utc
                && utc < interval.end_utc
            {
                charge(1)?;
                if candidates.len() == candidates.capacity() {
                    charge(candidates.len())?;
                }
                candidates.push(utc);
            }
        }
        // UTC intervals are disjoint and ordered, so candidates preserve fold
        // identity/order without selecting an arbitrary "earliest" instant.
        Ok(candidates)
    }
}

fn admit_interval(
    output: &mut Vec<OffsetInterval>,
    interval: OffsetInterval,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let count = output.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    // Three integer fields plus native vector/record overhead, bounded before
    // growth. Exact public descriptor bytes are independently admitted above.
    if count > limits.nodes / 4 || count > limits.bytes / std::mem::size_of::<OffsetInterval>() {
        return Err(Error("RESOURCE_LIMIT"));
    }
    charge(
        4 + if output.len() == output.capacity() {
            output.len() * 3
        } else {
            0
        },
    )?;
    output.push(interval);
    Ok(())
}
