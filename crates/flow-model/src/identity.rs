//! D03 identity bytes. Data text is never normalized by canonicalization.

use crate::{Error, Limits};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::Write};
use unicode_normalization::UnicodeNormalization;

pub const CONTENT_DOMAINS: &[&str] = &[
    "source_snapshot",
    "source_map",
    "definition",
    "environment",
    "observation",
    "plan",
    "decision_delta",
    "result",
    "check",
    "candidate",
    "acceptance",
    "effect_intent",
    "effect_observation",
    "expansion",
    "discovery",
    "run",
    "attempt",
    "segment",
    "continuation",
    "retention_root",
    "tombstone",
    "approval",
    "blueprint_manifest",
    "fingerprint",
    "message",
    "configuration",
    "policy",
    "profile",
    "scope",
    "contract",
    "asset_key",
    "asset_definition",
    "producer_binding",
    "asset_binding",
    "materialization",
    "external_data_ref",
    "virtual_definition",
    "partition_space",
    "asset_coordinate",
    "publication_node",
    "publication_root",
    "publication_validation",
    "partition_mapping",
    "partition_time_axis",
    "partition_membership",
];

pub const EVENT_DOMAINS: &[&str] = &[
    "workspace",
    "incarnation",
    "run",
    "attempt",
    "segment",
    "command",
    "acceptance",
    "effect_intent",
    "approval",
    "channel",
];

pub fn is_event_id(domain: &str, text: &str) -> bool {
    EVENT_DOMAINS.contains(&domain)
        && text
            .strip_prefix(&format!("{domain}:r128:"))
            .is_some_and(|id| {
                id.len() == 32
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
}

pub fn hex(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        text.push(ALPHABET[(byte >> 4) as usize] as char);
        text.push(ALPHABET[(byte & 15) as usize] as char);
    }
    text
}

pub fn blob_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex(&sha256_bytes(bytes)))
}

/// Fixed-buffer primitive for bounded private screening; no textual identity.
pub fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// HMAC-SHA256 (RFC 2104) of `message` under `key`.
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut block = [0_u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&sha256_bytes(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let pad = |byte: u8| block.map(|b| b ^ byte);
    let mut inner = Sha256::new();
    inner.update(pad(0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(pad(0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

#[cfg(test)]
mod hmac_tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_rfc_4231() {
        // Test cases 2 and 6 (a key longer than the block).
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        assert_eq!(
            hex(&hmac_sha256(
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First"
            )),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }
}

/// Incremental byte identity with checked byte accounting; no IO or allocation
/// proportional to the complete payload is owned by this pure helper.
#[derive(Default)]
pub struct BlobHasher {
    digest: Sha256,
    bytes: u64,
}
impl BlobHasher {
    pub fn update(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let next = self
            .bytes
            .checked_add(u64::try_from(bytes.len()).map_err(|_| Error("RESOURCE_LIMIT"))?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        self.digest.update(bytes);
        self.bytes = next;
        Ok(())
    }
    pub fn finish(self) -> (String, u64) {
        (
            format!("sha256:{}", hex(&self.digest.finalize())),
            self.bytes,
        )
    }
}

struct BoundedBytes {
    bytes: Vec<u8>,
    maximum: usize,
}
impl Write for BoundedBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.maximum - self.bytes.len() {
            return Err(std::io::Error::other("RESOURCE_LIMIT"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct BoundedCount {
    bytes: usize,
    maximum: usize,
}
impl Write for BoundedCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.maximum - self.bytes {
            return Err(std::io::Error::other("RESOURCE_LIMIT"));
        }
        self.bytes += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn valid_structural_number(number: &serde_json::Number) -> bool {
    number
        .as_i64()
        .is_some_and(|n| n.unsigned_abs() < (1 << 53))
        || number.as_u64().is_some_and(|n| n < (1 << 53))
}

// Encoder bookkeeping; only typed result data opts into the full i64 range.
trait EncodeObservation<W> {
    const SIGNED_I64: bool = false;

    fn node(&mut self, _depth: usize) {}
    fn admit(&mut self, _value: &Value) -> Result<(), Error> {
        Ok(())
    }
    fn object(&mut self, _fields: usize) -> Result<(), Error> {
        Ok(())
    }
    fn key(&mut self, _key: &str) -> Result<(), Error> {
        Ok(())
    }
    fn root_field_start(&mut self, _name: &str, _out: &W) {}
    fn root_field_end(&mut self, _name: &str, _out: &W) {}
}

struct NoObservation;
impl<W> EncodeObservation<W> for NoObservation {}

/// Positions and structural dimensions from a successful encoder walk, not
/// schema admission. Selected root values are excluded from the dimensions;
/// the root itself is included. This owns only fixed-size bookkeeping.
pub(crate) struct CanonicalRootLayout<const N: usize> {
    pub(crate) ranges: [Option<std::ops::Range<usize>>; N],
    pub(crate) unchanged_nodes: usize,
    pub(crate) unchanged_depth: usize,
}

struct RootObservation<'a, const N: usize> {
    names: [&'a str; N],
    layout: CanonicalRootLayout<N>,
    excluded: bool,
}

impl<const N: usize> EncodeObservation<BoundedBytes> for RootObservation<'_, N> {
    fn node(&mut self, depth: usize) {
        if !self.excluded {
            // Called only after the existing node/depth checks and decrement.
            // This subset count cannot exceed the already consumed node budget;
            // depth is likewise already checked, so neither can overflow.
            self.layout.unchanged_nodes += 1;
            self.layout.unchanged_depth = self.layout.unchanged_depth.max(depth);
        }
    }

    fn root_field_start(&mut self, name: &str, out: &BoundedBytes) {
        self.excluded = false;
        for (selected, range) in self.names.iter().zip(&mut self.layout.ranges) {
            if *selected == name {
                *range = Some(out.bytes.len()..out.bytes.len());
                self.excluded = true;
            }
        }
    }

    fn root_field_end(&mut self, name: &str, out: &BoundedBytes) {
        for (selected, range) in self.names.iter().zip(&mut self.layout.ranges) {
            if *selected == name {
                // Start always precedes end on a successful value encoding.
                if let Some(range) = range {
                    range.end = out.bytes.len();
                }
            }
        }
        self.excluded = false;
    }
}

fn encode<W: Write, O: EncodeObservation<W>>(
    value: &Value,
    out: &mut W,
    limits: Limits,
    depth: usize,
    left: &mut usize,
    observation: &mut O,
) -> Result<(), Error> {
    if depth > limits.depth || *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *left -= 1;
    observation.admit(value)?;
    observation.node(depth);
    let write =
        |out: &mut W, bytes: &[u8]| out.write_all(bytes).map_err(|_| Error("RESOURCE_LIMIT"));
    match value {
        Value::Array(items) => {
            write(out, b"[")?;
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    write(out, b",")?;
                }
                encode(item, out, limits, depth + 1, left, observation)?;
            }
            write(out, b"]")
        }
        Value::Object(map) => encode_object(
            map.iter().map(|(key, value)| (key.as_str(), value)),
            out,
            limits,
            depth,
            left,
            observation,
        ),
        Value::Number(number) => {
            if !(valid_structural_number(number) || O::SIGNED_I64 && number.is_i64()) {
                return Err(Error("INVALID_STRUCTURAL_NUMBER"));
            }
            serde_json::to_writer(out, number).map_err(|_| Error("RESOURCE_LIMIT"))
        }
        _ => serde_json::to_writer(out, value).map_err(|_| Error("RESOURCE_LIMIT")),
    }
}

fn encode_object<'a, W: Write, O: EncodeObservation<W>>(
    fields: impl ExactSizeIterator<Item = (&'a str, &'a Value)>,
    out: &mut W,
    limits: Limits,
    depth: usize,
    left: &mut usize,
    observation: &mut O,
) -> Result<(), Error> {
    if fields.len() > *left {
        return Err(Error("RESOURCE_LIMIT"));
    }
    observation.object(fields.len())?;
    #[cfg(test)]
    SORTING_SCRATCH.with(|count| count.set(count.get() + 1));
    let mut entries: Vec<_> = fields.collect();
    for (key, _) in &entries {
        observation.key(key)?;
    }
    entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
    if entries.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(Error("INVALID_CANONICAL_OBJECT"));
    }
    out.write_all(b"{").map_err(|_| Error("RESOURCE_LIMIT"))?;
    for (index, (key, value)) in entries.into_iter().enumerate() {
        if index != 0 {
            out.write_all(b",").map_err(|_| Error("RESOURCE_LIMIT"))?;
        }
        serde_json::to_writer(&mut *out, key).map_err(|_| Error("RESOURCE_LIMIT"))?;
        out.write_all(b":").map_err(|_| Error("RESOURCE_LIMIT"))?;
        if depth == 0 {
            observation.root_field_start(key, out);
        }
        encode(value, out, limits, depth + 1, left, observation)?;
        if depth == 0 {
            observation.root_field_end(key, out);
        }
    }
    out.write_all(b"}").map_err(|_| Error("RESOURCE_LIMIT"))
}

pub fn canonical(value: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
    canonical_observed(value, limits, &mut NoObservation)
}

/// Canonical encoding for typed result-bundle data, without changing the
/// structural integer range of generic identities and records.
pub(crate) fn canonical_with_signed_i64(value: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
    struct SignedIntegers;
    impl EncodeObservation<BoundedBytes> for SignedIntegers {
        const SIGNED_I64: bool = true;
    }
    canonical_observed(value, limits, &mut SignedIntegers)
}

/// Archive composition hook. Existing callers retain their original encoder and
/// error order; this variant admits each node/text and sorting scratch before use.
/// Units are nodes + object entries + decoded key/string bytes, as in
/// CanonicalMeasurement. Object sorting uses the existing bounded encoder scratch;
/// this is a work proxy, not CPU instructions or allocator/RSS accounting.
pub(crate) fn canonical_with_meter(
    value: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    struct Meter<'a, F>(&'a mut F);
    impl<F: FnMut(usize) -> Result<(), Error>> EncodeObservation<BoundedBytes> for Meter<'_, F> {
        fn admit(&mut self, value: &Value) -> Result<(), Error> {
            (self.0)(1 + value.as_str().map(str::len).unwrap_or(0))
        }
        fn object(&mut self, fields: usize) -> Result<(), Error> {
            (self.0)(fields)
        }
        fn key(&mut self, key: &str) -> Result<(), Error> {
            (self.0)(key.len())
        }
    }
    canonical_observed(value, limits, &mut Meter(charge))
}

pub(crate) fn content_id_with_meter(
    domain: &str,
    payload: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<String, Error> {
    if !CONTENT_DOMAINS.contains(&domain) {
        return Err(Error("UNKNOWN_IDENTITY_DOMAIN"));
    }
    let body = canonical_with_meter(payload, limits, charge)?;
    charge(body.len())?;
    content_id_for_canonical_body(domain, &body)
}

/// Pre-admit one owned Value clone without allocating proportional scratch. The
/// two node/entry visits cover this admission walk and the clone; byte units cover
/// the copied strings/keys. Called before json!/selected_scalar_owner clones.
pub(crate) fn admit_value_copy(
    value: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    charge(2)?;
    match value {
        Value::String(text) => charge(text.len())?,
        Value::Array(items) => {
            for item in items {
                admit_value_copy(item, charge)?;
            }
        }
        Value::Object(items) => {
            for (key, item) in items {
                charge(key.len().checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?)?;
                admit_value_copy(item, charge)?;
            }
        }
        _ => (),
    }
    Ok(())
}

/// Observe selected root ranges during the original canonical emission, without
/// a subsequent parse, inspection, subtree walk, or second task representation.
pub(crate) fn canonical_with_root_layout<const N: usize>(
    value: &Value,
    limits: Limits,
    names: [&str; N],
) -> Result<(Vec<u8>, CanonicalRootLayout<N>), Error> {
    let mut observation = RootObservation {
        names,
        layout: CanonicalRootLayout {
            ranges: std::array::from_fn(|_| None),
            unchanged_nodes: 0,
            unchanged_depth: 0,
        },
        excluded: false,
    };
    let bytes = canonical_observed(value, limits, &mut observation)?;
    Ok((bytes, observation.layout))
}

fn canonical_observed(
    value: &Value,
    limits: Limits,
    observation: &mut impl EncodeObservation<BoundedBytes>,
) -> Result<Vec<u8>, Error> {
    #[cfg(test)]
    CANONICAL_ENCODINGS.with(|count| count.set(count.get() + 1));
    limits.validate()?;
    let mut out = BoundedBytes {
        bytes: Vec::new(),
        maximum: limits.bytes,
    };
    let mut left = limits.nodes;
    encode(value, &mut out, limits, 0, &mut left, observation)?;
    Ok(out.bytes)
}

/// Compare the complete canonical encoding without retaining an output buffer.
///
/// A mismatch does not stop validation: encoder errors and limits have exactly
/// the same priority as `canonical`. The supplied bytes need not be valid JSON;
/// equality establishes encoding equality only, not record or native authority.
/// Existing encoder sorting scratch and ordinary diagnostics remain allocated.
pub fn canonical_matches(value: &Value, expected: &[u8], limits: Limits) -> Result<bool, Error> {
    limits.validate()?;
    let mut out = CanonicalComparison {
        count: BoundedCount {
            bytes: 0,
            maximum: limits.bytes,
        },
        expected,
        matches: true,
    };
    let mut left = limits.nodes;
    encode(value, &mut out, limits, 0, &mut left, &mut NoObservation)?;
    Ok(out.matches && out.count.bytes == expected.len())
}

struct CanonicalComparison<'a> {
    count: BoundedCount,
    expected: &'a [u8],
    matches: bool,
}

impl Write for CanonicalComparison<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let start = self.count.bytes;
        let written = self.count.write(bytes)?;
        self.matches &= self.expected.get(start..self.count.bytes) == Some(bytes);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Count canonical bytes without retaining the output. Successful direct walks
/// need no sorting vectors or punctuation writes. A failed walk replays the
/// original encoder once to preserve its exact errors (and sorting allocations).
/// A size is not canonical data or identity authority.
pub fn canonical_size(value: &Value, limits: Limits) -> Result<usize, Error> {
    Ok(canonical_measure(value, limits)?.bytes())
}

/// Validated sizing statistics, not canonical data, identity or native authority.
/// Work counts nodes + object entries + decoded UTF-8 key/string bytes. By
/// structural induction this is at most canonical bytes: each scalar has at
/// least one byte, strings include their decoded bytes, and container framing
/// covers its node and each object's entry in addition to keys/children.
/// This linear work proxy is not a measurement of CPU time.
pub struct CanonicalMeasurement {
    bytes: usize,
    work_units: usize,
}

impl CanonicalMeasurement {
    /// Exact length of the validated canonical encoding.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Linear sizing-work proxy, conservatively bounded by canonical bytes.
    pub fn work_units(&self) -> usize {
        self.work_units
    }
}

/// Validate and measure without retaining canonical data. Successful direct walks
/// avoid sorting and container punctuation writes. Failures replay the original
/// encoder after recursive frames unwind, preserving its exact error priority.
pub fn canonical_measure(value: &Value, limits: Limits) -> Result<CanonicalMeasurement, Error> {
    limits.validate()?;
    let mut walk = MeasurementWalk {
        out: BoundedCount {
            bytes: 0,
            maximum: limits.bytes,
        },
        left: limits.nodes,
        work_units: 0,
    };
    if walk.visit(value, limits, 0).is_ok() {
        return Ok(CanonicalMeasurement {
            bytes: walk.out.bytes,
            work_units: walk.work_units,
        });
    }
    // All fast recursive frames have unwound. Unsorted iteration and arithmetic
    // framing can fail in a different order; only the unchanged encoder decides
    // the error. No meter callback/refusal gate intervenes. Defensive success
    // uses the old conservative byte debit, not an unproved fast certificate.
    let bytes = count_via_encoder(value, limits)?;
    Ok(CanonicalMeasurement {
        bytes,
        work_units: bytes,
    })
}

struct MeasurementWalk {
    out: BoundedCount,
    left: usize,
    work_units: usize,
}

impl MeasurementWalk {
    fn add_bytes(&mut self, bytes: usize) -> Result<(), Error> {
        if bytes > self.out.maximum - self.out.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.out.bytes += bytes;
        Ok(())
    }

    fn add_work(&mut self, units: usize) -> Result<(), Error> {
        self.work_units = self
            .work_units
            .checked_add(units)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }

    fn text(&mut self, text: &str) -> Result<(), Error> {
        // serde may scan the entire string before its first failed write. Avoid
        // an extra unbounded scan of an oversized preexisting caller string.
        let lower_bound = text.len().checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?;
        if lower_bound > self.out.maximum - self.out.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.add_work(text.len())?;
        serde_json::to_writer(&mut self.out, text).map_err(|_| Error("RESOURCE_LIMIT"))
    }

    fn visit(&mut self, value: &Value, limits: Limits, depth: usize) -> Result<(), Error> {
        if depth > limits.depth || self.left == 0 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.left -= 1;
        self.add_work(1)?;
        match value {
            Value::Array(items) => {
                let framing = 2_usize
                    .checked_add(items.len().saturating_sub(1))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                self.add_bytes(framing)?;
                for item in items {
                    self.visit(item, limits, depth + 1)?;
                }
                Ok(())
            }
            Value::Object(map) => {
                if map.len() > self.left {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let framing = 2_usize
                    .checked_add(map.len())
                    .and_then(|n| n.checked_add(map.len().saturating_sub(1)))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                self.add_bytes(framing)?;
                self.add_work(map.len())?;
                // Encoded length is independent of UTF-16 canonical ordering.
                for (key, child) in map {
                    self.text(key)?;
                    self.visit(child, limits, depth + 1)?;
                }
                Ok(())
            }
            Value::String(text) => self.text(text),
            Value::Number(number) => {
                if !valid_structural_number(number) {
                    return Err(Error("INVALID_STRUCTURAL_NUMBER"));
                }
                serde_json::to_writer(&mut self.out, number).map_err(|_| Error("RESOURCE_LIMIT"))
            }
            _ => serde_json::to_writer(&mut self.out, value).map_err(|_| Error("RESOURCE_LIMIT")),
        }
    }
}

// The caller has already validated limits. Also the parity oracle for private
// tests; never materializes the complete output, even on the error path.
fn count_via_encoder(value: &Value, limits: Limits) -> Result<usize, Error> {
    #[cfg(test)]
    ENCODER_COUNTS.with(|count| count.set(count.get() + 1));
    let mut out = BoundedCount {
        bytes: 0,
        maximum: limits.bytes,
    };
    let mut left = limits.nodes;
    encode(value, &mut out, limits, 0, &mut left, &mut NoObservation)?;
    Ok(out.bytes)
}

/// A bounded canonical encoding whose bytes cannot be mutated after validation.
/// This proves JSON encoding/limits only, not a domain's semantic record schema.
pub struct CanonicalValue {
    bytes: Vec<u8>,
}

impl CanonicalValue {
    /// Admit owned canonical bytes without constructing a decoded container graph.
    /// Like `new`, this establishes encoding/limits only, not record authority.
    pub fn from_canonical_bytes(bytes: Vec<u8>, limits: Limits) -> Result<Self, Error> {
        crate::json::validate_canonical(&bytes, limits)?;
        Ok(Self { bytes })
    }

    pub fn new(value: &Value, limits: Limits) -> Result<Self, Error> {
        Ok(Self {
            bytes: canonical(value, limits)?,
        })
    }

    /// Encode with pre-growth node/text/sorting admission into a caller-owned
    /// operation. Units match `CanonicalMeasurement`; encoding is not semantic
    /// record authority, and this produces exactly the same bytes as `new`.
    pub fn new_with_meter(
        value: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Ok(Self {
            bytes: canonical_with_meter(value, limits, charge)?,
        })
    }

    /// Encode a borrowed object without constructing a second owned JSON tree.
    /// Duplicate names refuse; limits and canonical ordering match `new`.
    /// Like `new`, this proves encoding only, never domain authority.
    pub fn from_object(fields: &[(&str, &Value)], limits: Limits) -> Result<Self, Error> {
        #[cfg(test)]
        CANONICAL_ENCODINGS.with(|count| count.set(count.get() + 1));
        limits.validate()?;
        let mut out = BoundedBytes {
            bytes: Vec::new(),
            maximum: limits.bytes,
        };
        let mut left = limits.nodes.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
        encode_object(
            fields.iter().copied(),
            &mut out,
            limits,
            0,
            &mut left,
            &mut NoObservation,
        )?;
        Ok(Self { bytes: out.bytes })
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Derive an identity from this already validated encoding, without encoding
    /// again. Domain separation and preimage framing match `content_id` exactly.
    pub fn content_id(&self, domain: &str) -> Result<String, Error> {
        if !CONTENT_DOMAINS.contains(&domain) {
            return Err(Error("UNKNOWN_IDENTITY_DOMAIN"));
        }
        content_id_for_canonical_body(domain, &self.bytes)
    }
}

pub fn content_id(domain: &str, payload: &Value, limits: Limits) -> Result<String, Error> {
    if !CONTENT_DOMAINS.contains(&domain) {
        return Err(Error("UNKNOWN_IDENTITY_DOMAIN"));
    }
    let body = canonical(payload, limits)?;
    content_id_for_canonical_body(domain, &body)
}

fn content_id_for_canonical_body(domain: &str, body: &[u8]) -> Result<String, Error> {
    let mut digest = Sha256::new();
    digest.update(b"localflow\0");
    digest.update(1_u16.to_be_bytes());
    digest.update(
        u16::try_from(domain.len())
            .map_err(|_| Error("RESOURCE_LIMIT"))?
            .to_be_bytes(),
    );
    digest.update(domain.as_bytes());
    digest.update(
        u64::try_from(body.len())
            .map_err(|_| Error("RESOURCE_LIMIT"))?
            .to_be_bytes(),
    );
    digest.update(body);
    Ok(format!("{domain}:sha256:{}", hex(&digest.finalize())))
}

#[cfg(test)]
thread_local! {
    static SORTING_SCRATCH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CANONICAL_ENCODINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static ENCODER_COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[test]
fn archive_object_work_refuses_before_sorting_scratch_allocation() {
    let input = serde_json::json!({"a":1,"b":2});
    let limits = Limits {
        bytes: 4096,
        nodes: 100,
        depth: 16,
        integer_digits: 128,
    };
    let before = SORTING_SCRATCH.with(|count| count.get());
    let mut remaining = 1usize; // Root admitted, object-entry scratch not admitted.
    assert_eq!(
        canonical_with_meter(&input, limits, &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        }),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(SORTING_SCRATCH.with(|count| count.get()), before);
}

pub fn normalized_identifiers(values: &[String], limits: Limits) -> Result<Vec<String>, Error> {
    limits.validate()?;
    if values.len() > limits.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    let mut bytes = 0_usize;
    for value in values {
        // NFC can expand some scalars; charge the produced bytes while streaming.
        let mut normalized = String::new();
        for scalar in value.nfc() {
            bytes = bytes
                .checked_add(scalar.len_utf8())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if bytes > limits.bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            if scalar.is_control() || matches!(scalar, '/' | '\\') {
                return Err(Error("INVALID_IDENTIFIER"));
            }
            normalized.push(scalar);
        }
        if normalized.is_empty() || normalized == "." || normalized == ".." {
            return Err(Error("INVALID_IDENTIFIER"));
        }
        if !seen.insert(normalized.clone()) {
            return Err(Error("IDENTIFIER_COLLISION"));
        }
        result.push(normalized);
    }
    Ok(result)
}

#[cfg(test)]
mod root_layout_tests {
    use super::*;
    use serde_json::json;

    // Frozen pre-observation encoder: real original sorting, writes, recursion,
    // structural-number checks and bounded sink, not an expected-debit stub.
    fn original_encode<W: Write>(
        value: &Value,
        out: &mut W,
        limits: Limits,
        depth: usize,
        left: &mut usize,
    ) -> Result<(), Error> {
        if depth > limits.depth || *left == 0 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        *left -= 1;
        let write =
            |out: &mut W, bytes: &[u8]| out.write_all(bytes).map_err(|_| Error("RESOURCE_LIMIT"));
        match value {
            Value::Array(items) => {
                write(out, b"[")?;
                for (index, item) in items.iter().enumerate() {
                    if index != 0 {
                        write(out, b",")?;
                    }
                    original_encode(item, out, limits, depth + 1, left)?;
                }
                write(out, b"]")
            }
            Value::Object(map) => {
                if map.len() > *left {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let mut entries: Vec<_> = map.iter().map(|(k, v)| (k.as_str(), v)).collect();
                entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
                if entries.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                    return Err(Error("INVALID_CANONICAL_OBJECT"));
                }
                write(out, b"{")?;
                for (index, (key, value)) in entries.into_iter().enumerate() {
                    if index != 0 {
                        write(out, b",")?;
                    }
                    serde_json::to_writer(&mut *out, key).map_err(|_| Error("RESOURCE_LIMIT"))?;
                    write(out, b":")?;
                    original_encode(value, out, limits, depth + 1, left)?;
                }
                write(out, b"}")
            }
            Value::Number(number) => {
                if !valid_structural_number(number) {
                    return Err(Error("INVALID_STRUCTURAL_NUMBER"));
                }
                serde_json::to_writer(out, number).map_err(|_| Error("RESOURCE_LIMIT"))
            }
            _ => serde_json::to_writer(out, value).map_err(|_| Error("RESOURCE_LIMIT")),
        }
    }

    fn original(value: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
        limits.validate()?;
        let mut out = BoundedBytes {
            bytes: Vec::new(),
            maximum: limits.bytes,
        };
        let mut left = limits.nodes;
        original_encode(value, &mut out, limits, 0, &mut left)?;
        Ok(out.bytes)
    }

    fn dimensions(value: &Value, depth: usize) -> (usize, usize) {
        let mut result = (1, depth);
        let children: Vec<_> = match value {
            Value::Object(fields) => fields.values().collect(),
            Value::Array(items) => items.iter().collect(),
            _ => vec![],
        };
        for child in children {
            let (nodes, depth) = dimensions(child, depth + 1);
            result.0 += nodes;
            result.1 = result.1.max(depth);
        }
        result
    }

    #[test]
    fn observed_encoder_preserves_original_bytes_errors_and_bounds() {
        assert_eq!(std::mem::size_of::<NoObservation>(), 0);
        let limits = Limits {
            bytes: 10000,
            nodes: 1000,
            depth: 64,
            integer_digits: 20,
        };
        for value in [
            Value::Null,
            json!([]),
            json!({}),
            json!({"\u{e000}":"escaped\"\\\n雪😀","\u{10000}":[{},[1,true]],"bindings":{"path":[1,2]},"path":"groupe\u{301}/雪\""}),
            json!({"bindings":[],"path":null,"kept":{"bindings":{"path":false}}}),
            json!({"bindings":{"bad":1.5},"path":"text","zz":true}),
            json!({"before":9_007_199_254_740_992u64,"path":null}),
            json!({"bindings":[{"nested":-9_007_199_254_740_992i64}]}),
            json!({"path":"quoted\"\\\n","zz":9_007_199_254_740_991u64}),
        ] {
            let baseline = original(&value, limits);
            let length = baseline.as_ref().map(Vec::len).unwrap_or(100);
            let (nodes, depth) = dimensions(&value, 0);
            let mut offers = vec![limits];
            for bytes in [0, 1, length.saturating_sub(1), length, length + 1] {
                offers.push(Limits { bytes, ..limits });
            }
            for count in [0, 1, nodes.saturating_sub(1), nodes, nodes + 1] {
                offers.push(Limits {
                    nodes: count,
                    ..limits
                });
            }
            for d in [0, 1, depth.saturating_sub(1), depth, depth + 1, 65] {
                offers.push(Limits { depth: d, ..limits });
            }
            for digits in [0, 1, 20] {
                offers.push(Limits {
                    integer_digits: digits,
                    ..limits
                });
            }
            // Earlier sink/work refusal must still precede an invalid late number.
            for bytes in [1, 8, 32] {
                for nodes in [1, 2, 4] {
                    offers.push(Limits {
                        bytes,
                        nodes,
                        depth: 1,
                        ..limits
                    });
                }
            }
            for offer in offers {
                let expected = original(&value, offer);
                assert_eq!(canonical(&value, offer), expected);
                assert_eq!(
                    canonical_with_root_layout(&value, offer, ["bindings", "path"])
                        .map(|(raw, _)| raw),
                    expected
                );
            }
        }
    }

    #[test]
    fn root_layout_counts_exact_structure_and_only_selected_root_ranges() {
        let limits = Limits {
            bytes: 10000,
            nodes: 1000,
            depth: 64,
            integer_digits: 20,
        };
        let value = json!({"\u{e000}":"\"\\\n雪😀","\u{10000}":[{},[1,true]],
            "bindings":{"path":[1,{"deep":[false]}]},"path":"groupe\u{301}/雪\"",
            "keep":{"bindings":[[null]],"path":[1,2,3]}});
        let (raw, layout) =
            canonical_with_root_layout(&value, limits, ["bindings", "path", "missing", "bindings"])
                .unwrap();
        assert_eq!(raw, original(&value, limits).unwrap());
        for (name, range) in ["bindings", "path", "missing", "bindings"]
            .iter()
            .zip(&layout.ranges)
        {
            match value.get(name) {
                Some(field) => assert_eq!(
                    &raw[range.clone().unwrap()],
                    original(field, limits).unwrap()
                ),
                None => assert!(range.is_none()),
            }
        }
        let mut nodes = 1;
        let mut depth = 0;
        for (name, field) in value.as_object().unwrap() {
            if name != "bindings" && name != "path" {
                let (n, d) = dimensions(field, 1);
                nodes += n;
                depth = depth.max(d);
            }
        }
        assert_eq!(layout.unchanged_nodes, nodes);
        assert_eq!(layout.unchanged_depth, depth);
        let (_, all) = canonical_with_root_layout(&value, limits, []).unwrap();
        assert_eq!(
            (all.unchanged_nodes, all.unchanged_depth),
            dimensions(&value, 0)
        );
        let (_, selected) = canonical_with_root_layout(
            &json!({"bindings":[[[null]]],"path":"x"}),
            limits,
            ["bindings", "path"],
        )
        .unwrap();
        assert_eq!((selected.unchanged_nodes, selected.unchanged_depth), (1, 0));
    }
}

#[cfg(test)]
mod canonical_value_tests {
    use super::*;

    #[test]
    fn counting_does_not_record_a_materialized_encoding() {
        let limits = Limits {
            bytes: 4096,
            nodes: 100,
            depth: 8,
            integer_digits: 4096,
        };
        let value = serde_json::json!({"escaped":"\\\"\n","null":null,"unicode":"é"});
        let expected = canonical(&value, limits).unwrap().len();
        CANONICAL_ENCODINGS.with(std::cell::Cell::take);
        ENCODER_COUNTS.with(std::cell::Cell::take);
        assert_eq!(canonical_size(&value, limits), Ok(expected));
        assert_eq!(CANONICAL_ENCODINGS.with(std::cell::Cell::take), 0);
        assert_eq!(ENCODER_COUNTS.with(std::cell::Cell::take), 0);
    }

    #[test]
    fn measured_work_is_nodes_entries_and_decoded_text_bounded_by_bytes() {
        fn components(value: &Value) -> (usize, usize, usize) {
            let mut counts = (1, 0, 0);
            let mut child = |value| {
                let (nodes, entries, text) = components(value);
                counts.0 += nodes;
                counts.1 += entries;
                counts.2 += text;
            };
            match value {
                Value::Array(items) => items.iter().for_each(&mut child),
                Value::Object(map) => {
                    map.values().for_each(&mut child);
                    counts.1 += map.len();
                    counts.2 += map.keys().map(String::len).sum::<usize>();
                }
                Value::String(text) => counts.2 += text.len(),
                _ => {}
            }
            counts
        }
        let limits = Limits {
            bytes: 1_048_576,
            nodes: 10_000,
            depth: 64,
            integer_digits: 4096,
        };
        let vectors: Value =
            serde_json::from_str(include_str!("../../../contracts/identity-vectors.json")).unwrap();
        let mut corpus: Vec<Value> = vectors["vectors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|vector| vector["input"].clone())
            .collect();
        corpus.extend([
            serde_json::json!({}),
            serde_json::json!([]),
            serde_json::json!([0, -9007199254740991_i64, 9007199254740991_u64]),
            serde_json::json!({"\u{e000}": "\"\\\n\u{0000}é😀".repeat(1024), "\u{10000}": []}),
        ]);
        for value in corpus {
            for value in [
                value.clone(),
                serde_json::json!({"mutation": [value, null, {}]}),
            ] {
                let bytes = count_via_encoder(&value, limits).unwrap();
                let (nodes, entries, text) = components(&value);
                ENCODER_COUNTS.with(std::cell::Cell::take);
                for quota in [limits.bytes, bytes] {
                    let measured = canonical_measure(
                        &value,
                        Limits {
                            bytes: quota,
                            ..limits
                        },
                    )
                    .unwrap();
                    assert_eq!(measured.bytes(), bytes);
                    assert_eq!(measured.work_units(), nodes + entries + text);
                    assert!(measured.work_units() <= measured.bytes());
                }
                assert_eq!(ENCODER_COUNTS.with(std::cell::Cell::take), 0);
            }
        }
    }

    #[test]
    fn failed_fast_walk_replays_encoder_once_and_oversized_text_is_not_scanned() {
        let limits = Limits {
            bytes: 1,
            nodes: 100,
            depth: 8,
            integer_digits: 4096,
        };
        ENCODER_COUNTS.with(std::cell::Cell::take);
        assert_eq!(
            canonical_size(&serde_json::json!([1.5]), limits),
            Err(Error("INVALID_STRUCTURAL_NUMBER"))
        );
        assert_eq!(ENCODER_COUNTS.with(std::cell::Cell::take), 1);
        assert!(
            canonical_size(
                &Value::Null,
                Limits {
                    integer_digits: 0,
                    ..limits
                }
            )
            .is_err()
        );
        assert_eq!(ENCODER_COUNTS.with(std::cell::Cell::take), 0);
        let mut walk = MeasurementWalk {
            out: BoundedCount {
                bytes: 0,
                maximum: 8,
            },
            left: 100,
            work_units: 0,
        };
        // The length lower bound refuses before work is added or serde writes.
        // This is the same helper for String values and object keys.
        for text in ["x".repeat(100_000), "\n\\é😀".repeat(10_000)] {
            assert_eq!(walk.text(&text), Err(Error("RESOURCE_LIMIT")));
            assert_eq!(walk.out.bytes, 0);
            assert_eq!(walk.work_units, 0);
        }
    }

    #[test]
    fn content_identity_reuses_one_validated_encoding() {
        let limits = Limits {
            bytes: 4096,
            nodes: 100,
            depth: 8,
            integer_digits: 4096,
        };
        let value = serde_json::json!({"escaped":"\\\"\n","null":null,"unicode":"é"});
        let expected: Vec<_> = CONTENT_DOMAINS
            .iter()
            .map(|domain| content_id(domain, &value, limits).unwrap())
            .collect();
        CANONICAL_ENCODINGS.with(std::cell::Cell::take);
        let encoded = CanonicalValue::new(&value, limits).unwrap();
        assert_eq!(CANONICAL_ENCODINGS.with(std::cell::Cell::take), 1);
        let address = encoded.as_bytes().as_ptr();
        for (domain, expected) in CONTENT_DOMAINS.iter().zip(&expected) {
            assert_eq!(&encoded.content_id(domain).unwrap(), expected);
            assert_eq!(encoded.as_bytes().as_ptr(), address);
        }
        assert_eq!(CANONICAL_ENCODINGS.with(std::cell::Cell::take), 0);
        let bytes = encoded.bytes;
        let address = bytes.as_ptr();
        let capacity = bytes.capacity();
        let admitted = CanonicalValue::from_canonical_bytes(bytes, limits).unwrap();
        assert_eq!(admitted.bytes.as_ptr(), address);
        assert_eq!(admitted.bytes.capacity(), capacity);
        for (domain, expected) in CONTENT_DOMAINS.iter().zip(&expected) {
            assert_eq!(&admitted.content_id(domain).unwrap(), expected);
        }
        for invalid in [b" null".as_slice(), b"{\"a\":0,\"a\":1}", b"[0,]", b"1.0"] {
            assert!(CanonicalValue::from_canonical_bytes(invalid.to_vec(), limits).is_err());
        }
        assert_eq!(
            CanonicalValue::from_canonical_bytes(b"null".to_vec(), Limits { bytes: 3, ..limits })
                .err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
}
