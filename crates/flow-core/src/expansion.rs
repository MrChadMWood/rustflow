//! Finite source-position preflight, not a sealed manifest or launch permit.
//!
//! Native callers must still authenticate inputs, validate every business key,
//! effect/input binding and complete manifest, durably seal it, and use the
//! existing admission path. No rows, outputs or task bodies are executed here.
use flow_model::{Error, Limits, value};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpansionBounds {
    max_inputs: usize,
    max_rows: usize,
}

impl ExpansionBounds {
    /// Both capacities are positive; zero is never an unlimited sentinel.
    /// They are ceilings, not a guarantee that allocation will succeed.
    pub fn new(max_inputs: usize, max_rows: usize) -> Result<Self, Error> {
        if max_inputs == 0 || max_rows == 0 {
            return Err(Error("INVALID_EXPANSION_BOUNDS"));
        }
        Ok(Self {
            max_inputs,
            max_rows,
        })
    }
}

/// Explicit admitted D03 value for longest-zip padding. Tagged null is a value;
/// absent configuration or raw JSON null cannot masquerade as that value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FillValue {
    canonical: Vec<u8>,
}

impl FillValue {
    pub fn new(candidate: &Value, limits: Limits) -> Result<Self, Error> {
        Ok(Self {
            canonical: value::canonical_bytes(candidate, limits)?,
        })
    }
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZipPolicy {
    Strict,
    Shortest,
    Longest(FillValue),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourcePosition {
    /// Index into the source corresponding to this position's row slot.
    Input(usize),
    /// Use the explicitly validated longest-zip fill value for this slot.
    Fill,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Kind {
    Map,
    Product,
    Zip(ZipPolicy),
}

/// Stores only source lengths, never all materialized rows. Product order is
/// declared-source order with the rightmost input varying fastest. Business-key
/// identity and collection order digests remain separate sealing obligations.
/// Cardinalities are process-local usize values, not a persisted wire contract;
/// source-count admission and checked portable conversions belong to the caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpansionLayout {
    kind: Kind,
    lengths: Vec<usize>,
    cardinality: usize,
}

impl ExpansionLayout {
    pub fn map(length: usize, bounds: ExpansionBounds) -> Result<Self, Error> {
        Self::prepare(Kind::Map, &[length], bounds, &mut |_| Ok(()))
    }
    pub fn product(lengths: &[usize], bounds: ExpansionBounds) -> Result<Self, Error> {
        Self::product_with_meter(lengths, bounds, &mut |_| Ok(()))
    }
    pub fn product_with_meter(
        lengths: &[usize],
        bounds: ExpansionBounds,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::prepare(Kind::Product, lengths, bounds, charge)
    }
    pub fn zip(
        lengths: &[usize],
        policy: ZipPolicy,
        bounds: ExpansionBounds,
    ) -> Result<Self, Error> {
        Self::zip_with_meter(lengths, policy, bounds, &mut |_| Ok(()))
    }
    pub fn zip_with_meter(
        lengths: &[usize],
        policy: ZipPolicy,
        bounds: ExpansionBounds,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::prepare(Kind::Zip(policy), lengths, bounds, charge)
    }
    fn prepare(
        kind: Kind,
        lengths: &[usize],
        bounds: ExpansionBounds,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        if lengths.is_empty() {
            return Err(Error("INVALID_EXPANSION_INPUTS"));
        }
        if lengths.len() > bounds.max_inputs {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut minimum = usize::MAX;
        let mut maximum = 0;
        let mut product = Some(1usize);
        let product_kind = matches!(&kind, Kind::Product);
        let mut empty = false;
        for &length in lengths {
            charge(1)?;
            minimum = minimum.min(length);
            maximum = maximum.max(length);
            empty |= length == 0;
            if product_kind {
                product = product.and_then(|count| count.checked_mul(length));
            }
        }
        let cardinality = match &kind {
            Kind::Map => maximum,
            Kind::Product if empty => 0,
            Kind::Product => product.ok_or(Error("RESOURCE_LIMIT"))?,
            Kind::Zip(ZipPolicy::Strict) if minimum != maximum => {
                return Err(Error("ZIP_LENGTH_MISMATCH"));
            }
            Kind::Zip(ZipPolicy::Strict | ZipPolicy::Shortest) => minimum,
            Kind::Zip(ZipPolicy::Longest(_)) => maximum,
        };
        if cardinality > bounds.max_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        charge(lengths.len())?; // One bounded source-length copy, not one row per result.
        Ok(Self {
            kind,
            lengths: lengths.to_vec(),
            cardinality,
        })
    }
    pub fn cardinality(&self) -> usize {
        self.cardinality
    }
    pub fn input_lengths(&self) -> &[usize] {
        &self.lengths
    }
    pub fn fill(&self) -> Option<&FillValue> {
        match &self.kind {
            Kind::Zip(ZipPolicy::Longest(fill)) => Some(fill),
            _ => None,
        }
    }
    pub fn row(&self, position: usize) -> Result<Vec<SourcePosition>, Error> {
        self.row_with_meter(position, &mut |_| Ok(()))
    }
    /// One bounded arity-sized result, with each source classified before use.
    /// An error returns no partial row and never changes the layout or sources.
    pub fn row_with_meter(
        &self,
        position: usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Vec<SourcePosition>, Error> {
        if position >= self.cardinality {
            return Err(Error("EXPANSION_POSITION_OUT_OF_RANGE"));
        }
        charge(self.lengths.len())?;
        let mut row = Vec::with_capacity(self.lengths.len());
        if self.kind == Kind::Product {
            let mut ordinal = position;
            let mut stride = self.cardinality;
            for &length in &self.lengths {
                charge(1)?;
                // Nonzero cardinality proves every product factor is nonzero.
                stride /= length;
                row.push(SourcePosition::Input(ordinal / stride));
                ordinal %= stride;
            }
        } else {
            for &length in &self.lengths {
                charge(1)?;
                row.push(if position < length {
                    SourcePosition::Input(position)
                } else {
                    SourcePosition::Fill
                });
            }
        }
        Ok(row)
    }
}
