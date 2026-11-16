//! Checked portable claims. No native membership, historical reference or
//! cumulative row/inventory proof can be constructed from these getters alone.
use super::{content, digest, event, fields, text, unsigned};
use crate::{Error, Limits};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Debug)]
pub struct PriorSealReference {
    index: u64,
    seal_id: String,
    seal_intent: String,
    binding_sequence: u64,
}
impl PriorSealReference {
    pub fn index(&self) -> u64 {
        self.index
    }
    pub fn seal_id(&self) -> &str {
        &self.seal_id
    }
    pub fn seal_intent(&self) -> &str {
        &self.seal_intent
    }
    pub fn binding_sequence(&self) -> u64 {
        self.binding_sequence
    }
}

#[derive(Debug)]
pub struct CohortGeneration {
    plan_digest: String,
    index: u64,
    prior_seals: Vec<PriorSealReference>,
}
impl CohortGeneration {
    pub fn plan_digest(&self) -> &str {
        &self.plan_digest
    }
    pub fn index(&self) -> u64 {
        self.index
    }
    pub fn prior_seals(&self) -> &[PriorSealReference] {
        &self.prior_seals
    }
}

#[derive(Debug)]
pub struct ExpansionAggregate {
    candidate_count: u64,
    row_bytes: u64,
}
impl ExpansionAggregate {
    pub fn candidate_count(&self) -> u64 {
        self.candidate_count
    }
    pub fn row_bytes(&self) -> u64 {
        self.row_bytes
    }
}

pub(super) struct CohortMetadata {
    pub(super) generation: CohortGeneration,
    pub(super) aggregate: ExpansionAggregate,
}
impl CohortMetadata {
    pub(super) fn parse(
        payload: &Value,
        limits: Limits,
        current_candidates: u64,
        authored_minimum: u64,
        nodes: u64,
    ) -> Result<Self, Error> {
        let generation = &payload["generation"];
        fields(generation, &["plan_digest", "index", "prior_seals"])?;
        digest(&generation["plan_digest"])?;
        let index = number(&generation["index"], false, limits)?;
        let references = generation["prior_seals"]
            .as_array()
            .ok_or(Error("INVALID_EXPANSION_CONTRACT"))?;
        // The actual bounded JSON array determines allocation and iteration.
        // Never allocate/iterate from a caller's potentially enormous index.
        if u64::try_from(references.len()).map_err(|_| Error("RESOURCE_LIMIT"))? != index {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        let mut prior_seals = Vec::new();
        let mut ids = BTreeSet::new();
        let mut intents = BTreeSet::new();
        for (ordinal, reference) in references.iter().enumerate() {
            fields(
                reference,
                &["index", "seal_id", "seal_intent", "binding_sequence"],
            )?;
            let prior_index = number(&reference["index"], false, limits)?;
            if prior_index != u64::try_from(ordinal).map_err(|_| Error("RESOURCE_LIMIT"))? {
                return Err(Error("INVALID_EXPANSION_CONTRACT"));
            }
            content(&reference["seal_id"], "expansion")?;
            event(&reference["seal_intent"], "command")?;
            let seal_id = text(&reference["seal_id"])?;
            let seal_intent = text(&reference["seal_intent"])?;
            if !ids.insert(seal_id) || !intents.insert(seal_intent) {
                return Err(Error("INVALID_EXPANSION_CONTRACT"));
            }
            let binding_sequence = number(&reference["binding_sequence"], true, limits)?;
            prior_seals.push(PriorSealReference {
                index: prior_index,
                seal_id: seal_id.to_owned(),
                seal_intent: seal_intent.to_owned(),
                binding_sequence,
            });
        }
        let aggregate = &payload["aggregate"];
        fields(aggregate, &["candidate_count", "row_bytes"])?;
        let candidate_count = number(&aggregate["candidate_count"], false, limits)?;
        let row_bytes = number(&aggregate["row_bytes"], false, limits)?;
        if candidate_count < current_candidates
            || candidate_count
                .checked_add(authored_minimum)
                .ok_or(Error("RESOURCE_LIMIT"))?
                > nodes
        {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        Ok(Self {
            generation: CohortGeneration {
                plan_digest: text(&generation["plan_digest"])?.to_owned(),
                index,
                prior_seals,
            },
            aggregate: ExpansionAggregate {
                candidate_count,
                row_bytes,
            },
        })
    }
}

fn number(value: &Value, positive: bool, limits: Limits) -> Result<u64, Error> {
    let n = unsigned(value, positive)?;
    if text(value)?.len() > limits.integer_digits {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(n)
}
