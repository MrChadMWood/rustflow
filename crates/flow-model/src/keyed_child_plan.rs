//! Bounded stock keyed child projection from an accepted ordinary JSON return.
//! This value neither accepts a producer outcome nor publishes native work.

use serde_json::Value;

use crate::{
    Error, Limits,
    artifact_ref::ArtifactRef,
    expansion::{KeyedRowContract, PreparedKeyedRow},
    identity, json,
    native_task::{Invocation, OutcomeStatus, Receipt, valid_digest, valid_key},
    ordinary_object::{CodecId, ObjectPlan},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};

/// The trusted caller looks up these values in native history. In particular,
/// the expected producer, commit, and output contract cannot come from the
/// artifact or from a worker's proposed completion.
pub struct AcceptedKeyedOutput<'a> {
    pub namespace: &'a str,
    pub producer: &'a Invocation,
    pub commit: &'a str,
    pub outputs: &'a ObjectPlan,
    pub receipt: &'a Receipt,
    /// A native failure may only have a digest and no bundle.
    pub bundle: Option<&'a ResultBundle>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct KeyedChild {
    task: String,
    row: PreparedKeyedRow,
}

impl KeyedChild {
    /// Native task key within the producer's run and revision.
    pub fn task(&self) -> &str {
        &self.task
    }

    pub fn row(&self) -> &PreparedKeyedRow {
        &self.row
    }
}

/// Complete projection, including the original receipt and artifact. Equal
/// child lists from different accepted outputs are not equal plans.
#[derive(Debug, PartialEq, Eq)]
pub struct KeyedChildPlan {
    template: String,
    receipt: Receipt,
    artifact: ArtifactRef,
    children: Vec<KeyedChild>,
}

impl KeyedChildPlan {
    /// `template` is the trusted declaration digest identifying one template
    /// within the run/revision, including its producer and row contract.
    /// `limits` bounds the decoded batch and the total canonical row and key
    /// bytes retained here. `max_rows` also bounds per-child metadata.
    pub fn prepare(
        template: &str,
        rows: &KeyedRowContract,
        accepted: AcceptedKeyedOutput<'_>,
        payload: &[u8],
        limits: Limits,
        max_rows: usize,
    ) -> Result<Self, Error> {
        limits.validate()?;
        if !valid_digest(template) || max_rows == 0 {
            return Err(Error("INVALID_KEYED_CHILD_PLAN"));
        }

        let completion = &accepted.receipt.completion;
        if !accepted.producer.is_valid()
            || !valid_key(accepted.commit)
            || !valid_digest(&completion.outcome)
            || completion.commit != accepted.commit
            || completion.fence.deployment.namespace != accepted.namespace
            || completion.fence.invocation != accepted.producer.id
        {
            return Err(Error("KEYED_PRODUCER_RECEIPT_MISMATCH"));
        }
        if completion.status != OutcomeStatus::Succeeded {
            return Err(Error("KEYED_PRODUCER_FAILED"));
        }
        let bundle = accepted.bundle.ok_or(Error("KEYED_PRODUCER_NO_BUNDLE"))?;
        if bundle.workspace() != accepted.namespace
            || completion.status != bundle.status()
            || completion.outcome != bundle.outcome_digest()
        {
            return Err(Error("KEYED_PRODUCER_RECEIPT_MISMATCH"));
        }

        if !accepted.outputs.is_valid()
            || accepted.outputs.digest() != accepted.producer.output_contract
        {
            return Err(Error("KEYED_PRODUCER_OUTPUT_CONTRACT"));
        }
        let Some(codec) = accepted.outputs.outputs.get(&accepted.producer.id.task) else {
            return Err(Error("KEYED_PRODUCER_OUTPUT_CONTRACT"));
        };
        if codec.id != CodecId::Json {
            return Err(Error("KEYED_PRODUCER_OUTPUT_CONTRACT"));
        }
        let ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(artifact)),
            outputs,
            checks,
        } = bundle.proposal()
        else {
            return Err(Error("KEYED_PRODUCER_OUTPUT_CONTRACT"));
        };
        if !outputs.is_empty() || !checks.is_empty() {
            return Err(Error("KEYED_PRODUCER_OUTPUT_CONTRACT"));
        }
        let size = u64::try_from(payload.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        if payload.len() > limits.bytes || size > codec.max_bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if size != artifact.byte_count() || identity::blob_digest(payload) != artifact.blob_digest()
        {
            return Err(Error("KEYED_PRODUCER_PAYLOAD_MISMATCH"));
        }

        let Value::Array(batch) = json::parse(payload, limits)? else {
            return Err(Error("INVALID_KEYED_ROWS"));
        };
        if batch.len() > max_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut children = Vec::with_capacity(batch.len());
        let mut remaining = limits.bytes;
        for value in batch {
            let row = rows.prepare(&value, &mut |_| Ok(()))?;
            remaining = remaining
                .checked_sub(row.canonical_row().len())
                .and_then(|left| left.checked_sub(row.canonical_key().len()))
                .ok_or(Error("RESOURCE_LIMIT"))?;

            // The template digest has fixed length; the complete suffix is
            // the canonical key. Neither enumeration position nor data bytes
            // other than the key enter the child identity.
            let mut hash = identity::BlobHasher::default();
            hash.update(b"rustflow/native/keyed-child/v1\0")?;
            hash.update(template.as_bytes())?;
            hash.update(row.canonical_key())?;
            children.push(KeyedChild {
                task: format!("map-v1:{}", hash.finish().0),
                row,
            });
        }
        children.sort_unstable_by(|a, b| a.row.canonical_key().cmp(b.row.canonical_key()));
        if children
            .windows(2)
            .any(|pair| pair[0].row.canonical_key() == pair[1].row.canonical_key())
        {
            return Err(Error("DUPLICATE_EXPANSION_KEY"));
        }
        Ok(Self {
            template: template.to_owned(),
            receipt: accepted.receipt.clone(),
            artifact: artifact.clone(),
            children,
        })
    }

    pub fn template(&self) -> &str {
        &self.template
    }

    pub fn receipt(&self) -> &Receipt {
        &self.receipt
    }

    pub fn artifact(&self) -> &ArtifactRef {
        &self.artifact
    }

    pub fn children(&self) -> &[KeyedChild] {
        &self.children
    }
}
