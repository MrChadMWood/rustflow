//! Exact committed producer output -> private complete discovery preparation.
//! No observation/seal publication, scheduler mutation or admission authority.
use super::*;
use crate::expansion_spool::{KeyedRowsSummary, ValidatedKeyedRows};

/// Non-deserializable native preparation, not a durable seal or child permit.
/// ```compile_fail
/// let _: flow_store::PreparedKeyedDiscovery = serde_json::from_str("{}").unwrap();
/// ```
pub struct PreparedKeyedDiscovery {
    rows: ValidatedKeyedRows,
    producer: Value,
    inputs: Vec<String>,
    blob: artifacts::ExpansionBlobObservation,
    producer_proof: Option<std::sync::Arc<ProducerProof>>,
}

/// An explicit dependency of one preparation, never an operation-wide cache.
/// Its origin precedes the native completion proof, and no SQL mutation or
/// operation/profile change may intervene. Physical FILE validation is separate.
pub(super) struct ProducerProof {
    origin: std::sync::Arc<read_operation::CohortOrigin>,
    receipt: workflows::TaskReceipt,
}

impl PreparedKeyedDiscovery {
    pub(super) fn refresh(&self, context: &DiscoveryContext<'_>) -> Result<Self, Error> {
        let proof = self
            .producer_proof
            .as_ref()
            .filter(|proof| {
                proof
                    .origin
                    .check_profile(context.connection, context.profile)
                    .is_ok()
            })
            .cloned();
        context.prepare_with_proof(
            self.producer["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            self.producer["output_name"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            &self.inputs,
            proof,
            &mut |_| Ok(()),
        )
    }
    /// Private operation-local row reuse. The spool already proves complete
    /// uniqueness/order/content; keep the physical observation stable across
    /// candidate callbacks as well. This is never a later writer's permit.
    pub(super) fn visit_rows(
        &self,
        c: &Connection,
        root: &Root,
        validate: &mut impl FnMut(&Value) -> Result<(), Error>,
    ) -> Result<(), Error> {
        read_operation::native_phase(c, || self.blob.verify(root))?;
        for ordinal in 0..self.rows.summary().rows {
            let page = self.rows.page(ordinal, 1)?;
            if page.len() != 1 || page[0].source_ordinal() != ordinal {
                return Err(Error("CORRUPT_STORE"));
            }
            validate(page[0].value())?;
        }
        read_operation::native_phase(c, || self.blob.verify(root))
    }
    pub fn summary(&self) -> &KeyedRowsSummary {
        self.rows.summary()
    }
    pub(super) fn canonical_row_bytes(&self) -> usize {
        self.rows.canonical_row_bytes()
    }
    /// Authenticated immutable producer references, not caller-supplied claims.
    pub fn producer(&self) -> &Value {
        &self.producer
    }
    pub fn input_names(&self) -> &[String] {
        &self.inputs
    }
}

impl Store<'_> {
    pub fn prepare_keyed_discovery(
        &self,
        producer_command: &str,
        output: &str,
        inputs: &[String],
    ) -> Result<PreparedKeyedDiscovery, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            let prepared = DiscoveryContext {
                connection: &self.connection,
                profile: self.profile,
                root: &self.root,
            }
            .prepare_keyed_discovery(producer_command, output, inputs)?;
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            Ok(prepared)
        })();
        operation.finish(&self.connection, result)
    }
}

pub(super) struct DiscoveryContext<'a> {
    pub connection: &'a Connection,
    pub profile: &'a OperationalProfile,
    pub root: &'a Root,
}

impl DiscoveryContext<'_> {
    /// Read-only preparation from a successful exact producer command/output.
    /// Wire format `rustflow-keyed-rows-jsonl:1`: one strict JSON row per LF,
    /// including final LF; an existing zero-byte successful file is empty.
    pub(super) fn prepare_keyed_discovery(
        &self,
        producer_command: &str,
        output: &str,
        inputs: &[String],
    ) -> Result<PreparedKeyedDiscovery, Error> {
        self.prepare_validated(producer_command, output, inputs, &mut |_| Ok(()))
    }

    pub(super) fn prepare_validated(
        &self,
        producer_command: &str,
        output: &str,
        inputs: &[String],
        validate: &mut impl FnMut(&Value) -> Result<(), Error>,
    ) -> Result<PreparedKeyedDiscovery, Error> {
        self.prepare_with_proof(producer_command, output, inputs, None, validate)
    }

    pub(super) fn prepare_from_progress(
        &self,
        producer_command: &str,
        output: &str,
        inputs: &[String],
        origin: std::sync::Arc<read_operation::CohortOrigin>,
        receipt: read_operation::ReadValue,
    ) -> Result<PreparedKeyedDiscovery, Error> {
        self.prepare_from_receipt(
            producer_command,
            output,
            inputs,
            origin,
            workflows::TaskReceipt::Owned(receipt),
        )
    }

    pub(super) fn prepare_from_receipt(
        &self,
        producer_command: &str,
        output: &str,
        inputs: &[String],
        origin: std::sync::Arc<read_operation::CohortOrigin>,
        receipt: workflows::TaskReceipt,
    ) -> Result<PreparedKeyedDiscovery, Error> {
        origin.check_profile(self.connection, self.profile)?;
        let retained = receipt
            .encoded_bytes()?
            .checked_add(std::mem::size_of::<ProducerProof>())
            .and_then(|bytes| {
                bytes.checked_add(std::mem::size_of::<read_operation::CohortOrigin>())
            })
            .and_then(|bytes| bytes.checked_add(4 * std::mem::size_of::<usize>()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if retained > self.profile.limit("parser_memory_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        read_operation::step(self.connection, std::mem::size_of::<ProducerProof>())?;
        self.prepare_with_proof(
            producer_command,
            output,
            inputs,
            Some(std::sync::Arc::new(ProducerProof { origin, receipt })),
            &mut |_| Ok(()),
        )
    }

    fn prepare_with_proof(
        &self,
        producer_command: &str,
        output: &str,
        inputs: &[String],
        supplied: Option<std::sync::Arc<ProducerProof>>,
        validate: &mut impl FnMut(&Value) -> Result<(), Error>,
    ) -> Result<PreparedKeyedDiscovery, Error> {
        let operation = read_operation::Operation::begin(
            self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let prepared = (|| {
            flow_model::asset::identifier(output, self.profile.limits)?;
            let receipt = if let Some(proof) = &supplied {
                proof.origin.check_profile(self.connection, self.profile)?;
                if proof
                    .receipt
                    .read()?
                    .member("command_id")?
                    .ok_or(Error("CORRUPT_STORE"))?
                    .text(Error("CORRUPT_STORE"))?
                    != producer_command
                {
                    return Err(Error("CORRUPT_STORE"));
                }
                proof.receipt.clone()
            } else {
                workflows::TaskReceipt::Owned(
                    task_completions::read(self.connection, self.profile, producer_command)?
                        .ok_or(Error("EXPANSION_PRODUCER_INCOMPLETE"))?,
                )
            };
            let receipt = receipt.read()?;
            let field = |names: &[&str]| receipt.path(names)?.ok_or(Error("CORRUPT_STORE"));
            if !json::indexed_matches(receipt.member("execution")?, &object!("SUCCEEDED"))?
                || !json::indexed_matches(
                    receipt.member("required_outputs")?,
                    &object!("COMPLETE"),
                )?
            {
                return Err(Error("EXPANSION_PRODUCER_FAILED"));
            }
            let slot = receipt
                .path(&["outputs", output])?
                .ok_or(Error("EXPANSION_OUTPUT_MISSING"))?;
            if !json::indexed_matches(slot.member("presence")?, &object!("PRESENT"))?
                || !json::indexed_matches(
                    slot.path(&["result", "payload", "codec"])?,
                    &object!("file"),
                )?
            {
                return Err(Error("EXPANSION_FILE_OUTPUT_REQUIRED"));
            }
            let digest = field(&["outputs", output, "result", "payload", "blob_digest"])?
                .text(Error("CORRUPT_STORE"))?;
            let count = flow_model::worker::unsigned(
                &field(&["outputs", output, "result", "payload", "byte_count"])?
                    .text(Error("CORRUPT_STORE"))?,
            )?;
            // The artifact helper guards root/inode/metadata and exact identity
            // across this same streaming validation interval.
            let (rows, blob) = artifacts::with_expansion_blob(
                self.connection,
                self.root,
                self.profile,
                &digest,
                count,
                |file| {
                    let (rows, actual_digest, actual_count) =
                        crate::expansion_spool::KeyedRowsDraft::read_json_lines_validated(
                            self.profile,
                            inputs,
                            file,
                            read_operation::scratch_meter(self.connection)?,
                            validate,
                        )?;
                    if actual_digest != digest || actual_count != count {
                        return Err(Error("CORRUPT_ARTIFACT"));
                    }
                    Ok(rows)
                },
            )?;
            let producer = object!({"transport":"rustflow-keyed-rows-jsonl:1",
                "command_id":producer_command,"output_name":output,
                 "result_id":field(&["outputs", output, "result", "record_id"])?.text(Error("CORRUPT_STORE"))?,"blob_digest":digest,"byte_count":count.to_string(),
                 "completion_sequence":field(&["committed_sequence"])?.text(Error("CORRUPT_STORE"))?,
                 "incarnation":field(&["incarnation"])?.text(Error("CORRUPT_STORE"))?,"owner_generation":field(&["owner_generation"])?.text(Error("CORRUPT_STORE"))?,
                "profile_id":self.profile.profile_id});
            Ok(PreparedKeyedDiscovery {
                rows,
                producer,
                inputs: inputs.to_vec(),
                blob,
                producer_proof: supplied,
            })
        })();
        operation.finish(self.connection, prepared)
    }
}
