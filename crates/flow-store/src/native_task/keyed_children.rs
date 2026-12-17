//! Trusted stock SQLite admission from one exact, ordinary managed JSON return.

use super::*;
use crate::native_artifacts::LocalArtifacts;
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    expansion::KeyedRowContract,
    identity::blob_digest,
    keyed_child_plan::{AcceptedKeyedOutput, KeyedChildPlan},
    ordinary_object::{CodecId, ObjectPlan},
    preview_submission::PreviewSubmission,
    result_bundle::ResultBundle,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Instant};

pub(super) const SCHEMA: &str = include_str!("keyed_children.sql");
// Route bit above the ordinary SQLite format number. Stock files keep their
// original marker; a keyed file requires both this marker and the attachment.
pub(super) const VERSION: i32 = (1 << 16) | FORMAT_VERSION;
pub(super) const TASK_PREFIX: &str = "map-v1:";
const MAX_ROWS: usize = local_preview::MAX_TASKS as usize - 1;
const KEY_BYTES: usize = 256;
pub const MAX_KEYED_CHILD_BYTES: usize = 1024 * 1024;
const LIMITS: Limits = Limits {
    bytes: MAX_KEYED_CHILD_BYTES,
    depth: 32,
    nodes: 4096,
    integer_digits: 128,
};

/// The authored child executable key and its exact keyword arguments.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyedChildTemplate {
    task: String,
    inputs: Vec<String>,
}

impl KeyedChildTemplate {
    pub fn new(task: &str, mut inputs: Vec<String>) -> Result<Self> {
        inputs.sort_unstable();
        let template = Self {
            task: task.into(),
            inputs,
        };
        template.rows()?;
        Ok(template)
    }

    pub fn task(&self) -> &str {
        &self.task
    }

    pub fn inputs(&self) -> &[String] {
        &self.inputs
    }

    fn rows(&self) -> Result<KeyedRowContract> {
        require(
            valid_key(&self.task)
                && !self.task.starts_with(TASK_PREFIX)
                && self.inputs.len() <= flow_model::native_task::MAX_PREDECESSORS
                && self.inputs.iter().all(|name| valid_key(name))
                && self.inputs.windows(2).all(|pair| pair[0] < pair[1]),
        )?;
        KeyedRowContract::new(&self.inputs, KEY_BYTES, LIMITS).map_err(CommandError::Artifact)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    producer: Invocation,
    template: KeyedChildTemplate,
}

/// Canonical input row for a native child. `row` retains the decoded JSON
/// document's original key spelling; `key` is its NFC identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct KeyedChildBinding {
    pub invocation: InvocationId,
    pub key: String,
    pub row: String,
}

/// Immutable expansion result, including a successful empty expansion.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct KeyedChildSeal {
    pub template_digest: String,
    pub template_task: String,
    pub producer: Receipt,
    #[serde(serialize_with = "serialize_artifact")]
    pub artifact: ArtifactRef,
    pub children: Vec<KeyedChildBinding>,
}

/// Passive receipt and identity projection. Argument rows stay in the store.
#[derive(Serialize)]
pub struct KeyedChildInspection {
    pub template_digest: String,
    pub template_task: String,
    pub producer_task: String,
    pub producer_receipt: Option<Receipt>,
    pub children: Option<BTreeMap<String, String>>,
}

impl KeyedChildBinding {
    pub fn invocation_for(&self, producer: &Invocation) -> Invocation {
        Invocation {
            id: self.invocation.clone(),
            inputs: hash(
                b"rustflow/sqlite/keyed-child-input/v1\0",
                self.row.as_bytes(),
            ),
            ..producer.clone()
        }
    }
}

impl SqliteTaskStore {
    /// Install the authored template with its single, unconfigured root and
    /// retained JSON object plan, before a worker can claim the root.
    /// The trusted author pins executables through the ordinary graph revision.
    pub fn submit_local_keyed_child_plan(
        &mut self,
        producer: &Invocation,
        objects: &ObjectPlan,
        template: &KeyedChildTemplate,
    ) -> Result<String> {
        self.require_stock_keyed_children()?;
        let declaration = declaration(producer, template, objects)?;
        let (digest, bytes) = declaration.encode()?;
        let root = PreviewSubmission {
            invocation: producer,
            predecessors: &[],
            retry: None,
        };
        let (object_digest, object_bytes) =
            ordinary_object::validate_request(&self.deployment, &[root], objects)?;
        self.write(|tx, deployment| {
            local_preview::require_fresh(tx)?;
            super::ordinary_deferral::refuse_present(tx)?;
            Self::prepare_bound_submission(
                producer,
                None,
                &[],
                None,
                None,
                Some(placement::CompletionPin::FreshPreview(None)),
            )?(tx, deployment)?;
            ordinary_object::insert(tx, &producer.id.revision, &object_digest, &object_bytes)?;
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT INTO keyed_child_declaration VALUES (1, ?1, ?2)",
                params![digest, bytes],
            )?;
            tx.pragma_update(None, "user_version", VERSION)?;
            Ok(digest)
        })
    }

    /// Recheck authored authority on resume without changing the graph.
    pub fn verify_local_keyed_child_plan(
        &self,
        producer: &Invocation,
        objects: &ObjectPlan,
        template: &KeyedChildTemplate,
    ) -> Result<String> {
        self.require_stock_keyed_children()?;
        let (digest, _) = declaration(producer, template, objects)?.encode()?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        read_authority(&tx, &digest)?;
        tx.commit()?;
        Ok(digest)
    }

    /// Seal and admit the full keyed expansion. I/O and model preparation
    /// finish before taking the writer; the native pins are re-read inside it.
    /// A concurrent exact seal or a lost-reply replay reads original bindings.
    pub fn expand_local_keyed_children(
        &mut self,
        template_digest: &str,
        producer_receipt: &Receipt,
        artifacts: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<KeyedChildSeal> {
        self.require_stock_keyed_children()?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let source = Source::read(&tx, &self.deployment, template_digest, producer_receipt)?;
        let replay = source.replay(&tx)?;
        tx.commit()?;
        if let Some(seal) = replay {
            return Ok(seal);
        }

        let payload = artifacts
            .read_verified(&source.artifact, source.byte_limit, deadline)
            .map_err(CommandError::Artifact)?;
        let seal = source.prepare(&payload)?;
        self.publish_local_keyed_children(&source, seal, deadline)
    }

    fn publish_local_keyed_children(
        &mut self,
        source: &Source,
        seal: KeyedChildSeal,
        deadline: Instant,
    ) -> Result<KeyedChildSeal> {
        self.write(|tx, deployment| {
            let retained = Source::read(tx, deployment, &source.template_digest, &source.receipt)?;
            if source.artifact != retained.artifact {
                return Err(Rejection::Conflict.into());
            }
            if let Some(replay) = retained.replay(tx)? {
                return Ok(replay);
            }
            if Instant::now() >= deadline {
                return Err(CommandError::Artifact(flow_model::Error(
                    "ARTIFACT_DEADLINE",
                )));
            }
            retained.admit(tx, deployment, seal)
        })
    }

    /// Read a sealed expansion by the exact original receipt without CAS I/O.
    /// Before admission a valid accepted producer has no seal (`None`).
    pub fn lookup_local_keyed_children(
        &self,
        template_digest: &str,
        producer_receipt: &Receipt,
    ) -> Result<Option<KeyedChildSeal>> {
        self.require_stock_keyed_children()?;
        let tx = self.conn.unchecked_transaction()?;
        let source = Source::read(&tx, &self.deployment, template_digest, producer_receipt)?;
        let seal = source.replay(&tx)?;
        tx.commit()?;
        Ok(seal)
    }

    /// Select the only successful receipt eligible for this exact declaration.
    /// A pending, failed or held producer confers no expansion authority.
    pub fn expand_ready_local_keyed_children(
        &mut self,
        template_digest: &str,
        artifacts: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Option<KeyedChildSeal>> {
        let receipt = {
            self.require_stock_keyed_children()?;
            let tx = self.conn.unchecked_transaction()?;
            require_active(&tx, &self.deployment)?;
            let (retained, _) = read_authority(&tx, template_digest)?;
            producer_receipt(&tx, &self.deployment, &retained.producer.id)?
        };
        receipt
            .map(|receipt| {
                self.expand_local_keyed_children(template_digest, &receipt, artifacts, deadline)
            })
            .transpose()
    }

    /// One coherent passive task and expansion snapshot, without CAS I/O.
    pub fn inspect_local_keyed_children(
        &self,
    ) -> Result<Option<(Vec<local_preview::TaskSnapshot>, KeyedChildInspection)>> {
        let tx = self.conn.unchecked_transaction()?;
        if !present(&tx)? {
            return Ok(None);
        }
        self.require_stock_keyed_children()?;
        let digest = tx.query_row(
            "SELECT digest FROM keyed_child_declaration WHERE singleton = 1",
            [],
            |row| row.get::<_, String>(0),
        )?;
        let (retained, _) = read_authority(&tx, &digest)?;
        let id = &retained.producer.id;
        let receipt = producer_receipt(&tx, &self.deployment, id)?;
        let children = match &receipt {
            Some(receipt) => Source::read(&tx, &self.deployment, &digest, receipt)?
                .replay(&tx)?
                .map(|seal| {
                    seal.children
                        .into_iter()
                        .map(|child| (child.key, child.invocation.task))
                        .collect()
                }),
            None => None,
        };
        let (_, tasks, _) = Self::read_preview(&tx, Some((&self.deployment, None)), now(&tx)?)?;
        tx.commit()?;
        Ok(Some((
            tasks,
            KeyedChildInspection {
                template_digest: digest,
                template_task: retained.template.task,
                producer_task: id.task.clone(),
                producer_receipt: receipt,
                children,
            },
        )))
    }

    fn require_stock_keyed_children(&self) -> Result<()> {
        if !matches!(self.schema, NativeSchema::Configured)
            || self.deployment.namespace != local_preview::NAMESPACE
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

fn producer_receipt(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Option<Receipt>> {
    let commit: Option<String> = tx
        .query_row(
            "SELECT commit_id FROM accepted
             WHERE (run, revision, task) = (?1, ?2, ?3) AND succeeded = 1",
            params![id.run, id.revision, id.task],
            |row| row.get(0),
        )
        .optional()?;
    commit
        .map(|commit| lookup(tx, &deployment.namespace, &commit)?.ok_or(CommandError::Format))
        .transpose()
}

fn declaration(
    producer: &Invocation,
    template: &KeyedChildTemplate,
    objects: &ObjectPlan,
) -> Result<Declaration> {
    template.rows()?;
    require(
        producer.is_valid()
            && producer.id.run == local_preview::RUN
            && producer.id.revision == producer.definition
            && producer.id.task != template.task
            && !producer.id.task.starts_with(TASK_PREFIX)
            && producer.inputs == local_preview::input_bindings_digest(&BTreeMap::new())?
            && producer.loss_policy == LossPolicy::Hold
            && objects.is_valid()
            && producer.output_contract == objects.digest()
            && objects.outputs.len() == 1
            && objects
                .outputs
                .get(&producer.id.task)
                .is_some_and(|codec| codec.id == CodecId::Json),
    )?;
    Ok(Declaration {
        producer: producer.clone(),
        template: template.clone(),
    })
}

impl Declaration {
    fn encode(&self) -> Result<(String, Vec<u8>)> {
        let bytes = serde_json::to_vec(self).map_err(|_| CommandError::Format)?;
        let digest = hash(b"rustflow/sqlite/keyed-child-declaration/v1\0", &bytes);
        Ok((digest, bytes))
    }
}

pub(super) fn present(tx: &Connection) -> Result<bool> {
    Ok(tx.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))? == VERSION)
}

pub(super) fn attachment(tx: &Connection) -> Result<Option<String>> {
    // Recheck both witnesses in the caller's snapshot. In particular, an
    // already-open handle must not reinterpret an unmarked attachment as
    // ordinary when granting the first producer fence.
    let (marked, objects, tables): (bool, u32, u32) = tx.query_row(
        "SELECT (SELECT user_version = ?1 FROM pragma_user_version),
                count(*), count(*) FILTER (WHERE type = 'table')
         FROM main.sqlite_schema
         WHERE name IN ('keyed_child_declaration', 'keyed_child_binding', 'keyed_child_seal')",
        [VERSION],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    match (marked, objects, tables) {
        (false, 0, 0) => return Ok(None),
        (true, 3, 3) => {}
        _ => return Err(CommandError::Format),
    }
    let digest: Option<String> = tx
        .query_row(
            "SELECT digest FROM main.keyed_child_declaration WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    digest
        .filter(|digest| valid_digest(digest))
        .map(Some)
        .ok_or(CommandError::Format)
}

/// Claim reuses the bounded, metadata-only seal replay inside the writer. The
/// caller compares the resolved ordinary dependency to this original evidence
/// before beginning the attempt.
pub(super) fn claim_predecessor(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Option<PredecessorEvidence>> {
    let Some(digest) = attachment(tx)? else {
        if id.run == local_preview::RUN && id.task.starts_with(TASK_PREFIX) {
            return Err(CommandError::Format);
        }
        return Ok(None);
    };
    let (declaration, objects) = read_authority(tx, &digest)?;
    if declaration.producer.id == *id {
        return Ok(None);
    }
    let commit: String = tx
        .query_row(
            "SELECT commit_id FROM keyed_child_seal WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    let receipt = lookup(tx, &deployment.namespace, &commit)?.ok_or(CommandError::Format)?;
    let source = Source::from_authority(tx, deployment, &digest, &receipt, declaration, objects)?;
    let seal = source.replay(tx)?.ok_or(CommandError::Format)?;
    if !seal.children.iter().any(|child| child.invocation == *id) {
        return Err(CommandError::Format);
    }
    Ok(Some(PredecessorEvidence {
        task: source.declaration.producer.id.task,
        commit,
        outcome: receipt.completion.outcome,
    }))
}

fn read_authority(
    tx: &Connection,
    template_digest: &str,
) -> Result<(Declaration, ordinary_object::RetainedPlan)> {
    require(valid_digest(template_digest))?;
    if attachment(tx)?.as_deref() != Some(template_digest)
        || !preview_retry::unconfigured_route(tx)?
    {
        return Err(Rejection::Conflict.into());
    }
    let (digest, bytes): (String, Vec<u8>) = tx.query_row(
        "SELECT digest, declaration FROM keyed_child_declaration WHERE singleton = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if digest != template_digest {
        return Err(Rejection::Conflict.into());
    }
    let retained: Declaration = serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
    let objects = ordinary_object::read(tx)?.ok_or(CommandError::Format)?;
    if objects.linked
        || declaration(&retained.producer, &retained.template, &objects.objects)?.encode()?
            != (digest, bytes)
    {
        return Err(CommandError::Format);
    }
    preview_retry::verify_pins(tx, &retained.producer, &[], None, None)?;
    if objects.codec(tx, &retained.producer.id)?.is_none() {
        return Err(CommandError::Format);
    }
    Ok((retained, objects))
}

struct Source {
    template_digest: String,
    declaration: Declaration,
    objects: ObjectPlan,
    receipt: Receipt,
    bundle: ResultBundle,
    artifact: ArtifactRef,
    byte_limit: u64,
}

impl Source {
    fn read(
        tx: &Connection,
        deployment: &Deployment,
        template_digest: &str,
        expected: &Receipt,
    ) -> Result<Self> {
        let (declaration, objects) = read_authority(tx, template_digest)?;
        Self::from_authority(
            tx,
            deployment,
            template_digest,
            expected,
            declaration,
            objects,
        )
    }

    fn from_authority(
        tx: &Connection,
        deployment: &Deployment,
        template_digest: &str,
        expected: &Receipt,
        declaration: Declaration,
        objects: ordinary_object::RetainedPlan,
    ) -> Result<Self> {
        let fence = &expected.completion.fence;
        let commit = &expected.completion.commit;
        require(valid_key(commit) && valid_fence(fence))?;
        if &fence.deployment != deployment || fence.invocation != declaration.producer.id {
            return Err(Rejection::Conflict.into());
        }
        let receipt = lookup(tx, &deployment.namespace, commit)?.ok_or(Rejection::Stale)?;
        if receipt != *expected || receipt.completion.status != OutcomeStatus::Succeeded {
            return Err(Rejection::Conflict.into());
        }
        let accepted = tx.query_row(
            "SELECT i.state = 'accepted' AND t.state = 'accepted'
                    AND t.placement_revision IS NULL AND t.dispatch_gate IS NULL
             FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
             JOIN attempt t USING (run, revision, task, epoch) WHERE a.commit_id = ?1",
            [commit],
            |row| row.get::<_, bool>(0),
        )?;
        if !accepted {
            return Err(CommandError::Format);
        }
        let bundle = SqliteTaskStore::read_bundle_at(tx, &deployment.namespace, commit)?
            .ok_or(CommandError::Format)?;
        let artifact = bundle::artifact_return(&bundle)
            .ok_or(CommandError::Format)?
            .clone();
        let codec = objects
            .codec(tx, &fence.invocation)?
            .ok_or(CommandError::Format)?;
        let byte_limit = codec.max_bytes.min(LIMITS.bytes as u64);
        Ok(Self {
            template_digest: template_digest.into(),
            declaration,
            objects: objects.objects,
            receipt,
            bundle,
            artifact,
            byte_limit,
        })
    }

    fn seal(&self, children: Vec<KeyedChildBinding>) -> KeyedChildSeal {
        KeyedChildSeal {
            template_digest: self.template_digest.clone(),
            template_task: self.declaration.template.task.clone(),
            producer: self.receipt.clone(),
            artifact: self.artifact.clone(),
            children,
        }
    }

    fn prepare(&self, payload: &[u8]) -> Result<KeyedChildSeal> {
        let producer = &self.declaration.producer;
        let plan = KeyedChildPlan::prepare(
            &self.template_digest,
            &self.declaration.template.rows()?,
            AcceptedKeyedOutput {
                namespace: &self.receipt.completion.fence.deployment.namespace,
                producer,
                commit: &self.receipt.completion.commit,
                outputs: &self.objects,
                receipt: &self.receipt,
                bundle: Some(&self.bundle),
            },
            payload,
            LIMITS,
            MAX_ROWS,
        )
        .map_err(CommandError::Artifact)?;
        let children = plan
            .children()
            .iter()
            .map(|child| {
                Ok(KeyedChildBinding {
                    invocation: InvocationId {
                        task: child.task().into(),
                        ..producer.id.clone()
                    },
                    key: std::str::from_utf8(child.row().canonical_key())
                        .map_err(|_| CommandError::Format)?
                        .into(),
                    row: std::str::from_utf8(child.row().canonical_row())
                        .map_err(|_| CommandError::Format)?
                        .into(),
                })
            })
            .collect::<Result<_>>()?;
        Ok(self.seal(children))
    }

    fn admit(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        seal: KeyedChildSeal,
    ) -> Result<KeyedChildSeal> {
        let parent = std::slice::from_ref(&self.declaration.producer.id.task);
        for child in &seal.children {
            let invocation = child.invocation_for(&self.declaration.producer);
            let id = &invocation.id;
            tx.execute(
                "INSERT INTO keyed_child_binding (run, revision, task, key, row, inputs)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    id.run,
                    id.revision,
                    id.task,
                    child.key,
                    child.row,
                    invocation.inputs
                ],
            )?;
            SqliteTaskStore::prepare_bound_submission(
                &invocation,
                None,
                parent,
                None,
                None,
                Some(placement::CompletionPin::KeyedChild),
            )?(tx, deployment)?;
        }
        tx.execute(
            "INSERT INTO keyed_child_seal VALUES (1, ?1, ?2, ?3)",
            params![
                self.receipt.completion.commit,
                seal.digest()?,
                seal.children.len() as u32
            ],
        )?;
        Ok(seal)
    }

    fn replay(&self, tx: &Connection) -> Result<Option<KeyedChildSeal>> {
        let retained = tx
            .query_row(
                "SELECT commit_id, digest, child_count FROM keyed_child_seal WHERE singleton = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, u32>(2)?,
                    ))
                },
            )
            .optional()?;
        let invocations: u32 = tx.query_row(
            "SELECT count(*) FROM (SELECT 1 FROM invocation LIMIT ?1)",
            [local_preview::MAX_TASKS + 1],
            |row| row.get(0),
        )?;
        let Some((commit, digest, count)) = retained else {
            let orphan: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM keyed_child_binding)",
                [],
                |row| row.get(0),
            )?;
            if invocations != 1 || orphan {
                return Err(CommandError::Format);
            }
            return Ok(None);
        };
        if commit != self.receipt.completion.commit
            || count as usize > MAX_ROWS
            || invocations != count + 1
        {
            return Err(CommandError::Format);
        }
        let mut statement = tx.prepare(
            "SELECT run, revision, task, key, row, inputs FROM keyed_child_binding
             ORDER BY key COLLATE BINARY LIMIT ?1",
        )?;
        let mut rows = statement.query([count + 1])?;
        let mut remaining = LIMITS.bytes;
        let parent = std::slice::from_ref(&self.declaration.producer.id.task);
        let mut children = Vec::with_capacity(count as usize);
        while let Some(row) = rows.next()? {
            let child = KeyedChildBinding {
                invocation: read_id(row)?,
                key: row.get(3)?,
                row: row.get(4)?,
            };
            remaining = remaining
                .checked_sub(child.key.len() + child.row.len())
                .ok_or(CommandError::Format)?;
            let invocation = child.invocation_for(&self.declaration.producer);
            if row.get_ref(5)?.as_str().ok() != Some(&invocation.inputs) {
                return Err(CommandError::Format);
            }
            preview_retry::verify_pins(tx, &invocation, parent, None, None)?;
            children.push(child);
        }
        let seal = self.seal(children);
        if seal.children.len() != count as usize || seal.digest()? != digest {
            return Err(CommandError::Format);
        }
        Ok(Some(seal))
    }
}

fn serialize_artifact<S: serde::Serializer>(
    reference: &ArtifactRef,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    reference.to_value().serialize(serializer)
}

impl KeyedChildSeal {
    fn digest(&self) -> Result<String> {
        let bytes = serde_json::to_vec(self).map_err(|_| CommandError::Format)?;
        Ok(hash(b"rustflow/sqlite/keyed-child-seal/v1\0", &bytes))
    }
}

fn hash(domain: &[u8], bytes: &[u8]) -> String {
    let mut framed = domain.to_vec();
    framed.extend_from_slice(bytes);
    blob_digest(&framed)
}

#[cfg(test)]
mod tests;
