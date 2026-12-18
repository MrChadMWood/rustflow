//! Trusted, required-only ordinary named return submission and acceptance.

use super::{named_return_evidence as evidence, *};
use crate::artifact_verification::named_returns::NamedReturnStorage;
use flow_model::result_bundle::{NamedReturnBundle, NamedReturnContract};
use std::time::Instant;

pub(super) const LOCAL_RUN: &str = "local-preview-v1";
const LOCAL_NAMESPACE: &str = "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912";

pub(super) fn local_shape(contract: &NamedReturnContract) -> bool {
    use flow_model::ordinary_object::CodecId;
    NamedReturnContract::is_builtin_pair(contract.slots())
        && contract
            .slots()
            .values()
            .all(|codec| codec.id == CodecId::Json)
}

#[cfg(target_os = "linux")]
impl SqliteTaskStore {
    /// The bounded required-only profile for stock, unconfigured SQLite execution.
    #[doc(hidden)]
    pub fn supports_stock_named_slots(
        slots: &std::collections::BTreeMap<String, flow_model::ordinary_object::ObjectCodec>,
    ) -> bool {
        use flow_model::ordinary_object::{CodecId, MAX_OBJECT_BYTES, ObjectCodec};
        slots.len() == 2
            && slots.values().all(ObjectCodec::is_valid)
            && slots
                .values()
                .filter(|codec| codec.id == CodecId::Custom)
                .count()
                <= 1
            && slots.values().map(|codec| codec.max_bytes).sum::<u64>() <= MAX_OBJECT_BYTES
    }
}

#[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
pub(super) fn reviewed_sdk_shape(contract: &NamedReturnContract) -> bool {
    use flow_model::ordinary_object::{CodecId, ObjectCodec};
    let slots = contract.slots();
    slots.len() == 2
        && [("left", CodecId::Json, 8), ("right", CodecId::Pickle, 32)]
            .into_iter()
            .all(|(slot, id, max_bytes)| {
                slots.get(slot)
                    == Some(&ObjectCodec {
                        id,
                        version: 1,
                        max_bytes,
                        module: None,
                    })
            })
}

pub(super) fn read_raw(conn: &Connection, id: &InvocationId) -> Result<Option<Vec<u8>>> {
    let row: Option<(bool, Option<Vec<u8>>)> = conn.query_row(
        "SELECT named_only, named_returns FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    match row {
        Some((true, Some(bytes))) => Ok(Some(bytes)),
        Some((false, None)) | None => Ok(None),
        _ => Err(CommandError::Format),
    }
}

pub(super) fn is_local(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(id.run == LOCAL_RUN && read_raw(conn, id)?.is_some())
}

pub(super) fn private_task(conn: &Connection, id: &InvocationId) -> Result<bool> {
    if id.run != LOCAL_RUN {
        return Ok(false);
    }
    Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM invocation INDEXED BY invocation_named WHERE run = ?1 AND revision = ?2 AND (named_only OR named_returns IS NOT NULL))", params![id.run, id.revision], |r| r.get(0))?)
}

pub(super) fn read_contract(
    conn: &Connection,
    id: &InvocationId,
) -> Result<Option<NamedReturnContract>> {
    let Some(bytes) = read_raw(conn, id)? else {
        return Ok(None);
    };
    if id.run == LOCAL_RUN {
        let namespace: String =
            conn.query_row("SELECT namespace FROM deployment", [], |r| r.get(0))?;
        if namespace != LOCAL_NAMESPACE {
            return Err(CommandError::Format);
        }
    }
    let stored = read_invocation(conn, id)?.ok_or(CommandError::Format)?;
    let contract =
        evidence::retained_contract(&bytes, &stored.invocation).ok_or(CommandError::Format)?;
    if id.run == LOCAL_RUN && !local_shape(&contract) {
        #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
        if reviewed_sdk_shape(&contract) && super::executable_origin::has_sdk_named_pin(conn, id)? {
            return Ok(Some(contract));
        }
        #[cfg(target_os = "linux")]
        if (NamedReturnContract::is_builtin_pair(contract.slots())
            || (stored.placement.is_none()
                && SqliteTaskStore::supports_stock_named_slots(contract.slots())))
            && !super::executable_origin::guarded(conn, id)?
            && super::ordinary_inputs::pins_named_producer(conn, id)?
        {
            return Ok(Some(contract));
        }
        return Err(CommandError::Format);
    }
    Ok(Some(contract))
}

impl SqliteTaskStore {
    /// Internal embedding: bind a trusted named-only ordinary invocation.
    #[doc(hidden)]
    pub fn submit_named_returns(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
    ) -> Result<()> {
        self.submit_bound(
            invocation,
            None,
            &[],
            None,
            None,
            Some(placement::CompletionPin::Named(contract)),
        )
    }

    /// Private ordinary local execution: atomically install the sole root and its named pin.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn submit_local_named_plan(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
    ) -> Result<()> {
        require(
            self.deployment.namespace == LOCAL_NAMESPACE
                && invocation.id.run == LOCAL_RUN
                && local_shape(contract),
        )?;
        let submit = Self::prepare_bound_submission(
            invocation,
            None,
            &[],
            None,
            None,
            Some(placement::CompletionPin::NamedPreview(contract)),
        )?;
        self.write(|tx, deployment| {
            local_preview::require_fresh(tx)?;
            submit(tx, deployment)
        })
    }

    /// Match the entire executable plan and its one retained contract, without reading CAS.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn verify_local_named_plan(
        &self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
    ) -> Result<()> {
        require(self.deployment.namespace == LOCAL_NAMESPACE && invocation.id.run == LOCAL_RUN)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        if read_contract(&tx, &invocation.id)?.as_ref() != Some(contract)
            || Self::read_local_preview(&tx)?.1.len() != 1
        {
            return Err(Rejection::Conflict.into());
        }
        super::preview_retry::verify_pins(&tx, invocation, &[], None, None)?;
        tx.commit()?;
        Ok(())
    }

    /// Verify all required objects outside SQL, then join the verified set to
    /// the exact retained contract under the native completion fence.
    #[doc(hidden)]
    pub fn complete_named_bundle(
        &mut self,
        completion: &Completion,
        bundle: &NamedReturnBundle,
        storage: &NamedReturnStorage<'_>,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt> {
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && evidence::matches_completion(bundle, completion, &self.deployment.namespace)
                && (completion.fence.invocation.run != LOCAL_RUN
                    || bundle.artifacts().all(|a| a.s3_object().is_none())),
        )?;
        let contract = {
            let tx = self.conn.unchecked_transaction()?;
            require_active(&tx, &self.deployment)?;
            if private_task(&tx, &completion.fence.invocation)? {
                return Err(Rejection::Conflict.into());
            }
            let replay = lookup(&tx, &self.deployment.namespace, &completion.commit)?.is_some();
            let contract = if replay {
                None
            } else {
                active_deadline(&tx, &self.deployment, &completion.fence, now(&tx)?)?;
                Some(read_contract(&tx, &completion.fence.invocation)?.ok_or(Rejection::Conflict)?)
            };
            tx.commit()?;
            contract
        };
        let evidence = match &contract {
            Some(contract) => evidence::Evidence::Verified(
                storage
                    .verify(
                        &self.deployment.namespace,
                        contract,
                        bundle,
                        byte_limit,
                        deadline,
                    )
                    .map_err(CommandError::Artifact)?,
            ),
            None => evidence::Evidence::Replay(bundle),
        };
        self.complete_with(completion, None, None, None, false, Some(evidence), None)
    }

    /// Recover the canonical named proposal and original receipt, without
    /// verifying current object availability, including on an inactive copy.
    #[doc(hidden)]
    pub fn lookup_named_bundle(
        &self,
        commit: &str,
    ) -> Result<Option<(Receipt, NamedReturnBundle)>> {
        require(valid_key(commit))?;
        let tx = self.conn.unchecked_transaction()?;
        let value = read_accepted(&tx, commit, &self.deployment.namespace)?;
        tx.commit()?;
        Ok(value)
    }
}

pub(super) fn read_accepted(
    conn: &Connection,
    commit: &str,
    namespace: &str,
) -> Result<Option<(Receipt, NamedReturnBundle)>> {
    let row = conn
        .query_row(
            "SELECT a.run,a.revision,a.task,a.succeeded,a.bundle,a.named_bundle,
                a.captured OR a.reconciled OR a.consumption IS NOT NULL OR c.commit_id IS NOT NULL
         FROM accepted a JOIN invocation i USING (run,revision,task)
         LEFT JOIN source_capture c USING (commit_id)
         WHERE a.commit_id = ?1 AND (i.named_only = 1 OR i.named_returns IS NOT NULL OR a.named_bundle = 1)",
            [commit],
            |row| {
                Ok((
                    read_id(row)?,
                    row.get::<_, bool>(3)?,
                    row.get::<_, Option<Vec<u8>>>(4)?,
                    row.get::<_, bool>(5)?,
                    row.get::<_, bool>(6)?,
                ))
            },
        )
        .optional()?;
    let Some((id, succeeded, bytes, named, other)) = row else {
        return Ok(None);
    };
    let contract = read_contract(conn, &id)?.ok_or(CommandError::Format)?;
    let receipt = lookup(conn, namespace, commit)?.ok_or(CommandError::Format)?;
    if other || named != succeeded {
        return Err(CommandError::Format);
    }
    let Some(bytes) = bytes else {
        return if succeeded {
            Err(CommandError::Format)
        } else {
            Ok(None)
        };
    };
    let bundle =
        NamedReturnBundle::parse_named(&bytes, &contract).map_err(|_| CommandError::Format)?;
    if !succeeded
        || bundle.canonical_bytes() != bytes
        || !evidence::matches_completion(&bundle, &receipt.completion, namespace)
        || (id.run == LOCAL_RUN && bundle.artifacts().any(|a| a.s3_object().is_some()))
    {
        return Err(CommandError::Format);
    }
    Ok(Some((receipt, bundle)))
}

pub(super) fn matches_failure(id: &InvocationId, digest: &str) -> bool {
    if id.run != LOCAL_RUN {
        return true;
    }
    #[cfg(target_os = "linux")]
    {
        super::ordinary_object::matches_failure(digest)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = digest;
        false
    }
}

pub(super) fn local_graph(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation INDEXED BY invocation_named
             WHERE run = ?1 AND (named_only OR named_returns IS NOT NULL))",
        [LOCAL_RUN],
        |row| row.get(0),
    )?)
}

pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT i.run,i.revision,i.task,a.commit_id FROM invocation i
        LEFT JOIN accepted a USING (run,revision,task) WHERE i.named_only = 1 OR i.named_returns IS NOT NULL OR a.named_bundle = 1",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if let Some(commit) = row
            .get_ref(3)?
            .as_str_or_null()
            .map_err(|_| CommandError::Format)?
        {
            read_accepted(conn, commit, namespace)?;
        } else {
            read_contract(conn, &read_id(row)?)?.ok_or(CommandError::Format)?;
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux", not(feature = "named-decoder-fixture")))]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;
    use flow_model::{
        identity::blob_digest,
        ordinary_object::{CodecId, ObjectCodec},
        workflow::partitions::ports::TaskOwner,
    };

    #[test]
    fn mixed_local_contract_requires_stock_marker_even_with_sdk_pin() {
        let scratch = Scratch::new("native-named-contract-default");
        // Seed just the storage-layer pins, not a graph or execution grant.
        // The exact constructed SDK origin is exercised by the separate fixture.
        let pin = br#"["rustflow/native-sdk-named-origin/v1",{}]"#;
        let revision = blob_digest(pin);
        for (task, right) in [("json", CodecId::Json), ("mixed", CodecId::Pickle)] {
            let mut store =
                SqliteTaskStore::initialize(&scratch.path().join(task), LOCAL_NAMESPACE).unwrap();
            let owner = TaskOwner::new(
                &format!("definition:{revision}"),
                task,
                flow_model::Limits {
                    bytes: 1024,
                    depth: 8,
                    nodes: 32,
                    integer_digits: 20,
                },
            )
            .unwrap();
            let codec = |id, max_bytes| ObjectCodec {
                id,
                version: 1,
                max_bytes,
                module: None,
            };
            let contract = NamedReturnContract::new(
                owner,
                vec![
                    ("left".into(), codec(CodecId::Json, 8)),
                    ("right".into(), codec(right, 32)),
                ],
            )
            .unwrap();
            let invocation = Invocation {
                id: InvocationId {
                    run: LOCAL_RUN.into(),
                    revision: revision.clone(),
                    task: task.into(),
                },
                definition: revision.clone(),
                inputs: blob_digest(b"inputs"),
                output_contract: contract.digest(),
                loss_policy: LossPolicy::Hold,
            };
            store
                .submit_bound(
                    &invocation,
                    None,
                    &[],
                    None,
                    None,
                    Some(placement::CompletionPin::NamedPreview(&contract)),
                )
                .unwrap();
            super::super::executable_origin::retain(&store.conn, &invocation.id, pin).unwrap();
            assert_eq!(
                read_raw(&store.conn, &invocation.id).unwrap().unwrap(),
                contract.canonical_bytes()
            );
            let read = read_contract(&store.conn, &invocation.id);
            if right == CodecId::Json {
                assert_eq!(read.unwrap(), Some(contract));
            } else {
                assert!(matches!(read, Err(CommandError::Format)));
                assert!(
                    LocalNamedInput::new("payload", &invocation.id, &contract, "right").is_err()
                );
                assert!(
                    LocalNamedInput::new_sdk("payload", &invocation.id, &contract, "right")
                        .is_err()
                );
            }
        }
    }
}
