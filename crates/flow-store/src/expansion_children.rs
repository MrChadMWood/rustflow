//! Native child identity allocation from a completely authenticated seal.
//! Allocation is not admission, an active resource reservation or permission.
use super::*;

#[path = "allocation_envelope.rs"]
mod allocation_envelope;

use super::task_command::TaskCommand;

#[cfg(test)]
#[path = "allocation_encoding_controls.rs"]
pub(super) mod allocation_encoding_controls;

#[cfg(test)]
#[path = "expansion_children/raw_scope_tests.rs"]
mod raw_scope_tests;

#[cfg(test)]
thread_local! {
    static ALLOCATION_REFERENCE_ENCODINGS: std::cell::Cell<usize> = const {
        std::cell::Cell::new(0)
    };
    static ALLOCATION_ENCODING_MINTS: std::cell::Cell<(usize, usize)> = const {
        std::cell::Cell::new((0, 0))
    };
}

#[cfg(test)]
pub(super) fn take_allocation_reference_encoding_probe() -> usize {
    ALLOCATION_REFERENCE_ENCODINGS.with(|count| count.replace(0))
}

#[cfg(test)]
pub(super) fn take_allocation_encoding_mint_probe() -> (usize, usize) {
    ALLOCATION_ENCODING_MINTS.with(|count| count.replace((0, 0)))
}

const KIND: &str = "WORKFLOW_EXPANSION_CHILD_ALLOCATED";
const PROJECTION: &str = "workflow-expansion-child";
const SLOT: &str = "workflow-expansion-child-slot";
pub(super) const SLOT_KIND: &str = "WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED";

pub(super) fn allocation_fact_workflow(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    id: &str,
) -> Result<String, Error> {
    allocation_envelope::Envelope::read(c, p, sequence, id)?.namespace_workflow(p)
}

pub(super) fn allocation_projection_workflow(
    raw: &[u8],
    p: &OperationalProfile,
) -> Result<String, Error> {
    allocation_envelope::projection_workflow(raw, p)
}

pub(super) fn command_reserved(c: &Connection, id: &str) -> Result<bool, Error> {
    c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name=?3 AND projection_version='1' AND entity_key=?1)",params![id,KIND,PROJECTION],|row|row.get(0)).map_err(db_error)
}

// A complete seal observer may share a verified retained candidate with later
// historical consumers in the same operation. Consumption compares every
// allocation byte; an incomplete/failed walk never publishes these proofs.
fn verified_candidate_key(c: &Connection, body: &Value) -> Result<String, Error> {
    let command = body["child"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let sequence = body["committed_sequence"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let key = format!("expansion-verified-candidate:{command}:{sequence}");
    read_operation::step(c, key.len())?;
    Ok(key)
}

pub(super) fn remember_verified_candidate(
    c: &Connection,
    body: &read_operation::ReadValue,
) -> Result<(), Error> {
    let key = verified_candidate_key(c, body)?;
    read_operation::memo_prepared(c, &key, || Ok(Some(body.clone())))?;
    Ok(())
}

#[cfg(test)]
pub(super) fn verified_candidate_cached(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<bool, Error> {
    let body = read_child(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
    Ok(
        read_operation::memo_prepared(c, &verified_candidate_key(c, &body)?, || Ok(None))?
            .is_some(),
    )
}

pub(super) fn slot_key(child: &Value, p: &OperationalProfile) -> Result<String, Error> {
    identity::content_id(
        "contract",
        &object!({"seal_id":child["seal_id"],
        "template_path":child["template_path"],"ordinal":child["ordinal"]}),
        p.limits,
    )
}

pub struct ExpansionChildRequest<'a> {
    pub workflow_id: &'a str,
    pub seal_intent: &'a str,
    pub template_path: &'a str,
    pub ordinal: u64,
    pub command_id: &'a str,
}

impl Snapshot<'_> {
    /// Passive selected allocation inspection. For generations the complete
    /// current prefix and every allocation are authenticated before selection.
    /// This receipt grants no runtime permission or recovered owner authority.
    pub fn workflow_expansion_child(
        &self,
        workflow: &str,
        command: &str,
    ) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self._guard.verify(&self._root)?;
            valid_intent(command)?;
            let (initial, _scope) = expansion_publication::load_workflow_context(
                &self.connection,
                self.profile,
                &self._root,
                workflow,
            )?;
            let Some(child) =
                read_child_with_initial(&self.connection, self.profile, command, &initial)?
            else {
                return Ok(None);
            };
            if child["child"]["workflow_id"] != workflow {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            // A legacy allocation still needs its original full candidate join.
            if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"]
                != 2
            {
                return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
            }
            let result = child.into_owned(&self.connection)?;
            read_operation::response(self.profile, &result)?;
            self._guard.verify(&self._root)?;
            Ok(Some(result))
        })();
        operation.finish(&self.connection, result)
    }
}

pub(super) fn candidate_identity(
    seal: &Value,
    path: &str,
    ordinal: u64,
    row: &Value,
    task: &Value,
    command: &str,
) -> Value {
    let workflow = &seal["payload"]["workflow"];
    object!({"workflow_id":workflow["workflow_id"],"seal_id":seal["record_id"],
        "template_path":path,"ordinal":ordinal.to_string(),"row":row,"task":task,
        "command_id":command,"incarnation":workflow["incarnation"],"owner_generation":workflow["owner_generation"]})
}

impl Store<'_> {
    /// Reserve one native command/path only after the complete discovery is
    /// sealed. The execution capability remains disabled in the shipped
    /// manifest until child review/permission/completion share this resolution.
    pub fn allocate_workflow_expansion_child(
        &mut self,
        expected: &OwnerStamp,
        request: ExpansionChildRequest<'_>,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.allocate_workflow_expansion_child_inner(expected, request);
        operation.finish(&self.connection, result)
    }

    fn allocate_workflow_expansion_child_inner(
        &mut self,
        expected: &OwnerStamp,
        request: ExpansionChildRequest<'_>,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        if expected != &self.stamp || stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        valid_intent(request.command_id)?;
        valid_intent(request.workflow_id)?;
        let header = header(&self.root, self.profile)?.ok_or(Error("CORRUPT_STORE"))?;
        if header["record_contracts"]["required_contracts"]
            .get(crate::storage_format::EXPANSION_CHILDREN)
            != Some(&object!(1))
        {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        let child = expansion_publication::verified_child(
            &self.connection,
            self.profile,
            &self.root,
            request.seal_intent,
            request.template_path,
            request.ordinal,
        )?;
        let _cohort = child.enter_context(&self.connection, self.profile, &self.root)?;
        let workflow = &child.seal["record"]["payload"]["workflow"];
        if child.task["bindings"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
            .values()
            .any(|binding| binding["kind"] == "collection")
        {
            return Err(Error("UNSUPPORTED_EXPANSION_CHILD_JOIN"));
        }
        let generation = self.stamp.generation.to_string();
        if workflow["workflow_id"] != request.workflow_id
            || workflow["incarnation"] != self.stamp.incarnation
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        // The native context has checked the entire effective profile. Reuse
        // its existing immutable allocation for the immediate preparation;
        // legacy/no-context paths keep the offered profile unchanged. Earlier
        // join/scope refusals precede this optional ownership handoff. Select
        // only this child's verified context, never an unrelated outer scope.
        let profile_owner = child
            .context
            .as_ref()
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(self.profile);
        let initial = workflows::initial(&self.connection, profile, request.workflow_id)?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        expansion_joins::preflight(&self.connection, profile, &initial, request.template_path)?;
        mapped_invocation_authority::current(&self.connection, profile, &initial, &self.stamp)?;
        let deadline = if initial["command"]["arguments"]
            .get("invocation_policy")
            .is_some()
        {
            Some(invocation_budgets::initial_deadline(
                &self.connection,
                profile,
                &initial,
                &self.stamp,
            )?)
        } else {
            None
        };
        if workflows::outcome(&self.connection, profile, request.workflow_id)?.is_some() {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        // This witness is stable across equal-content publication intents; the
        // original seal record/birth, not the chosen replay intent, owns it.
        let identity = candidate_identity(
            &child.seal["record"],
            request.template_path,
            request.ordinal,
            &child.row,
            &child.task,
            request.command_id,
        );
        let occupied: Option<bool> = self
            .connection
            .query_row(
                "SELECT operation='admit_task' FROM intents WHERE intent_id=?1",
                [request.command_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        if occupied == Some(false) {
            return Err(Error("INTENT_COLLISION"));
        }
        let prior = read_child(&self.connection, profile, request.command_id)?;
        if let Some(prior) = prior {
            if prior["child"] != identity {
                return Err(Error("INTENT_COLLISION"));
            }
            return prior.into_owned(&self.connection);
        }
        let key = slot_key(&identity, profile)?;
        // Slot facts are workflow-scoped; exact-key projection and the existing
        // workflow/path uniqueness constraint protect duplicate allocation.
        let allocated:bool = self.connection.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2)",params![SLOT,&key],|row|row.get(0)).map_err(db_error)?;
        if allocated {
            return Err(Error("EXPANSION_CHILD_ALREADY_ALLOCATED"));
        }
        workflows::check_namespace(&self.connection, self.profile, request.command_id, None)?;
        if occupied.is_some() {
            return Err(Error("INTENT_COLLISION"));
        }
        admit_write(&self.root, &self.connection, profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let last: i64 = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let sequence = last.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let slot_sequence = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let mut body = object!({"child":identity,"incarnation":self.stamp.incarnation,
            "owner_generation":generation,"committed_sequence":sequence.to_string()});
        mapped_invocation_authority::decorate(&tx, profile, &initial, &mut body, sequence)?;
        read_operation::response(profile, &body)?;
        let bytes = write_canonical(&body, profile)?;
        let mut slot_body = body.clone();
        slot_body["committed_sequence"] = slot_sequence.to_string().into();
        let slot_bytes = write_canonical(&slot_body, profile)?;
        let mut workspace = state(&tx)?;
        workspace["last_sequence"] = slot_sequence.to_string().into();
        read_operation::copy_value(&tx, profile, &workspace, 0)?;
        let workspace = identity::CanonicalValue::new(&workspace, write_limits(profile)?)?;
        read_operation::step(&tx, workspace.as_bytes().len())?;
        if bytes
            .len()
            .checked_add(slot_bytes.len())
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(workspace.as_bytes().len()))
            .ok_or(Error("RESOURCE_LIMIT"))?
            > profile.limit("transaction_batch_bytes")?
            || profile.limit("transaction_batch_events")? < 2
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let digest = identity::blob_digest(&bytes);
        let slot_digest = identity::blob_digest(&slot_bytes);
        read_operation::commit_handoff(&tx)?;
        fact(
            &tx,
            sequence,
            &self.stamp,
            request.command_id,
            KIND,
            &body,
            profile,
        )?;
        tx.execute(
            "INSERT INTO read_projection_versions VALUES(?1,'1',?2,?3,NULL,0,?4,?5)",
            params![PROJECTION, request.command_id, sequence, &bytes, &digest],
        )
        .map_err(db_error)?;
        fact(
            &tx,
            slot_sequence,
            &self.stamp,
            request.workflow_id,
            SLOT_KIND,
            &slot_body,
            profile,
        )?;
        tx.execute(
            "INSERT INTO read_projection_versions VALUES(?1,'1',?2,?3,NULL,0,?4,?5)",
            params![SLOT, key, slot_sequence, &slot_bytes, &slot_digest],
        )
        .map_err(db_error)?;
        tx.execute(
            "INSERT INTO workflow_tasks VALUES(?1,?2,?3)",
            params![
                request.command_id,
                request.workflow_id,
                identity["task"]["path"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
            ],
        )
        .map_err(db_error)?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [slot_sequence],
        )
        .map_err(db_error)?;
        if let Some(deadline) = deadline {
            read_operation::native_phase(&tx, || deadline.check())?;
        }
        projection_prepared(&tx, "workspace", slot_sequence, &workspace)?;
        tx.commit().map_err(db_error)?;
        Ok(body)
    }
}

/// Encoding of one immutable, fully authenticated allocation body, not native
/// candidate, owner, cut or policy authority. Only the cold loader mints it.
#[derive(Debug)]
pub(super) struct AllocationEncoding {
    digest: String,
    limits: flow_model::Limits,
}

#[derive(Debug)]
pub(super) struct AllocationSlotEncoding {
    digest: String,
}
impl AllocationSlotEncoding {
    pub(super) fn digest(&self) -> &str {
        &self.digest
    }
    pub(super) fn retained_bytes(&self) -> Result<usize, Error> {
        self.digest
            .capacity()
            .checked_add(std::mem::size_of::<Self>())
            .and_then(|n| n.checked_add(2 * std::mem::size_of::<usize>()))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
}

impl AllocationEncoding {
    pub(super) fn digest(&self) -> &str {
        &self.digest
    }

    pub(super) fn matches_limits(&self, limits: flow_model::Limits) -> bool {
        self.limits.bytes == limits.bytes
            && self.limits.nodes == limits.nodes
            && self.limits.depth == limits.depth
            && self.limits.integer_digits == limits.integer_digits
    }

    pub(super) fn retained_bytes(&self) -> Result<usize, Error> {
        std::mem::size_of::<Self>()
            .checked_add(self.digest.capacity())
            .and_then(|n| n.checked_add(2 * std::mem::size_of::<usize>()))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
}

/// Authenticate both copies and their committed cut. Full task resolution must
/// additionally join the original seal and rederive the selected candidate;
/// this row alone is never sufficient execution authority.
pub(super) fn read_child(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    if let Some(child) = expansion_publication::contextual_membership(c, p, command)? {
        return Ok(Some(child));
    }
    if let Some(child) = expansion_publication::contextual_allocation(c, p, command)? {
        return Ok(Some(child));
    }
    read_operation::memo_prepared(c, &format!("expansion-child-membership:{command}"), || {
        read_child_uncached(c, p, command, None, None)
    })
}

pub(super) fn read_child_with_initial(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    initial: &WorkflowInitialView,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_child_uncached(c, p, command, Some(initial), None)
}

fn read_child_uncached(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    supplied: Option<&WorkflowInitialView>,
    supplied_slot: Option<(i64, &allocation_envelope::Envelope)>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_child_receipt_uncached(c, p, command, supplied, supplied_slot)?
        .map(|receipt| receipt.into_value(p))
        .transpose()
}

/// Receipt data after native fact/slot/projection joins. This has no Value
/// dereference or task/row authority. Complete producer/Definition validation
/// remains required; conversion for legacy callers is explicit.
pub(super) struct AllocationReceipt {
    envelope: allocation_envelope::Envelope,
    child: allocation_envelope::Child,
    sequence: i64,
    byte_count: usize,
    encoding: std::sync::Arc<AllocationEncoding>,
    slot_encoding: std::sync::Arc<AllocationSlotEncoding>,
}

impl AllocationReceipt {
    /// Conservative simultaneous compatibility heap component, not an
    /// encoded-only tree estimate. Containers are counted structurally; 16
    /// BTree cells per object/entry is the existing conservative Store bound.
    /// Four Value cells per node covers array backing and relocation; text and
    /// serde heap scratch are bounded separately by admitted canonical bytes.
    /// Recursive visitor/caller stack and whole-boundary overlap remain separate
    /// obligations; this component does not prove aggregate parser storage.
    pub(super) fn compatibility_bytes(&self) -> Result<usize, Error> {
        let stats = self.stats();
        stats
            .nodes()
            .checked_mul(4 * std::mem::size_of::<Value>())
            .and_then(|n| {
                n.checked_add(
                    stats
                        .objects()
                        .checked_add(stats.object_entries())?
                        .checked_mul(16 * std::mem::size_of::<(String, Value, usize)>())?,
                )
            })
            .and_then(|n| n.checked_add(self.byte_count.checked_mul(4)?))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
    pub(super) fn member_string(&self, index: usize) -> Result<std::borrow::Cow<'_, str>, Error> {
        self.envelope.member_string(&self.child, index)
    }

    pub(super) fn member_bytes(&self, index: usize) -> &[u8] {
        self.envelope.member_bytes(&self.child, index)
    }

    pub(super) fn stats(&self) -> json::StructuralStats {
        self.envelope.stats()
    }

    pub(super) fn retained_bytes(&self) -> Result<usize, Error> {
        self.envelope
            .capacity()
            .checked_add(std::mem::size_of::<Self>())
            .and_then(|n| n.checked_add(2 * std::mem::size_of::<usize>()))
            .and_then(|n| n.checked_add(self.encoding.retained_bytes().ok()?))
            .and_then(|n| n.checked_add(self.slot_encoding.retained_bytes().ok()?))
            .ok_or(Error("RESOURCE_LIMIT"))
    }

    pub(super) fn sequence(&self) -> i64 {
        self.sequence
    }
    pub(super) fn encoded_bytes(&self) -> usize {
        self.byte_count
    }
    pub(super) fn allocation_encoding(&self) -> &AllocationEncoding {
        &self.encoding
    }
    pub(super) fn allocation_slot_encoding(&self) -> &AllocationSlotEncoding {
        &self.slot_encoding
    }
    pub(super) fn slot_key(&self, p: &OperationalProfile) -> Result<String, Error> {
        self.envelope.slot_key(&self.child, p)
    }

    pub(super) fn to_value(
        &self,
        p: &OperationalProfile,
    ) -> Result<read_operation::ReadValue, Error> {
        Ok(read_operation::ReadValue::with_allocation_encoding(
            self.envelope.to_value(p)?,
            self.byte_count,
            std::sync::Arc::clone(&self.encoding),
        )?
        .with_allocation_slot_encoding(std::sync::Arc::clone(&self.slot_encoding))?)
    }
    pub(super) fn command(&self) -> Result<String, Error> {
        self.envelope.command(&self.child)
    }

    pub(super) fn into_value(
        self,
        p: &OperationalProfile,
    ) -> Result<read_operation::ReadValue, Error> {
        let value = self.envelope.into_value(p)?;
        Ok(read_operation::ReadValue::with_allocation_encoding(
            value,
            self.byte_count,
            self.encoding,
        )?
        .with_allocation_slot_encoding(self.slot_encoding)?)
    }
}

fn read_child_receipt_uncached(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    supplied: Option<&WorkflowInitialView>,
    supplied_slot: Option<(i64, &allocation_envelope::Envelope)>,
) -> Result<Option<AllocationReceipt>, Error> {
    let mut statement = c
        .prepare(
            "SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT 2",
        )
        .map_err(db_error)?;
    let sequences = statement
        .query_map(params![command, KIND], |row| row.get::<_, i64>(0))
        .map_err(db_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_error)?;
    let mut statement = c.prepare("SELECT valid_from,valid_to,tombstone,length(body),length(CAST(body_digest AS BLOB)) FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 ORDER BY valid_from LIMIT 2").map_err(db_error)?;
    let projections = statement
        .query_map(params![PROJECTION, command], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .map_err(db_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_error)?;
    if sequences.is_empty() && projections.is_empty() {
        return Ok(None);
    }
    if sequences.len() != 1 || projections.len() != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    let sequence = sequences[0];
    let (from, to, tombstone, length, digest_length) = projections[0];
    let last: i64 = c
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if sequence > last
        || from != sequence
        || to.is_some()
        || tombstone != 0
        || length < 0
        || length as u64 > p.limits.bytes as u64
        || digest_length != 71
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let envelope = allocation_envelope::Envelope::read(c, p, sequence, command)?;
    let child = envelope.check_fields_and_sequence(p, sequence)?;
    let (allocation_bytes,allocation_digest):(Vec<u8>,String) = c.query_row("SELECT body,body_digest FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 AND valid_from=?3",params![PROJECTION,command,sequence],|row|Ok((row.get(0)?,row.get(1)?))).map_err(db_error)?;
    if identity::blob_digest(&allocation_bytes) != allocation_digest
        || envelope.bytes() != allocation_bytes
        || !envelope.command_matches(&child, command)?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    // Only the authenticated length and digest are needed beyond this join.
    // Do not keep a second allocation byte buffer across transitive initial,
    // invocation and adjacent-slot readers.
    let allocation_byte_count = allocation_bytes.len();
    drop(allocation_bytes);
    let key = envelope.slot_key(&child, p)?;
    let slot_sequence = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    if slot_sequence > last {
        return Err(Error("CORRUPT_STORE"));
    }
    let workflow = envelope.workflow(&child)?;
    let loaded;
    let initial = if let Some(initial) =
        supplied.filter(|initial| initial["command"]["command_id"] == workflow)
    {
        initial
    } else {
        loaded = workflows::initial(c, p, &workflow)?.ok_or(Error("CORRUPT_STORE"))?;
        &loaded
    };
    let expected = mapped_invocation_authority::expected(c, p, initial, sequence)?;
    if !envelope.matches_invocation(&expected, p)? {
        return Err(Error("CORRUPT_STORE"));
    }
    drop(expected);
    let loaded_slot = match supplied_slot {
        Some((sequence, _)) if sequence != slot_sequence => {
            return Err(Error("CORRUPT_STORE"));
        }
        Some(_) => None,
        None => Some(allocation_envelope::Envelope::read_slot(
            c,
            p,
            slot_sequence,
            &workflow,
        )?),
    };
    let slot = supplied_slot
        .map(|(_, slot)| slot)
        .or(loaded_slot.as_ref())
        .ok_or(Error("CORRUPT_STORE"))?;
    // Canonical raw equality is equivalent to the original Value equality here:
    // both receipts are fully encoding-validated, and allocation's closed fields
    // were checked earlier. Do not apply closed slot shape flags before this gate.
    if !slot.matches_raw_allocation(&envelope, slot_sequence)? {
        return Err(Error("CORRUPT_STORE"));
    }
    let bytes = match loaded_slot {
        Some(slot) => std::borrow::Cow::Owned(slot.into_bytes()),
        None => std::borrow::Cow::Borrowed(slot.bytes()),
    };
    let digest = identity::blob_digest(&bytes);
    // Move the loaded backing without copying; a supplied raw slot remains
    // caller-owned. No slot Value or proportional clone exists in either path.
    let matches:i64 = c.query_row("SELECT count(*) FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 AND valid_from=?3 AND valid_to IS NULL AND tombstone=0 AND body=?4 AND body_digest=?5",params![SLOT,key,slot_sequence,&bytes,&digest],|row|row.get(0)).map_err(db_error)?;
    if matches != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    let projected: Option<bool> = c
        .query_row(
            "SELECT workflow_id=?2 AND task_path=?3 FROM workflow_tasks WHERE command_id=?1",
            params![command, workflow, envelope.task_path(&child, p)?],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if projected != Some(true) {
        return Err(Error("CORRUPT_STORE"));
    }
    // The SQL digest String moves without a copy. Only the new typed metadata
    // and Arc header are allocated here; the full String capacity is retained.
    let allocation_work = std::mem::size_of::<AllocationEncoding>()
        .checked_add(2 * std::mem::size_of::<usize>())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    read_operation::step(c, allocation_work)?;
    #[cfg(test)]
    ALLOCATION_ENCODING_MINTS.with(|count| {
        let (mints, work) = count.get();
        count.set((
            mints.checked_add(1).expect("finite test mint count"),
            work.checked_add(allocation_work)
                .expect("finite test mint work"),
        ));
    });
    let encoding = AllocationEncoding {
        digest: allocation_digest,
        limits: p.limits,
    };
    read_operation::step(
        c,
        std::mem::size_of::<AllocationSlotEncoding>() + 2 * std::mem::size_of::<usize>(),
    )?;
    Ok(Some(AllocationReceipt {
        envelope,
        child,
        sequence,
        byte_count: allocation_byte_count,
        encoding: std::sync::Arc::new(encoding),
        slot_encoding: std::sync::Arc::new(AllocationSlotEncoding { digest }),
    }))
}

// Native allocation readers already check this closed top-level shape. Borrow
// its members and replace only the sequence; no proportional JSON copy is needed
// to compare or encode the adjacent slot. Missing and present-null stay distinct.
fn with_slot_fields<T>(
    body: &Value,
    sequence: i64,
    visit: impl FnOnce(&[(&str, &Value)]) -> Result<T, Error>,
) -> Result<T, Error> {
    let object = body.as_object().ok_or(Error("CORRUPT_STORE"))?;
    let member = |key| object.get(key).ok_or(Error("CORRUPT_STORE"));
    let segment = object.get("execution_segment");
    if object.len() != 4 + usize::from(segment.is_some()) {
        return Err(Error("CORRUPT_STORE"));
    }
    let sequence = Value::String(sequence.to_string());
    let fields = [
        ("child", member("child")?),
        ("incarnation", member("incarnation")?),
        ("owner_generation", member("owner_generation")?),
        ("committed_sequence", &sequence),
    ];
    member("committed_sequence")?;
    if let Some(segment) = segment {
        visit(&[
            fields[0],
            fields[1],
            fields[2],
            fields[3],
            ("execution_segment", segment),
        ])
    } else {
        visit(&fields)
    }
}

#[cfg(test)]
pub(super) fn slot_matches_allocation(
    body: &Value,
    sequence: i64,
    slot: &Value,
) -> Result<bool, Error> {
    with_slot_fields(body, sequence, |fields| {
        Ok(slot.as_object().is_some_and(|slot| {
            slot.len() == fields.len()
                && fields
                    .iter()
                    .all(|(key, expected)| slot.get(*key) == Some(*expected))
        }))
    })
}

pub(super) fn allocation_slot_canonical(
    body: &Value,
    sequence: i64,
    p: &OperationalProfile,
) -> Result<identity::CanonicalValue, Error> {
    with_slot_fields(body, sequence, |fields| {
        identity::CanonicalValue::from_object(fields, p.limits)
    })
}

pub(super) fn member_count(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> Result<usize, Error> {
    let limit = p.limit("graph_nodes")?;
    let count: i64 = c
        .query_row(
            "SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT ?3)",
            params![
                workflow,
                SLOT_KIND,
                i64::try_from(limit.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?
            ],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    let count = usize::try_from(count).map_err(|_| Error("CORRUPT_STORE"))?;
    if count > limit {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(count)
}

/// Enumerate this workflow's immutable allocation facts, not the mutable
/// ADMITTED filter. Missing lifecycle rows cannot silently free a child.
pub(super) fn member_commands(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> Result<Vec<String>, Error> {
    member_commands_with_owner(c, p, workflow, None)
}

/// Enumerate using the immediate consumer's already authenticated native initial.
/// Membership still reads every allocation, slot and projection at the current cut.
pub(super) fn member_commands_with_initial(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<Vec<String>, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    member_commands_with_owner(c, p, workflow, Some(initial))
}

fn member_commands_with_owner(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    initial: Option<&WorkflowInitialView>,
) -> Result<Vec<String>, Error> {
    if let Some(initial) = initial {
        if let Some(commands) = expansion_publication::CohortContext::with_membership_commands(
            c,
            p,
            initial,
            |members| {
                let mut commands = Vec::with_capacity(members.len());
                for child in members {
                    let id = child.command()?;
                    read_operation::step(c, id.len() + std::mem::size_of::<String>())?;
                    commands.push(id.into_owned());
                }
                Ok(commands)
            },
        )? {
            return Ok(commands);
        }
    }
    let count = member_count(c, p, workflow)?;
    if count == 0 {
        return Ok(Vec::new());
    }
    // Allocations append immutable facts. Including their count prevents a
    // later allocation in this operation from reusing the earlier membership.
    let proof =
        read_operation::memo_prepared(c, &format!("expansion-members:{workflow}:{count}"), || {
            let loaded;
            let initial = if let Some(initial) = initial {
                initial
            } else {
                loaded = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
                &loaded
            };
            let commands = member_commands_uncached(c, p, workflow, count, initial)?;
            let bytes = commands.iter().try_fold(2usize, |total, id| {
                total
                    .checked_add(id.len())
                    .and_then(|n| n.checked_add(3))
                    .ok_or(Error("RESOURCE_LIMIT"))
            })?;
            let value = Value::Array(commands.into_iter().map(Value::String).collect());
            Ok(Some(read_operation::ReadValue::with_size_bound(
                value, bytes,
            )))
        })?
        .ok_or(Error("CORRUPT_STORE"))?;
    proof
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .map(|id| {
            let id = id.as_str().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, id.len())?;
            Ok(id.to_owned())
        })
        .collect()
}

fn member_commands_uncached(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    count: usize,
    initial: &WorkflowInitialView,
) -> Result<Vec<String>, Error> {
    let mut commands = Vec::new();
    visit_raw_member_receipts(c, p, workflow, count, Some(initial), &mut |child| {
        commands.push(child.command()?);
        Ok(())
    })?;
    Ok(commands)
}

/// Immediate dependency of a complete prefix walk. These are authenticated
/// allocation memberships, NOT checked candidates or a current physical proof.
/// Carry the exact initial already loaded by that walk through enumeration and
/// return the actual receipts, rather than loading the initial and allocations
/// again merely to convert receipts to IDs and back.
pub(super) fn visit_raw_members_with_initial(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    visit: &mut impl FnMut(AllocationReceipt) -> Result<(), Error>,
) -> Result<(), Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    visit_raw_member_receipts(
        c,
        p,
        workflow,
        member_count(c, p, workflow)?,
        Some(initial),
        visit,
    )
}

#[cfg(test)]
fn visit_member_receipts(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    count: usize,
    initial: Option<&WorkflowInitialView>,
    visit: &mut impl FnMut(read_operation::ReadValue) -> Result<(), Error>,
) -> Result<(), Error> {
    visit_raw_member_receipts(c, p, workflow, count, initial, &mut |receipt| {
        visit(receipt.into_value(p)?)
    })
}

fn visit_raw_member_receipts(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    count: usize,
    initial: Option<&WorkflowInitialView>,
    visit: &mut impl FnMut(AllocationReceipt) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut statement = c
        .prepare(
            "SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT ?3",
        )
        .map_err(db_error)?;
    let sequences = statement
        .query_map(
            params![
                workflow,
                SLOT_KIND,
                i64::try_from(count).map_err(|_| Error("RESOURCE_LIMIT"))?
            ],
            |row| row.get::<_, i64>(0),
        )
        .map_err(db_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_error)?;
    for sequence in sequences {
        let slot = allocation_envelope::Envelope::read_slot(c, p, sequence, workflow)?;
        let id = slot.slot_command(p)?;
        let child = read_child_receipt_uncached(c, p, &id, initial, Some((sequence, &slot)))?
            .ok_or(Error("CORRUPT_STORE"))?;
        let birth = child.sequence;
        if birth.checked_add(1) != Some(sequence)
            || child.envelope.workflow(&child.child)? != workflow
            || !slot.same_child(&child.envelope)?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        // Keep the existing callback charge in this compatibility slice. The
        // coordinated cohort transition will explicitly discharge obsolete
        // Value-copy work only when those consumers no longer retain Values.
        read_operation::step(c, std::mem::size_of::<read_operation::ReadValue>())?;
        visit(child)?;
    }
    Ok(())
}

/// Resolve a task from its native command membership, never from caller task
/// bytes. Ordinary commands keep the original immutable Definition lookup.
#[cfg(test)]
pub(super) fn task_for_command<'a>(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>, Error> {
    match task_lookup(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
        definition,
    )? {
        TaskLookup::Authored(task) => Ok(std::borrow::Cow::Borrowed(task)),
        TaskLookup::Allocated(key) => {
            let task = read_operation::memo_prepared(c, &key, || {
                let (task, bytes) = child_task_uncached(c, p, command, definition)?;
                Ok(Some(read_operation::ReadValue::with_size_bound(
                    task, bytes,
                )))
            })?
            .ok_or(Error("CORRUPT_STORE"))?;
            Ok(std::borrow::Cow::Owned(task.into_owned(c)?))
        }
    }
}

/// Read-only derivation holds the existing native proof instead of cloning its
/// whole task merely to inspect fields and immediately discard that clone.
pub(super) fn task_view_for_command<'a>(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &'a Value,
) -> Result<impl AsRef<Value> + 'a, Error> {
    task_view_for_command_view(
        c,
        p,
        runtime_admissions::CommandView::Raw(command),
        definition,
    )
}

pub(super) fn task_view_for_command_view<'a>(
    c: &Connection,
    p: &OperationalProfile,
    command: runtime_admissions::CommandView<'_>,
    definition: &'a Value,
) -> Result<impl AsRef<Value> + 'a, Error> {
    task_proof(c, p, TaskCommand::Legacy(command), definition)
}

pub(super) fn task_view_for_raw_command<'a>(
    c: &Connection,
    p: &OperationalProfile,
    command: &runtime_admissions::RawCommandEncoding<'_>,
    definition: &'a Value,
) -> Result<impl AsRef<Value> + 'a, Error> {
    task_proof(c, p, TaskCommand::Canonical(command), definition)
}

/// Immediate canonical credential derivation needs the native task's fields,
/// not two owned allocation handles. Keep every original mapped check and debit
/// in order, but consume the positive allocation while its old context is held.
pub(super) fn with_task_for_raw_command<T>(
    c: &Connection,
    p: &OperationalProfile,
    command: &runtime_admissions::RawCommandEncoding<'_>,
    definition: &Value,
    mut consume: impl FnMut(&Value) -> Result<T, Error>,
) -> Result<T, Error> {
    #[cfg(test)]
    if output_slots::borrowed_allocation_control::owned() {
        let resolved = task_view_for_raw_command(c, p, command, definition)?;
        return consume(resolved.as_ref());
    }
    let command = TaskCommand::Canonical(command);
    let result = expansion_publication::CohortContext::with_contextual_allocation(
        c,
        p,
        &command.id()?,
        |body| {
            if !command.workflow_matches(&body["child"]["workflow_id"])?
                || !command.path_matches(&body["child"]["task"]["path"])?
            {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            expansion_publication::CohortContext::with_checked_allocation_static(
                c,
                p,
                body["child"]["workflow_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                definition,
                body,
                |checked| {
                    #[cfg(test)]
                    output_slots::borrowed_allocation_control::hit();
                    consume(&checked["child"]["task"])
                },
            )
        },
    )?;
    if let Some(result) = result.flatten() {
        return Ok(result);
    }
    // The original contextual search has already run, including on a miss.
    // Never repeat it or introduce a new speculative query on this fallback.
    let resolved = task_proof_after_context(c, p, command, definition)?;
    consume(resolved.as_ref())
}

pub(super) fn verify_task_for_command(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
) -> Result<(), Error> {
    verify_task_for_command_view(
        c,
        p,
        runtime_admissions::CommandView::Raw(command),
        definition,
    )
}

pub(super) fn verify_task_for_command_view(
    c: &Connection,
    p: &OperationalProfile,
    command: runtime_admissions::CommandView<'_>,
    definition: &Value,
) -> Result<(), Error> {
    verify_task_for_task_command(c, p, TaskCommand::Legacy(command), definition)
}

pub(super) fn verify_task_for_task_command(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    definition: &Value,
) -> Result<(), Error> {
    #[cfg(test)]
    if output_slots::complete_consumer_control::reference() {
        return task_proof(c, p, command, definition).map(|_| ());
    }
    if let TaskCommand::Canonical(command) = command {
        // Scope validation needs the same full native task proof, not an owned
        // allocation handle that is immediately discarded. The existing lexical
        // resolver preserves every original search, Definition/owner comparison,
        // fallback and error, without the two positive ReadValue clone handoffs.
        return with_task_for_raw_command(c, p, command, definition, |_| {
            #[cfg(test)]
            output_slots::complete_consumer_control::scope_borrow();
            Ok(())
        });
    }
    task_proof(c, p, command, definition).map(|_| ())
}

enum TaskProof<'a> {
    Authored(&'a Value),
    Child(read_operation::ReadValue),
    AllocatedBody(read_operation::ReadValue),
}

impl AsRef<Value> for TaskProof<'_> {
    fn as_ref(&self) -> &Value {
        match self {
            Self::Authored(task) => task,
            Self::Child(task) => task,
            Self::AllocatedBody(body) => &body["child"]["task"],
        }
    }
}

fn task_proof<'a>(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    definition: &'a Value,
) -> Result<TaskProof<'a>, Error> {
    if let Some(body) = expansion_publication::contextual_allocation(c, p, &command.id()?)? {
        if !command.workflow_matches(&body["child"]["workflow_id"])?
            || !command.path_matches(&body["child"]["task"]["path"])?
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        if let Some(checked) = expansion_publication::checked_allocation_static(
            c,
            p,
            body["child"]["workflow_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            definition,
            &body,
        )? {
            return Ok(TaskProof::AllocatedBody(checked));
        }
    }
    task_proof_after_context(c, p, command, definition)
}

fn task_proof_after_context<'a>(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    definition: &'a Value,
) -> Result<TaskProof<'a>, Error> {
    let key = match task_lookup(c, p, command, definition)? {
        TaskLookup::Authored(task) => return Ok(TaskProof::Authored(task)),
        TaskLookup::Allocated(key) => key,
    };
    // Fresh permission may already have populated the ordinary plain-task
    // computation. Its internal JSON representation remains unchanged.
    if let Some(task) = read_operation::memo_prepared(c, &key, || Ok(None))? {
        return Ok(TaskProof::Child(task));
    }
    read_operation::step(c, key.len())?;
    let view_key = key.replacen("expansion-task:", "expansion-task-view:", 1);
    let body = read_operation::memo_prepared(c, &view_key, || {
        let checked = checked_allocated_task(c, p, command, definition)?;
        Ok(Some(checked.body))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok(TaskProof::AllocatedBody(body))
}

enum TaskLookup<'a> {
    Authored(&'a Value),
    Allocated(String),
}

fn task_lookup<'a>(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    definition: &'a Value,
) -> Result<TaskLookup<'a>, Error> {
    let id = command.id()?;
    let path = command.path()?;
    match flow_model::task_context::select_task(definition, &path, p.limits) {
        Ok(task) if !command_reserved(c, &id)? => return Ok(TaskLookup::Authored(task)),
        Ok(_) => (),
        Err(Error("TASK_NOT_FOUND")) => (),
        Err(error) => return Err(error),
    }
    let key = task_cache_key_input(
        c,
        p,
        command,
        definition["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    Ok(TaskLookup::Allocated(key))
}

#[cfg(test)]
thread_local! {
    static COMMAND_KEY_PROBE: std::cell::RefCell<(usize, Vec<String>)> = const { std::cell::RefCell::new((0, Vec::new())) };
}

#[cfg(test)]
pub(super) fn take_command_key_probe() -> (usize, Vec<String>) {
    COMMAND_KEY_PROBE.with(|probe| std::mem::take(&mut *probe.borrow_mut()))
}

#[cfg(test)]
thread_local! {
    static FRESH_COMMAND_KEY_PROBE: std::cell::RefCell<(usize, Vec<String>)> = const { std::cell::RefCell::new((0, Vec::new())) };
}

#[cfg(test)]
pub(super) fn take_fresh_command_key_probe() -> (usize, Vec<String>) {
    FRESH_COMMAND_KEY_PROBE.with(|probe| std::mem::take(&mut *probe.borrow_mut()))
}

/// Formats computation identity only; native task selection and proof stay separate.
pub(super) fn task_cache_key(
    c: &Connection,
    p: &OperationalProfile,
    command: runtime_admissions::CommandView<'_>,
    definition_id: &str,
) -> Result<String, Error> {
    task_cache_key_input(c, p, TaskCommand::Legacy(command), definition_id)
}

#[cfg(test)]
pub(super) fn task_cache_key_for_raw_command(
    c: &Connection,
    p: &OperationalProfile,
    command: &runtime_admissions::RawCommandEncoding<'_>,
    definition_id: &str,
) -> Result<String, Error> {
    task_cache_key_input(c, p, TaskCommand::Canonical(command), definition_id)
}

fn task_cache_key_input(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    definition_id: &str,
) -> Result<String, Error> {
    if command.has_encoding() {
        // Charge all four comparisons before attempting representation reuse.
        read_operation::step(c, 4)?;
        if let Some(digest) = command.digest_for_limits(p.limits) {
            let key_bytes = "expansion-task:"
                .len()
                .checked_add(definition_id.len())
                .and_then(|length| length.checked_add(1))
                .and_then(|length| length.checked_add(digest.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            read_operation::step(c, key_bytes)?;
            let key = format!("expansion-task:{definition_id}:{digest}");
            #[cfg(test)]
            COMMAND_KEY_PROBE.with(|probe| probe.borrow_mut().1.push(key.clone()));
            return Ok(key);
        }
    }
    #[cfg(test)]
    COMMAND_KEY_PROBE.with(|probe| probe.borrow_mut().0 += 1);
    let bytes = command.canonical_bytes(p)?;
    read_operation::step(c, bytes.len())?;
    let key = format!(
        "expansion-task:{}:{}",
        definition_id,
        identity::blob_digest(&bytes)
    );
    #[cfg(test)]
    COMMAND_KEY_PROBE.with(|probe| probe.borrow_mut().1.push(key.clone()));
    Ok(key)
}

#[cfg(test)]
fn child_task_uncached(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
) -> Result<(Value, usize), Error> {
    let checked = checked_allocated_task(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
        definition,
    )?;
    let bytes = match checked.task_bytes {
        Some(bytes) => bytes,
        None => canonical(&checked.body["child"]["task"], p)?.len(),
    };
    read_operation::step(c, bytes)?;
    Ok((checked.body["child"]["task"].clone(), bytes))
}

struct CheckedAllocatedTask {
    body: read_operation::ReadValue,
    #[cfg(test)]
    task_bytes: Option<usize>,
}

fn checked_allocated_task(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    definition: &Value,
) -> Result<CheckedAllocatedTask, Error> {
    let id = command.id()?;
    let path = command.path()?;
    let Some(body) = read_child(c, p, &id)? else {
        return Err(Error("TASK_NOT_FOUND"));
    };
    if !command.workflow_matches(&body["child"]["workflow_id"])?
        || body["child"]["task"]["path"] != path.as_ref()
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    if let Some(checked) = expansion_publication::checked_allocation_static(
        c,
        p,
        body["child"]["workflow_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        definition,
        &body,
    )? {
        // The complete prefix already authenticated genesis/capability, binding,
        // allocation ordering and every native candidate before publication.
        return Ok(CheckedAllocatedTask {
            body: checked,
            #[cfg(test)]
            task_bytes: None,
        });
    }
    let workspace: String = c
        .query_row(
            "SELECT workspace_id FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
    if genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::EXPANSION_CHILDREN)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    let child = &body["child"];
    if !command.workflow_matches(&child["workflow_id"])? || child["task"]["path"] != path.as_ref() {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let workflow = child["workflow_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let seal_id = child["seal_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let (seal, binding_sequence) = expansion_publication::child_binding(c, p, workflow, seal_id)?;
    let sequence = body["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let payload = &seal["payload"];
    if sequence <= binding_sequence
        || payload["construction"]["definition_id"] != definition["record_id"]
        || child["incarnation"] != payload["workflow"]["incarnation"]
        || child["owner_generation"] != payload["workflow"]["owner_generation"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let template = child["template_path"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let member = payload["templates"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .find(|member| member["task_path"] == template)
        .ok_or(Error("CORRUPT_STORE"))?;
    let ordinal =
        flow_model::worker::unsigned(child["ordinal"].as_str().ok_or(Error("CORRUPT_STORE"))?)?;
    let count = flow_model::worker::unsigned(
        member["candidate_count"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if ordinal >= count {
        return Err(Error("CORRUPT_STORE"));
    }
    let verified =
        read_operation::memo_prepared(c, &verified_candidate_key(c, &body)?, || Ok(None))?;
    if let Some(proof) = verified {
        read_operation::step(c, body.encoded_bytes()?)?;
        if *proof != *body {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(CheckedAllocatedTask {
            body,
            #[cfg(test)]
            task_bytes: None,
        });
    }
    let inputs = child["row"]["inputs"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    let template = flow_model::expansion_template::KeyedTemplate::new_with_meter(
        definition,
        template,
        &inputs,
        p,
        &mut |n| read_operation::step(c, n),
    )?;
    if template.contract_id() != member["template_contract_id"] {
        return Err(Error("CORRUPT_STORE"));
    }
    let candidate = template.candidate(&child["row"], p, &mut |n| read_operation::step(c, n))?;
    if candidate.task() != &child["task"] {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(CheckedAllocatedTask {
        body,
        #[cfg(test)]
        task_bytes: Some(candidate.canonical_bytes().len()),
    })
}

pub(super) fn template_for_command(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<String, Error> {
    template_for_task_command(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
    )
}

pub(super) fn template_for_task_command(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
) -> Result<String, Error> {
    let id = command.id()?;
    let body = read_child(c, p, &id)?.ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?;
    if !command.workflow_matches(&body["child"]["workflow_id"])?
        || !command.path_matches(&body["child"]["task"]["path"])?
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    body["child"]["template_path"]
        .as_str()
        .map(str::to_owned)
        .ok_or(Error("CORRUPT_STORE"))
}

pub(super) fn require_allocated_before(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    cut: i64,
) -> Result<(), Error> {
    require_allocated_before_task_command(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
        cut,
    )
}

pub(super) fn require_allocated_before_task_command(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    cut: i64,
) -> Result<(), Error> {
    let id = command.id().map_err(|error| match error {
        Error("INVALID_COMMAND_INTENT") => Error("CORRUPT_STORE"),
        error => error,
    })?;
    let body = read_child(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
    let sequence = body["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if sequence.checked_add(1).is_none_or(|slot| slot > cut) {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// Verify the reader's reference by borrowing the current native proof. An
/// encoding snapshot never substitutes for loading that proof in this operation.
pub(super) fn verify_allocation_reference(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    expected: Option<&Value>,
) -> Result<(), Error> {
    verify_allocation_reference_for_task_command(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
        expected.map(json_read::JsonRead::Value),
    )
}

pub(super) fn verify_allocation_reference_for_task_command(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    expected: Option<json_read::JsonRead<'_>>,
) -> Result<(), Error> {
    let id = command.id()?;
    let child = read_child(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
    let encoding = child.allocation_encoding()?;
    // All four canonical limits matter, even when a foreign profile has the
    // same ID. Preserve the old canonical path for any different limit tuple.
    read_operation::step(c, 4)?;
    if !encoding.matches_limits(p.limits) {
        let reference = allocation_reference_for_task_command(c, p, command)?;
        return if expected
            .map(|expected| expected.equals_value(&reference))
            .transpose()?
            == Some(true)
        {
            Ok(())
        } else {
            Err(Error("CORRUPT_STORE"))
        };
    }
    let sequence = child["committed_sequence"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let seal = child["child"]["seal_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;

    // Fixed three-string counterpart of data_inputs::compare_proof_field:
    // root node, each field name plus access, scalar node, both UTF-8 lengths.
    // Shape failures never traverse untrusted children or allocate a reference.
    read_operation::step(c, 1)?;
    let supplied = expected.ok_or(Error("CORRUPT_STORE"))?;
    if supplied.object_len()? != Some(3) {
        return Err(Error("CORRUPT_STORE"));
    }
    for (name, actual) in [
        ("allocation_digest", encoding.digest()),
        ("allocation_sequence", sequence),
        ("seal_id", seal),
    ] {
        read_operation::step(c, name.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let candidate = supplied.member(name)?.ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(c, 1)?;
        let text = candidate.text(Error("CORRUPT_STORE"))?;
        read_operation::step(
            c,
            actual
                .len()
                .checked_add(text.len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if actual != text.as_ref() {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

pub(super) fn allocation_reference(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Value, Error> {
    allocation_reference_for_task_command(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
    )
}

fn allocation_reference_for_task_command(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
) -> Result<Value, Error> {
    let id = command.id()?;
    let child = read_child(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
    #[cfg(test)]
    ALLOCATION_REFERENCE_ENCODINGS.with(|count| count.set(count.get() + 1));
    let bytes = canonical(&child, p)?;
    read_operation::step(c, bytes.len())?;
    Ok(
        object!({"seal_id":child["child"]["seal_id"],"allocation_sequence":child["committed_sequence"],
        "allocation_digest":identity::blob_digest(&bytes)}),
    )
}

/// Review/permission boundaries reauthenticate complete producer membership,
/// not merely a well-formed stored row with a plausible ordinal. The selected
/// row is returned only after the complete seal reader has succeeded.
pub(super) fn fresh_task_for_command<'a>(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    command: &Value,
    definition: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>, Error> {
    with_fresh_task_for_command(c, p, root, command, definition, None, |task, _| Ok(task))
}

/// Immediate consumers remain inside the actual fresh selected-child context.
pub(super) fn with_fresh_task_for_command<'a, T>(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    command: &Value,
    definition: &'a Value,
    supplied: Option<&WorkflowInitialView>,
    consume: impl FnOnce(std::borrow::Cow<'a, Value>, &OperationalProfile) -> Result<T, Error>,
) -> Result<T, Error> {
    if let Some(initial) = supplied {
        if initial.generation_readiness(c, p)?.is_none()
            || initial["command"]["command_id"] != command["arguments"]["workflow_id"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    let path = command["arguments"]["task_path"]
        .as_str()
        .ok_or(Error("INVALID_TASK_PATH"))?;
    match flow_model::task_context::select_task(definition, path, p.limits) {
        Ok(task)
            if !command_reserved(
                c,
                command["command_id"]
                    .as_str()
                    .ok_or(Error("INVALID_COMMAND_INTENT"))?,
            )? =>
        {
            declared_expansions::reject_original_template(c, p, definition, path)?;
            // Authored consumers can still depend on the workflow's current
            // scope (for example a collector). Retain that native interval,
            // without making historical authored membership depend on it.
            let _scope = command["arguments"]["workflow_id"]
                .as_str()
                .map(|workflow| {
                    let loaded;
                    let initial = if let Some(initial) = supplied {
                        initial
                    } else {
                        loaded = workflows::initial(c, p, workflow)?
                            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
                        &loaded
                    };
                    expansion_publication::enter_initial_dependency(c, p, &initial)
                })
                .transpose()?;
            let owner = read_operation::cohort_context(c)?
                .map(|context| context.profile_owner(c))
                .transpose()?;
            let p = owner.as_deref().unwrap_or(p);
            return consume(std::borrow::Cow::Borrowed(task), p);
        }
        Ok(_) => (),
        Err(Error("TASK_NOT_FOUND"))
            if command["arguments"].get("workflow_id").is_none()
                && !command_reserved(
                    c,
                    command["command_id"]
                        .as_str()
                        .ok_or(Error("INVALID_COMMAND_INTENT"))?,
                )? =>
        {
            return Err(Error("TASK_NOT_FOUND"));
        }
        Err(Error("TASK_NOT_FOUND")) => (),
        Err(error) => return Err(error),
    }
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    read_operation::bind_root(c, p, root)?;
    let result = (|| {
        let loaded;
        let initial = if let Some(initial) = supplied {
            initial
        } else {
            loaded = workflows::initial(
                c,
                p,
                command["arguments"]["workflow_id"]
                    .as_str()
                    .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?,
            )?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
            &loaded
        };
        let native = initial.generation_readiness(c, p)?.is_some();
        let profile_owner = if native {
            Some(read_operation::generation_source(c, p)?.0)
        } else {
            None
        };
        let p = profile_owner.as_deref().unwrap_or(p);
        if std::ptr::eq(&initial["construction"]["definition"], definition) {
            read_operation::step(c, 1)?;
        } else {
            read_operation::step(c, initial.construction_proof()?.encoded_bytes()?)?;
            if initial["construction"]["definition"] != *definition {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let body = read_child_with_initial(
            c,
            p,
            command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?,
            &initial,
        )?
        .ok_or(Error("CORRUPT_STORE"))?;
        let child = &body["child"];
        if child["workflow_id"] != command["arguments"]["workflow_id"]
            || child["task"]["path"] != command["arguments"]["task_path"]
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let workspace: String = c
            .query_row(
                "SELECT workspace_id FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
        if genesis["record_contracts"]["required_contracts"]
            .get(crate::storage_format::EXPANSION_CHILDREN)
            != Some(&object!(1))
        {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        let seal_id = child["seal_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let workflow = child["workflow_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let intent:String = c.query_row("SELECT f.entity_id FROM records r JOIN facts f ON f.sequence=r.created_sequence WHERE r.record_id=?1 AND f.kind='WORKFLOW_KEYED_EXPANSION_SEALED'",[seal_id],|row|row.get(0)).map_err(db_error)?;
        let ordinal =
            flow_model::worker::unsigned(child["ordinal"].as_str().ok_or(Error("CORRUPT_STORE"))?)?;
        let verified = expansion_publication::verified_child_with_initial(
            c,
            p,
            root,
            &intent,
            child["template_path"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            ordinal,
            native.then_some(&initial),
        )?;
        let _scope = verified.enter_context(c, p, root)?;
        let (bound_seal, binding_sequence) =
            expansion_publication::child_binding(c, p, workflow, seal_id)?;
        if body["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|sequence| sequence <= binding_sequence)
            || child["incarnation"] != bound_seal["payload"]["workflow"]["incarnation"]
            || child["owner_generation"] != bound_seal["payload"]["workflow"]["owner_generation"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if verified.seal["record"]["record_id"] != seal_id
            || verified.seal["record"]["payload"]["construction"]["definition_id"]
                != definition["record_id"]
            || verified.task != child["task"]
            || verified.row != child["row"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if native {
            // GEN deliberately bypasses ordinary memoization. The complete
            // prefix has already retained the native candidate for immediate
            // consumers; an unused memo-key and owned clone add no proof.
            return consume(std::borrow::Cow::Owned(verified.task), p);
        }
        // The complete fresh seal walk reconstructed this candidate and it was
        // compared with its retained allocation above. Share that candidate with
        // later immutable consumers in this operation instead of reconstructing
        // it once before the walk and again inside it.
        #[cfg(test)]
        FRESH_COMMAND_KEY_PROBE.with(|probe| probe.borrow_mut().0 += 1);
        let bytes = canonical(command, p)?;
        read_operation::step(c, bytes.len())?;
        let key = format!(
            "expansion-task:{}:{}",
            definition["record_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            identity::blob_digest(&bytes)
        );
        #[cfg(test)]
        FRESH_COMMAND_KEY_PROBE.with(|probe| probe.borrow_mut().1.push(key.clone()));
        let task = read_operation::memo_prepared(c, &key, || {
            let bytes = canonical(&verified.task, p)?.len();
            read_operation::step(c, bytes)?;
            Ok(Some(read_operation::ReadValue::with_size_bound(
                verified.task.clone(),
                bytes,
            )))
        })?
        .ok_or(Error("CORRUPT_STORE"))?;
        if *task != verified.task {
            return Err(Error("CORRUPT_STORE"));
        }
        // The fresh complete seal walk already produced this owned task. Keep
        // the independently charged cached clone for later readers, but move
        // the original into this caller instead of cloning the cached tree and
        // discarding the original immediately afterward.
        consume(std::borrow::Cow::Owned(verified.task), p)
    })();
    operation.finish(c, result)
}
