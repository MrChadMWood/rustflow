//! Atomically install a selected preview graph and its retained-input link.

use super::*;
use flow_store::native_task::local_preview::{NamedRerunBackend, PreviewRerun};

const MAX_LINK_BYTES: i32 = 1_048_576;

impl PostgresTasks {
    /// Create a linked rerun in a dedicated precreated database, atomically with
    /// its deployment and complete selected graph. The caller must have verified
    /// the link against an exact parent snapshot and verified any single-task
    /// body repair pin. For artifact plans the caller must verify the bytes of
    /// required inputs; recomputed history is not a target input. No parent or
    /// CAS access, and no dispatch.
    pub fn initialize_local_preview_rerun(
        mut client: Client,
        link: &PreviewRerun,
    ) -> Result<Self, Error> {
        validate_link(link)?;
        let bytes = serde_json::to_vec(link).map_err(|_| Rejection::Invalid)?;
        validate(bytes.len() <= MAX_LINK_BYTES as usize)?;
        let invocations = target_invocations(link).map_err(|_| Rejection::Invalid)?;
        let tasks = submissions(link, &invocations)?;

        let mut tx = transaction(&mut client)?;
        if link.named_input.is_some() {
            require_preview_socket(&mut tx)?;
        }
        let deployment = initialize_preview(&mut tx, Some(&link.parent))?;
        tx.batch_execute(&format!(
            "CREATE TABLE flow_native_v1.preview_rerun_link (
                singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton)
                    REFERENCES flow_native_v1.local_preview_v1 (singleton),
                plan bytea NOT NULL CHECK (octet_length(plan) BETWEEN 1 AND {MAX_LINK_BYTES})
            )"
        ))?;
        if let Some(objects) = &link.objects {
            ordinary_object::ObjectPlanPins::linked_local_json(&deployment, &tasks, objects)?
                .insert(&mut tx, &BTreeMap::new())?;
        } else {
            insert_plan(&mut tx, &tasks, &BTreeMap::new())?;
        }
        if tx.execute(
            "INSERT INTO flow_native_v1.preview_rerun_link (plan) VALUES ($1)",
            &[&bytes],
        )? != 1
        {
            return Err(Error::Invariant);
        }
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment,
            object_storage: Default::default(),
            report: Default::default(),
        })
    }

    /// Read the historical link without touching the parent or changing task
    /// state. Return it only if it reconstructs the exact target graph and pins.
    pub fn local_preview_rerun_link(&self) -> Result<Option<PreviewRerun>, Error> {
        self.inspect_preview(|tx| read_validated_link(tx))
    }

    /// Verify the attached active deployment, retained link for the exact parent
    /// revision, exact target graph, and current ordinary state in one read-only
    /// snapshot. This never reads the parent or grants dispatch authority.
    pub fn verify_local_preview_linked_resume(
        &self,
        parent_revision: &str,
    ) -> Result<PreviewRerun, Error> {
        self.inspect_preview(|tx| {
            let link = read_validated_link(tx)?.ok_or(Rejection::Conflict)?;
            if link.parent_revision != parent_revision {
                return Err(Rejection::Conflict.into());
            }
            if read_tasks(tx, &self.deployment, None)?.len() != link.tasks.len() {
                return Err(Error::Invariant);
            }
            Ok(link)
        })
    }

    pub(crate) fn require_unlinked_preview_restore(tx: &mut Transaction<'_>) -> Result<(), Error> {
        // The generic restore path is not the dedicated local-preview protocol.
        let head = placement::read_head_state(tx)?;
        if head.installed_preview {
            return Err(Error::UnsupportedFormat);
        }
        if has_marker(tx)? {
            check_preview_objects(tx)?;
            if check_link_presence(tx)?
                || head.revision.is_some()
                || has_loss_recovery(tx)?
                || predecessors::has_controls(tx)?
            {
                return Err(Error::UnsupportedFormat);
            }
        } else if tx
            .query_one(
                "SELECT to_regclass('flow_native_v1.preview_rerun_link') IS NOT NULL",
                &[],
            )?
            .try_get::<_, bool>(0)?
        {
            return Err(Error::UnsupportedFormat);
        }
        Ok(())
    }
}

pub(super) fn read_validated_link(
    tx: &mut impl TransactionSql,
) -> Result<Option<PreviewRerun>, Error> {
    let Some(link) = read_link(tx)? else {
        return Ok(None);
    };
    if link.named_input.is_some() {
        require_preview_socket(tx)?;
        validate(
            tx.query_one(
                "SELECT NOT ordinary_inputs_sealed
                AND NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                    WHERE epoch > 1 OR named_only OR checkpoint_v1)
                AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt
                    WHERE epoch <> 1 OR placement_revision IS NOT NULL OR dispatch_gate IS NOT NULL)
                AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance
                    WHERE captured OR reconciled OR named_bundle OR consumption IS NOT NULL)
             FROM flow_native_v1.local_preview_v1 WHERE singleton",
                &[],
            )?
            .try_get(0)?,
        )?;
    }
    let invocations = target_invocations(&link).map_err(|_| Error::Invariant)?;
    let tasks = submissions(&link, &invocations).map_err(|_| Error::Invariant)?;
    let retained = ordinary_object::read_for_namespace(tx, &link.parent.namespace)?;
    let object_pins_match = match (&link.objects, retained) {
        (None, None) => true,
        (Some(objects), Some(plan)) => {
            plan.local_cas()
                && plan.revision == invocations[0].id.revision
                && &plan.objects == objects
        }
        _ => false,
    };
    if !object_pins_match {
        return Err(Error::Invariant);
    }
    let expected = tasks.len() as i64;
    // Check the graph's closed world and bound the pins before reading
    // them into Rust. Task progress does not change these declarations.
    let closed: bool = tx.query_one(
        "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation WHERE id = $1)
             AND EXISTS (SELECT 1 FROM flow_native_v1.placement_head WHERE singleton AND revision IS NULL)
             AND NOT EXISTS (SELECT 1 FROM flow_native_v1.placement_policy)
             AND NOT EXISTS (SELECT 1 FROM flow_native_v1.declared_write)
             AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation)
             AND $2::bigint = (SELECT count(*) FROM (SELECT 1 FROM flow_native_v1.invocation LIMIT $2::bigint + 1) bounded)
             AND NOT EXISTS (
                 SELECT 1 FROM flow_native_v1.invocation i WHERE
                     octet_length(i.definition) <> 71 OR octet_length(i.inputs) <> 71
                     OR octet_length(i.output_contract) <> 71 OR cardinality(i.predecessors) >= 64
                     OR array_ndims(i.predecessors) > 1 OR array_lower(i.predecessors, 1) <> 1
                     OR EXISTS (SELECT 1 FROM unnest(i.predecessors) p(name)
                                WHERE p.name IS NULL OR octet_length(p.name) > 64))",
        &[&link.parent.incarnation, &expected],
    )?.try_get(0)?;
    if !closed {
        return Err(Error::Invariant);
    }
    for task in tasks {
        match ordinary_retry::verify_preview_pins(
            tx,
            task.invocation,
            task.predecessors,
            task.retry,
            None,
        ) {
            Ok(()) => (),
            Err(Error::Rejected(_)) => return Err(Error::Invariant),
            Err(error) => return Err(error),
        }
    }
    Ok(Some(link))
}

/// Shared fresh-preview DDL. An existing native schema, even an empty or
/// malformed one, rules out initialization before any writes. A concurrent
/// initializer that passed the check still cannot share the new schema: the
/// native CREATE SCHEMA is exclusive and not IF NOT EXISTS.
pub(crate) fn initialize_preview(
    tx: &mut impl TransactionSql,
    parent: Option<&Deployment>,
) -> Result<Deployment, Error> {
    require_preview_server(tx)?;
    if tx
        .query_one("SELECT to_regnamespace('flow_native_v1') IS NOT NULL", &[])?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::UnsupportedFormat);
    }
    let deployment = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: tx
            .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])?
            .try_get(0)?,
    };
    validate(parent != Some(&deployment))?;
    PostgresTasks::initialize_schema(tx, &deployment)?;
    tx.batch_execute(include_str!("marker.sql"))?;
    tx.execute(
        "INSERT INTO flow_native_v1.local_preview_v1 (incarnation, linked) VALUES ($1, $2)",
        &[&deployment.incarnation, &parent.is_some()],
    )?;
    Ok(deployment)
}

// Keep the expected mode outside the manifest relation. Losing that relation
// (or its singleton) must not make a linked store look like an ordinary one.
fn expects_link(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    let row = tx
        .query_opt(
            "SELECT p.linked, c.relkind::text, c.relpersistence::text
             FROM flow_native_v1.local_preview_v1 p
             LEFT JOIN pg_catalog.pg_class c ON c.oid = to_regclass('flow_native_v1.preview_rerun_link')
             WHERE p.singleton",
            &[],
        )?
        .ok_or(Error::UnsupportedFormat)?;
    match (row.try_get(0)?, row.try_get(1)?, row.try_get(2)?) {
        (false, None, None) => Ok(false),
        (true, Some("r"), Some("p")) => Ok(true),
        _ => Err(Error::Invariant),
    }
}

pub(super) fn check_link_presence(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    let linked = expects_link(tx)?;
    if linked
        && !tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.preview_rerun_link WHERE singleton)",
                &[],
            )?
            .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    Ok(linked)
}

/// Decode the exact retained link in the caller's snapshot.
pub(super) fn read_link(tx: &mut impl TransactionSql) -> Result<Option<PreviewRerun>, Error> {
    if !expects_link(tx)? {
        return Ok(None);
    }
    // Bound transfer before decoding, even if the SQL CHECK was bypassed.
    let rows = tx.query(
        "SELECT singleton, CASE WHEN octet_length(plan) BETWEEN 1 AND $1 THEN plan END
         FROM flow_native_v1.preview_rerun_link LIMIT 2",
        &[&MAX_LINK_BYTES],
    )?;
    let [row] = rows.as_slice() else {
        return Err(Error::Invariant);
    };
    if !row.try_get::<_, bool>(0)? {
        return Err(Error::Invariant);
    }
    let bytes = row
        .try_get::<_, Option<&[u8]>>(1)?
        .ok_or(Error::Invariant)?;
    let link: PreviewRerun = serde_json::from_slice(bytes).map_err(|_| Error::Invariant)?;
    validate_link(&link).map_err(|_| Error::Invariant)?;
    // Reject duplicate map keys, ignored defaults, and noncanonical encodings.
    if serde_json::to_vec(&link).map_err(|_| Error::Invariant)? != bytes {
        return Err(Error::Invariant);
    }
    Ok(Some(link))
}

fn validate_link(link: &PreviewRerun) -> Result<(), Error> {
    validate(
        link.named_input
            .as_ref()
            .is_none_or(|pin| pin.backend() == NamedRerunBackend::Postgres),
    )?;
    validate(link.objects.as_ref().is_none_or(|objects| {
        objects.is_builtin_json()
            && link
                .repair
                .as_ref()
                .is_none_or(|repair| repair.tasks().len() == 1)
    }))?;
    // The shared manifest validates the mode, retained and recomputed records,
    // and the selected repair task and its source digest.
    let revision = link.revision().map_err(|_| Rejection::Invalid)?;
    validate(revision != link.parent_revision)
}

fn target_invocations(
    link: &PreviewRerun,
) -> Result<Vec<Invocation>, flow_store::native_task::CommandError> {
    link.invocations_with_object_contract(PostgresTasks::local_json_output_contract)
}

fn submissions<'a>(
    link: &'a PreviewRerun,
    invocations: &'a [Invocation],
) -> Result<Vec<PreviewSubmission<'a>>, Error> {
    let tasks = invocations
        .iter()
        .zip(&link.tasks)
        .map(|(invocation, task)| PreviewSubmission {
            invocation,
            predecessors: &task.predecessors,
            retry: task.retry,
        })
        .collect::<Vec<_>>();
    validate_preview_plan(&tasks)?;
    // A linked scalar target keeps the fixed one-retry policy only; a linked
    // object target keeps its source's exact policy, including the bounded
    // budget of the unconfigured object route.
    validate(
        link.objects.is_some()
            || !tasks
                .iter()
                .any(|task| task.retry.is_some_and(|policy| policy.is_extended())),
    )?;
    if link.objects.is_none() {
        validate(ordinary_retry::preview_invocation(tasks[0].invocation))?;
    }
    Ok(tasks)
}
