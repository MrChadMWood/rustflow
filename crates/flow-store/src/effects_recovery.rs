//! Metadata-only observation across owner restart. Never returns execution authority.
use super::*;

const OWNER_KIND: &str = "EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1";

#[cfg(test)]
#[path = "effects_owner_controls.rs"]
mod controls;

pub(in crate::workspace) fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    expansion_families::capability(
        c,
        p,
        crate::storage_format::EFFECT_RECONCILIATION_PUBLICATION,
    )
}

pub(in crate::workspace) fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !enabled(c, p)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

// An old manifest permits the old decoder, not ignoring undeclared new facts.
pub(super) fn require_declared_roles(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
) -> Result<(), Error> {
    let present: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE kind=?1 AND entity_id=?2)",
            params![OWNER_KIND, command],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if present {
        require(c, p)?;
    }
    Ok(())
}

fn owner_projection(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    owner: &OwnerStamp,
) -> Result<(), Error> {
    let (length, digest_length): (i64,i64) = c.query_row(
        "SELECT length(body),length(CAST(body_digest AS BLOB)) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from=?1 AND tombstone=0",
        [sequence], |r|Ok((r.get(0)?,r.get(1)?)),
    ).map_err(db_error)?;
    if length < 0 || digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    if length as u64 > p.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::step(
        c,
        usize::try_from(length).map_err(|_| Error("RESOURCE_LIMIT"))?,
    )?;
    let (raw,digest):(Vec<u8>,String) = c.query_row(
        "SELECT body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from=?1",
        [sequence], |r|Ok((r.get(0)?,r.get(1)?)),
    ).map_err(db_error)?;
    if identity::blob_digest(&raw) != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = json::parse(&raw, p.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    exact_fields(
        body.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "workspace_id",
            "incarnation",
            "generation",
            "head_acceptance",
            "last_sequence",
            "profile_id",
            "record_count",
            "accepted_event_count",
            "candidate_output_count",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    let scope: bool = c
        .query_row(
            "SELECT workspace_id=?1 FROM workspace_header WHERE singleton=1",
            [body["workspace_id"].as_str()],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let interval: bool = c.query_row(
        "SELECT valid_to IS (SELECT min(valid_from) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from>?1) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace' AND valid_from=?1",
        [sequence], |r|r.get(0),
    ).map_err(db_error)?;
    if canonical(&body, p)? != raw
        || !scope
        || !interval
        || body["incarnation"] != owner.incarnation
        || number(&body["generation"])? != owner.generation
        || number(&body["last_sequence"])? != sequence
        || body["profile_id"] != p.profile_id
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn owner_body(view: &Value, prior: &OwnerStamp, cut: i64) -> Result<Value, Error> {
    Ok(object!({"kind":OWNER_KIND,"command_id":view["command_id"],
        "operation_id":view["operation_id"],"dispatch_sequence":view["dispatch"]["committed_sequence"],
        "binding":view["dispatch"]["binding"],"incarnation":prior.incarnation,
        "previous_owner_generation":prior.generation.to_string(),
        "owner_generation":prior.generation.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string(),
        "evidence_cut":cut.to_string(),
        "committed_sequence":cut.checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?.to_string()}))
}

/// Authenticate observation ownership at its own evidence cut. This does not
/// establish eligibility to publish a retained proposal or renew execution.
pub(super) fn validate_observer_role(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    sequence: i64,
) -> Result<(), Error> {
    require(c, p)?;
    let cut = sequence
        .checked_sub(2)
        .filter(|cut| *cut > 0)
        .ok_or(Error("CORRUPT_STORE"))?;
    let view = read(c, p, command, cut)?.ok_or(Error("CORRUPT_STORE"))?;
    let admission = runtime_admissions::load(c, p, command)?.ok_or(Error("CORRUPT_STORE"))?;
    let incarnation = admission["incarnation"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if number(&admission["committed_sequence"])? > cut
        || view["dispatch"]["binding"] != admission["binding"]
        || view["dispatch"]["admission_digest"] != identity::blob_digest(&canonical(&admission, p)?)
        || view["approval"]["incarnation"] != incarnation
    {
        return Err(Error("EFFECT_ADMISSION_MISMATCH"));
    }
    let owner_at = |at: i64| -> Result<(i64, OwnerStamp), Error> {
        let (born, generation, same): (i64, i64, bool) = c.query_row(
            "SELECT sequence,owner_generation,incarnation=?2 FROM facts WHERE kind='OWNER_ACQUIRED' AND sequence<=?1 ORDER BY sequence DESC LIMIT 1",
            params![at, incarnation], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).map_err(db_error)?;
        if !same
            || file_outputs::read_fact(c, p, born, "OWNER_ACQUIRED", incarnation)?
                != object!({"generation":generation.to_string()})
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok((
            born,
            OwnerStamp {
                incarnation: incarnation.to_owned(),
                generation,
            },
        ))
    };
    let (_, producer) = owner_at(number(&admission["committed_sequence"])?)?;
    if producer.generation != number(&admission["owner_generation"])? {
        return Err(Error("CORRUPT_STORE"));
    }
    let (_, prior) = owner_at(cut)?;
    let expected = owner_body(&view, &prior, cut)?;
    let (born, acquired) = owner_at(sequence)?;
    let columns: bool = c
        .query_row(
            "SELECT owner_generation=?2 AND incarnation=?3 FROM facts WHERE sequence=?1",
            params![sequence, acquired.generation, incarnation],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if born != sequence - 1
        || !columns
        || acquired.generation != number(&expected["owner_generation"])?
        || file_outputs::read_fact(c, p, sequence, OWNER_KIND, command)? != expected
    {
        return Err(Error("CORRUPT_STORE"));
    }
    owner_projection(c, p, sequence, &acquired)
}

// A generic owner event cannot distinguish observation from execution. Commit
// this narrow role with acquisition, including on idempotent observation replay.
fn acquire_observer(
    root: &Root,
    owner: &Owner,
    c: &mut Connection,
    p: &OperationalProfile,
    view: &Value,
) -> Result<OwnerStamp, Error> {
    require(c, p)?;
    owner.verify(root)?;
    let prior = stamp(c)?;
    let cut = publication::cut(c)?;
    let body = owner_body(view, &prior, cut)?;
    let current = OwnerStamp {
        incarnation: prior.incarnation.clone(),
        generation: number(&body["owner_generation"])?,
    };
    let acquired = object!({"generation":current.generation.to_string()});
    let bytes = write_canonical(&body, p)?
        .len()
        .checked_add(write_canonical(&acquired, p)?.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > p.limit("transaction_batch_bytes")? || 2 > p.limit("transaction_batch_events")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    admit_write(root, c, p)?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != prior || publication::cut(&tx)? != cut {
        return Err(Error("STALE_OWNER"));
    }
    fact(
        &tx,
        cut + 1,
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )?;
    fact(
        &tx,
        cut + 2,
        &current,
        view["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        OWNER_KIND,
        &body,
        p,
    )?;
    tx.execute(
        "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
        params![current.generation, cut + 2],
    )
    .map_err(db_error)?;
    projection(&tx, "workspace", cut + 2, &state(&tx)?, p)?;
    tx.commit().map_err(db_error)?;
    Ok(current)
}

/// Authenticate only scoped observation ownership after the original retained
/// producer evidence. This is historical proof, never an execution permission.
pub(in crate::workspace) fn publication_predecessor(
    c: &Connection,
    p: &OperationalProfile,
    retained: &Value,
    cut: i64,
) -> Result<i64, Error> {
    require(c, p)?;
    let command = retained["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut generation = number(&retained["owner_generation"])?;
    let mut sequence = number(&retained["committed_sequence"])?;
    let view = read(c, p, command, cut)?.ok_or(Error("EFFECT_NOT_FOUND"))?;
    let admission = runtime_admissions::load(c, p, command)?.ok_or(Error("CORRUPT_STORE"))?;
    if view["dispatch"]["binding"] != admission["binding"]
        || view["dispatch"]["admission_digest"] != identity::blob_digest(&canonical(&admission, p)?)
        || view["approval"]["incarnation"] != retained["incarnation"]
    {
        return Err(Error("EFFECT_ADMISSION_MISMATCH"));
    }
    let incarnation = retained["incarnation"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let (producer_sequence,producer_generation,producer_incarnation):(i64,i64,bool) = c.query_row(
        "SELECT sequence,owner_generation,incarnation=?2 FROM facts WHERE kind='OWNER_ACQUIRED' AND sequence<=?1 ORDER BY sequence DESC LIMIT 1",
        params![number(&admission["committed_sequence"])?,incarnation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).map_err(db_error)?;
    if producer_generation != generation
        || !producer_incarnation
        || file_outputs::read_fact(c, p, producer_sequence, "OWNER_ACQUIRED", incarnation)?
            != object!({"generation":generation.to_string()})
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut count = 0;
    while sequence < cut {
        if count == p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        count += 1;
        read_operation::step(c, 1)?;
        sequence += 1;
        let (kind, entity, owner, same_incarnation): (String,String,i64,bool) = c.query_row(
            "SELECT kind,entity_id,owner_generation,incarnation=?2 FROM facts WHERE sequence=?1 AND length(CAST(kind AS BLOB))<=128 AND length(CAST(entity_id AS BLOB))<=256",
            params![sequence,incarnation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(db_error)?;
        if !same_incarnation {
            return Err(Error("CORRUPT_STORE"));
        }
        if kind == "OWNER_ACQUIRED" {
            let prior = OwnerStamp {
                incarnation: incarnation.to_owned(),
                generation,
            };
            let expected = owner_body(&view, &prior, sequence - 1)?;
            generation = number(&expected["owner_generation"])?;
            if owner != generation
                || sequence >= cut
                || entity != incarnation
                || file_outputs::read_fact(c, p, sequence, "OWNER_ACQUIRED", incarnation)?
                    != object!({"generation":generation.to_string()})
                || file_outputs::read_fact(c, p, sequence + 1, OWNER_KIND, command)? != expected
            {
                return Err(Error("CORRUPT_STORE"));
            }
            sequence += 1;
            // The role fact's native columns must match even though the body
            // already authenticates the exact previous/current generation.
            let valid: bool = c
                .query_row(
                    "SELECT owner_generation=?2 AND incarnation=?3 FROM facts WHERE sequence=?1",
                    params![sequence, generation, incarnation],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            if !valid {
                return Err(Error("CORRUPT_STORE"));
            }
            owner_projection(
                c,
                p,
                sequence,
                &OwnerStamp {
                    incarnation: incarnation.to_owned(),
                    generation,
                },
            )?;
        } else {
            if owner != generation || entity != command || (kind != OBSERVED && kind != UNKNOWN) {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            // read() independently validates the exact scoped observation and
            // its immutable projection, including UNKNOWN followed by terminal.
            let observed = if kind == UNKNOWN {
                &view["unknown_observation"]
            } else {
                &view["observation"]
            };
            if number(&observed["committed_sequence"])? != sequence
                || observed["incarnation"] != incarnation
                || number(&observed["owner_generation"])? != generation
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    Ok(generation)
}

impl Store<'_> {
    /// Record explicit service evidence in a workspace whose task admission is
    /// still held. Unlike ordinary Store::open, this does not require completion;
    /// unlike execution recovery, it returns no Store or renewed run segment.
    pub fn reconcile_external_effect_at(
        path: &Path,
        profile: &OperationalProfile,
        command: &str,
        operation_id: &str,
        certainty: EffectCertainty,
        evidence: &Value,
    ) -> Result<Value, Error> {
        admit(profile)?;
        canonical(evidence, profile)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut connection = sqlite::connect(&root.sqlite_path()?, profile, true, false)?;
        sqlite::validate_schema(&connection)?;
        check_header(&connection, &header, profile)?;
        let operation = read_operation::Operation::begin_at_root(
            &connection,
            profile,
            &root,
            std::time::Instant::now(),
        )?;
        let validated = (|| {
            let view = read(
                &connection,
                profile,
                command,
                publication::cut(&connection)?,
            )?
            .ok_or(Error("EFFECT_NOT_FOUND"))?;
            if view["operation_id"] != operation_id || view["dispatch"].is_null() {
                return Err(Error("EFFECT_OBSERVATION_BINDING_MISMATCH"));
            }
            if view["approval"]["incarnation"] != stamp(&connection)?.incarnation {
                return Err(Error("EFFECT_OBSERVATION_BINDING_MISMATCH"));
            }
            if evidence.as_object().is_none_or(|map| map.is_empty()) {
                return Err(Error("INVALID_EFFECT_OBSERVATION"));
            }
            retention_state::reject_pending(&connection, profile)?;
            Ok(view)
        })();
        let view = operation.finish(&connection, validated)?;
        // Acquiring a generation is its own native owner event, as in Store::open.
        // A failed observation may retain that event, but never alters a run
        // budget, admission, launch, reservation or completion.
        let current = if enabled(&connection, profile)? {
            acquire_observer(&root, &owner, &mut connection, profile, &view)?
        } else {
            // Preserve legacy effects:1 semantics. This generic acquisition is
            // deliberately not eligible for the new retained-publication lane.
            acquire_generation(&root, &owner, &mut connection, profile)?
        };
        let mut observer = Store {
            connection,
            _guard: guard,
            _owner: owner,
            root,
            profile,
            stamp: current,
            owner_started: std::time::Instant::now(),
        };
        observer.reconcile_external_effect(command, operation_id, certainty, evidence)
    }
}
