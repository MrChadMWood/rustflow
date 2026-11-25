//! Definition-declared template roles. Discovery/sealing and execution remain
//! separate native operations; a declaration cannot launch its original task.
use super::expansion_discovery::DiscoveryContext;
use super::*;

#[path = "declared_expansion_generations.rs"]
mod generations;

#[cfg(test)]
#[path = "role_hash_snapshot_controls.rs"]
mod role_hash_snapshot_controls;

fn slot(id: &str) -> String {
    format!("declared-keyed-role:{id}")
}

pub(super) fn command_reserved(c: &Connection, id: &str) -> Result<bool, Error> {
    c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1)", [slot(id)], |row| row.get(0)).map_err(db_error)
}

fn role_id(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    role: &str,
    path: Option<&str>,
    selected: &[&str],
) -> Result<String, Error> {
    let tuple = object!({"kind":"DECLARED_KEYED_COMMAND_ROLE:1","workflow_id":command["command_id"],
        "definition_id":definition["record_id"],"role":role,"task_path":path,"templates":selected});
    let bytes = canonical(&tuple, p)?;
    read_operation::step(c, bytes.len())?;
    let digest = identity::blob_digest(&bytes);
    Ok(format!("command:r128:{}", &digest[7..39]))
}

/// Derive only from immutable semantic and selected-command inputs. This also
/// rederives historical intention metadata; it never consults owner/time/source.
pub(super) fn derive(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    commands: &Value,
) -> Result<Option<Value>, Error> {
    let Some(candidate) = definition["payload"].get("keyed_expansions") else {
        return Ok(None);
    };
    require_definition(c, p, definition)?;
    if candidate["format_version"] == 2 {
        return generations::derive(
            p,
            generations::Inputs {
                command,
                definition,
                commands,
            },
            &mut |n| read_operation::step(c, n),
        )
        .map(|roles| roles.map(generations::DerivedRoles::into_value));
    }
    let declared = flow_model::keyed_expansions::KeyedExpansions::parse(candidate, p, &mut |n| {
        read_operation::step(c, n)
    })?;
    let commands = commands
        .as_object()
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
    let selected: Vec<_> = declared
        .templates()
        .iter()
        .filter(|template| commands.contains_key(template.task_path))
        .map(|template| template.task_path)
        .collect();
    if selected.is_empty() {
        return Ok(None);
    }
    let mut occupied = std::collections::BTreeSet::new();
    occupied.insert(
        command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
    );
    for id in commands.values() {
        read_operation::step(c, 1)?;
        occupied.insert(id.as_str().ok_or(Error("INVALID_WORKFLOW_SCOPE"))?);
    }
    let seal = role_id(c, p, command, definition, "SEAL", None, &selected)?;
    if occupied.contains(seal.as_str()) {
        return Err(Error("INTENT_COLLISION"));
    }
    let mut metadata_ids = std::collections::BTreeSet::from([seal.clone()]);
    let mut templates = serde_json::Map::new();
    for template in declared.templates() {
        if !commands.contains_key(template.task_path) {
            continue;
        }
        let producer = commands
            .get(template.producer_path)
            .and_then(Value::as_str)
            .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
        let discovery = role_id(
            c,
            p,
            command,
            definition,
            "DISCOVERY",
            Some(template.task_path),
            &selected,
        )?;
        if occupied.contains(discovery.as_str()) || !metadata_ids.insert(discovery.clone()) {
            return Err(Error("INTENT_COLLISION"));
        }
        read_operation::step(
            c,
            template
                .task_path
                .len()
                .checked_add(512)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        templates.insert(
            template.task_path.to_owned(),
            object!({"template_command_id":commands[template.task_path],
            "producer_command_id":producer,"discovery_intent":discovery}),
        );
    }
    Ok(Some(
        object!({"format_version":1,"seal_intent":seal,"templates":templates}),
    ))
}

struct ReservationInputs<'a> {
    command: &'a Value,
    sequence: &'a Value,
    roles: Option<&'a Value>,
    definition: &'a Value,
    commands: &'a Value,
}
impl<'a> ReservationInputs<'a> {
    fn for_body(body: &'a Value, definition: &'a Value) -> Self {
        Self {
            command: &body["command"],
            sequence: &body["committed_sequence"],
            roles: body.get("declared_expansions"),
            definition,
            commands: &body["task_commands"],
        }
    }
}

fn entries(
    c: &Connection,
    p: &OperationalProfile,
    inputs: ReservationInputs<'_>,
) -> Result<Vec<(String, Value)>, Error> {
    let ReservationInputs {
        command,
        sequence,
        roles,
        definition,
        commands,
    } = inputs;
    let Some(roles) = roles else {
        return Ok(Vec::new());
    };
    if roles["format_version"] == 2 {
        if definition["payload"]["keyed_expansions"]["format_version"] != 2 {
            return Err(Error("CORRUPT_STORE"));
        }
        // Do not make the new reservation grammar an alternate admission route.
        require_definition(c, p, definition)?;
        let derived = generations::derive(
            p,
            generations::Inputs {
                command,
                definition,
                commands,
            },
            &mut |n| read_operation::step(c, n),
        )?
        .ok_or(Error("CORRUPT_STORE"))?;
        derived.verify_metadata(roles, &mut |n| read_operation::step(c, n))?;
        return derived.entries(sequence, &mut |n| read_operation::step(c, n));
    }
    let mut entries = Vec::new();
    let mut add = |id: &Value, role: &str, path: Option<&str>| -> Result<(), Error> {
        let id = id.as_str().ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            c,
            id.len()
                .checked_add(path.map_or(0, str::len))
                .and_then(|n| n.checked_add(512))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        entries.push((slot(id), object!({"kind":"DECLARED_KEYED_ROLE:1","command_id":id,
            "workflow_id":command["command_id"],"intended_sequence":sequence,"role":role,"task_path":path})));
        Ok(())
    };
    add(&roles["seal_intent"], "SEAL", None)?;
    for (path, template) in roles["templates"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        add(&template["template_command_id"], "TEMPLATE", Some(path))?;
        add(&template["discovery_intent"], "DISCOVERY", Some(path))?;
    }
    Ok(entries)
}

/// Native-only preparation paired with the private intention body. No raw or
/// historical reader can construct this from metadata. Generation descriptors
/// move out of the original derivative; neither the graph nor metadata is copied.
pub(super) struct PreparedDeclaration {
    generations: Option<generations::Reservations>,
}

pub(super) fn prepare(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    commands: &Value,
) -> Result<(Option<Value>, PreparedDeclaration), Error> {
    let (roles, generations) = if definition["payload"]["keyed_expansions"]["format_version"] == 2 {
        require_definition(c, p, definition)?;
        match generations::derive(
            p,
            generations::Inputs {
                command,
                definition,
                commands,
            },
            &mut |n| read_operation::step(c, n),
        )? {
            Some(derived) => {
                let (metadata, reservations) = derived.into_prepared();
                (Some(metadata), Some(reservations))
            }
            None => (None, None),
        }
    } else {
        (derive(c, p, command, definition, commands)?, None)
    };
    if let Some(roles) = &roles {
        let mut ids = if roles["format_version"] == 2 {
            roles["cohorts"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .map(|cohort| {
                    read_operation::step(c, 1)?;
                    cohort["seal_intent"].as_str().ok_or(Error("CORRUPT_STORE"))
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![
                roles["seal_intent"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            ]
        };
        for template in roles["templates"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
            .values()
        {
            read_operation::step(c, 1)?;
            ids.push(
                template["discovery_intent"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            );
        }
        for id in ids {
            read_operation::step(c, 1)?;
            let used: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?1) OR EXISTS(SELECT 1 FROM workflow_tasks WHERE command_id=?1) OR EXISTS(SELECT 1 FROM constructions WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM source_capture_intents WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM launches WHERE intent_id=?1)", [id], |row| row.get(0)).map_err(db_error)?;
            if used
                || command_reserved(c, id)?
                || cleanup::command_reserved(c, id)?
                || expansion_children::command_reserved(c, id)?
            {
                return Err(Error("INTENT_COLLISION"));
            }
        }
    }
    Ok((roles, PreparedDeclaration { generations }))
}

impl PreparedDeclaration {
    fn entries(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        body: &Value,
        definition: &Value,
    ) -> Result<Vec<(String, Value)>, Error> {
        match &self.generations {
            Some(reservations) => {
                reservations.entries(p, body, &mut |n| read_operation::step(c, n))
            }
            None => entries(c, p, ReservationInputs::for_body(body, definition)),
        }
    }

    pub(super) fn reservation_bytes(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        body: &Value,
        definition: &Value,
    ) -> Result<usize, Error> {
        let mut bytes = 0usize;
        for (key, entry) in self.entries(c, p, body, definition)? {
            let size = canonical(&entry, p)?.len();
            if entry["kind"] == "DECLARED_KEYED_ROLE:2" {
                read_operation::step(c, size)?;
            }
            bytes = bytes
                .checked_add(
                    size.checked_mul(2)
                        .and_then(|n| n.checked_add(key.len()))
                        .and_then(|n| n.checked_add(256))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        Ok(bytes)
    }

    pub(super) fn write(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        body: &Value,
        sequence: i64,
        definition: &Value,
    ) -> Result<(), Error> {
        if body["declared_expansions"]["format_version"] == 2
            && body["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        for (key, entry) in self.entries(c, p, body, definition)? {
            let present: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1)", [&key], |row| row.get(0)).map_err(db_error)?;
            if present {
                return Err(Error("INTENT_COLLISION"));
            }
            if entry["kind"] == "DECLARED_KEYED_ROLE:2" {
                let bytes = canonical(&entry, p)?;
                // Charge this encoding plus the real projection encoding/hash below.
                read_operation::step(
                    c,
                    bytes.len().checked_mul(3).ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            projection(c, &key, sequence, &entry, p)?;
        }
        Ok(())
    }
}

pub(super) fn verify_initial(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    source: Option<&WorkflowInitialView>,
) -> Result<
    Option<(
        std::sync::Arc<flow_model::keyed_expansions::GenerationReadiness>,
        read_operation::CohortOrigin,
    )>,
    Error,
> {
    verify_initial_parts(
        c,
        p,
        &initial["command"],
        &initial.construction_proof()?,
        &initial["task_commands"],
        &initial["committed_sequence"],
        initial
            .get("declared_expansions")
            .map(json::FieldRead::Value),
        source,
    )
}

/// Verify candidate roles against the independently authenticated construction
/// and the command map checked at the original selected-path gate. Raw metadata
/// remains DATA throughout; only the native derivative supplies reservations.
pub(super) fn verify_initial_parts(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    construction: &read_operation::ReadValue,
    commands: &Value,
    sequence: &Value,
    roles: Option<json::FieldRead<'_>>,
    source: Option<&WorkflowInitialView>,
) -> Result<
    Option<(
        std::sync::Arc<flow_model::keyed_expansions::GenerationReadiness>,
        read_operation::CohortOrigin,
    )>,
    Error,
> {
    verify_initial_parts_with_identity(
        c,
        p,
        command,
        construction,
        commands,
        sequence,
        roles,
        source,
        None,
    )
}

pub(super) fn verify_initial_parts_with_identity(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    construction: &read_operation::ReadValue,
    commands: &Value,
    sequence: &Value,
    roles: Option<json::FieldRead<'_>>,
    source: Option<&WorkflowInitialView>,
    identity: Option<&flow_model::keyed_expansions::ConstructionDefinitionIdentity>,
) -> Result<
    Option<(
        std::sync::Arc<flow_model::keyed_expansions::GenerationReadiness>,
        read_operation::CohortOrigin,
    )>,
    Error,
> {
    let definition = &construction["definition"];
    let generation = definition["payload"]["keyed_expansions"]["format_version"] == 2;
    let mut readiness = None;
    let mut role_hashes_verified = false;
    // One private native derivative supplies both metadata comparison and role
    // entries. Re-parsing/re-hashing the same complete generation graph twice
    // in this single proof wastes work without adding an independent input.
    let expected_entries = if generation {
        require_definition(c, p, definition)?;
        let inputs = generations::Inputs {
            command,
            definition,
            commands,
        };
        let derived = if read_operation::generation_scope_available(c)? {
            let (profile_owner, origin) = read_operation::generation_source(c, p)?;
            let selected = generations::selected_commands(&profile_owner, commands, &mut |n| {
                read_operation::step(c, n)
            })?;
            // Acquire no snapshot here: main must already be continuously held
            // READ or WRITE before the existing source freshness checks. WRITE
            // also excludes other writers; prior local writes still invalidate
            // the source through the unchanged total_changes freshness check.
            // The closed,
            // synchronous derivation below neither writes nor ends transactions.
            // A completed source initial globally hashed every role body; this
            // shares only that computation, never foreign expected-role authority.
            let held_main_snapshot = matches!(
                c.transaction_state::<&str>(Some("main")),
                Ok(rusqlite::TransactionState::Read | rusqlite::TransactionState::Write)
            );
            let prepared = prepared_static_plan(c, &profile_owner, definition, source, &selected)?;
            role_hashes_verified = held_main_snapshot && prepared.is_some();
            #[cfg(test)]
            ROLE_HASH_FORCE_ORDINARY.with(|force| role_hashes_verified &= !force.get());
            let (derived, admitted) = generations::derive_with_readiness_and_identity(
                &profile_owner,
                inputs,
                construction.shared_value(),
                std::sync::Arc::clone(&profile_owner),
                &selected,
                prepared,
                identity,
                &mut |n| read_operation::step(c, n),
            )?;
            let entries = match derived {
                Some(derived) => {
                    derived
                        .verify_metadata_read(roles.ok_or(Error("CORRUPT_STORE"))?, &mut |n| {
                            read_operation::step(c, n)
                        })?;
                    derived.entries(sequence, &mut |n| read_operation::step(c, n))?
                }
                None if roles.is_none() => Vec::new(),
                None => return Err(Error("CORRUPT_STORE")),
            };
            readiness = Some((admitted, origin));
            entries
        } else {
            match generations::derive(p, inputs, &mut |n| read_operation::step(c, n))? {
                Some(derived) => {
                    derived
                        .verify_metadata_read(roles.ok_or(Error("CORRUPT_STORE"))?, &mut |n| {
                            read_operation::step(c, n)
                        })?;
                    derived.entries(sequence, &mut |n| read_operation::step(c, n))?
                }
                None if roles.is_none() => Vec::new(),
                None => return Err(Error("CORRUPT_STORE")),
            }
        };
        derived
    } else {
        let expected = derive(c, p, command, definition, commands)?;
        if !json::optional_equals(roles, expected.as_ref().map(json::FieldRead::Value))? {
            return Err(Error("CORRUPT_STORE"));
        }
        entries(
            c,
            p,
            ReservationInputs {
                command,
                sequence,
                roles: expected.as_ref(),
                definition,
                commands,
            },
        )?
    };
    if generation {
        audit_role_namespace_parts_with_hashes(
            c,
            p,
            command,
            sequence,
            &expected_entries,
            role_hashes_verified,
        )?;
    }
    // Whole metadata equality above established the native format, including
    // absence. Do not hydrate or rescan raw metadata just to select this gate.
    if generation && roles.is_some() {
        let cap = expected_entries
            .len()
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let count: i64 = c.query_row(
            "SELECT count(*) FROM (SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key GLOB 'declared-keyed-role:*' AND valid_from=?1 LIMIT ?2)",
            params![sequence.as_str(), i64::try_from(cap).map_err(|_| Error("RESOURCE_LIMIT"))?],
            |row| row.get(0),
        ).map_err(db_error)?;
        if usize::try_from(count).map_err(|_| Error("CORRUPT_STORE"))? != expected_entries.len() {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    for (key, entry) in expected_entries {
        if entry["kind"] == "DECLARED_KEYED_ROLE:2" {
            // The complete namespace audit above already authenticated the
            // actual row's canonical bytes/digest, exact expected whole body,
            // version, birth, liveness and uniqueness. Do not encode/hash the
            // expected body and query the identical row a second time.
            continue;
        }
        let bytes = canonical(&entry, p)?;
        let valid: bool = c.query_row("SELECT (SELECT count(*) FROM (SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 LIMIT 2))=1 AND EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from=?2 AND valid_to IS NULL AND tombstone=0 AND body=?3 AND body_digest=?4)", params![key, sequence.as_str(), &bytes, identity::blob_digest(&bytes)], |row| row.get(0)).map_err(db_error)?;
        if !valid {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(readiness)
}

fn prepared_static_plan<'a>(
    c: &Connection,
    p: &OperationalProfile,
    definition: &Value,
    source: Option<&'a WorkflowInitialView>,
    selected: &[&str],
) -> Result<Option<&'a std::sync::Arc<flow_model::keyed_expansions::GenerationReadiness>>, Error> {
    let Some(source) = source else {
        return Ok(None);
    };
    if !std::ptr::eq(&source["construction"]["definition"], definition) {
        return Ok(None);
    }
    let commands = source["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?;
    if commands.len() != selected.len() {
        return Ok(None);
    }
    for (actual, expected) in commands.keys().zip(selected) {
        read_operation::step(
            c,
            actual
                .len()
                .checked_add(expected.len())
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if actual != expected {
            return Ok(None);
        }
    }
    if !source.current_generation_initial(c, p)? {
        return Ok(None);
    }
    let Some(prepared) = source.generation_readiness(c, p)? else {
        return Ok(None);
    };
    Ok(std::ptr::eq(prepared.profile(), p).then_some(prepared))
}

// Keep the original scan: an indexed UNION alternative changed a sparse
// corrupt row's digest error into RESOURCE_LIMIT under the inherited meter.
// Only direct persisted TEXT columns: pinned SQLite can count their encoded
// record bytes without materializing overflow TEXT for the guard. This change
// deliberately does not cover expressions or bound parameters.
// GLOB already loads this same key under SQLITE_LIMIT_LENGTH before the guard.
// The digest's unary + is a pinned-engine materialization barrier: no opcode,
// but it prevents the function's direct-Column P5 metadata-only annotation.
// Retain its ordinary full Column load and old SQLITE_TOOBIG checkpoint; plain
// octet_length(body_digest) is NOT equivalent under SQLITE_LIMIT_LENGTH.
pub(super) const ROLE_NAMESPACE_ROWS_QUERY: &str = "SELECT CASE WHEN octet_length(entity_key)<=?1 THEN entity_key ELSE NULL END,projection_name,projection_version,valid_from,valid_to,tombstone,CASE WHEN length(body)<=?1 THEN body ELSE NULL END,CASE WHEN octet_length(+body_digest)=71 THEN body_digest ELSE NULL END FROM read_projection_versions WHERE entity_key GLOB 'declared-keyed-role:*' ORDER BY entity_key,valid_from";

// Admit the complete row before selecting its owner. Failure leaves the original
// owned path responsible for errors; success grants no role/metadata authority.
fn checked_role_row<'a>(
    bytes: &'a [u8],
    p: &OperationalProfile,
) -> Option<(json::CanonicalSlice<'a>, std::borrow::Cow<'a, str>)> {
    let (body, _, [Some(owner)]) =
        json::CanonicalSlice::object_members(bytes, p.limits, ["workflow_id"]).ok()?
    else {
        return None;
    };
    let owner = owner.text(Error("CORRUPT_STORE")).ok()?;
    valid_intent(&owner).ok()?;
    Some((body, owner))
}

#[cfg(test)]
fn fully_validated_foreign_role(bytes: &[u8], p: &OperationalProfile, workflow: &str) -> bool {
    checked_role_row(bytes, p).is_some_and(|(_, owner)| owner != workflow)
}

#[cfg(test)]
thread_local! {
    static ROLE_ROW_OWNED_FALLBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static ROLE_HASH_FORCE_ORDINARY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // Rows scanned, actual SHA bytes, avoided SHA bytes: distinct units.
    static ROLE_HASH_PROBE: std::cell::Cell<(usize, usize, usize)> = const { std::cell::Cell::new((0, 0, 0)) };
}

#[cfg(test)]
fn audit_role_namespace(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    expected: &[(String, Value)],
) -> Result<(), Error> {
    audit_role_namespace_parts(
        c,
        p,
        &initial["command"],
        &initial["committed_sequence"],
        expected,
    )
}

#[cfg(test)]
fn audit_role_namespace_parts(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    sequence: &Value,
    expected: &[(String, Value)],
) -> Result<(), Error> {
    audit_role_namespace_parts_with_hashes(c, p, command, sequence, expected, false)
}

fn audit_role_namespace_parts_with_hashes(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    sequence: &Value,
    expected: &[(String, Value)],
    role_hashes_verified: bool,
) -> Result<(), Error> {
    let workflow = command["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut found = std::collections::BTreeSet::new();
    let mut statement = c.prepare(ROLE_NAMESPACE_ROWS_QUERY).map_err(db_error)?;
    let mut rows = statement
        .query([i64::try_from(p.limits.bytes).map_err(|_| Error("RESOURCE_LIMIT"))?])
        .map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let key: String = row
            .get::<_, Option<String>>(0)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let name: String = row.get(1).map_err(db_error)?;
        let version: String = row.get(2).map_err(db_error)?;
        let from: i64 = row.get(3).map_err(db_error)?;
        let to: Option<i64> = row.get(4).map_err(db_error)?;
        let tombstone: i64 = row.get(5).map_err(db_error)?;
        let body_bytes = receipt_blob(row, 6).map_err(db_error)?;
        let bytes = body_bytes.bytes().ok_or(Error("CORRUPT_STORE"))?;
        let digest: String = row
            .get::<_, Option<String>>(7)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            c,
            bytes
                .len()
                .checked_mul(
                    1 + usize::from(!role_hashes_verified) + body_bytes.export_copy_passes(),
                )
                .and_then(|n| n.checked_add(key.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        #[cfg(test)]
        ROLE_HASH_PROBE.with(|probe| {
            let (rows, hashed, avoided) = probe.get();
            probe.set((
                rows + 1,
                hashed + if role_hashes_verified { 0 } else { bytes.len() },
                avoided + if role_hashes_verified { bytes.len() } else { 0 },
            ));
        });
        if !role_hashes_verified && identity::blob_digest(bytes) != digest {
            return Err(Error("CORRUPT_STORE"));
        }
        // Screen the entire row, including unselected nested values, before
        // filtering. Keep the decoder/export-copy debit and digest extraction
        // checkpoint above, even when the prior snapshot discharged the SHA.
        let owned;
        let (body, owner) = if let Some((body, owner)) = checked_role_row(bytes, p) {
            (body.read(), owner)
        } else {
            #[cfg(test)]
            ROLE_ROW_OWNED_FALLBACKS.with(|count| count.set(count.get() + 1));
            owned = json::parse(bytes, p.limits).map_err(|_| Error("CORRUPT_STORE"))?;
            if canonical(&owned, p)? != bytes {
                return Err(Error("CORRUPT_STORE"));
            }
            let owner = owned["workflow_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            valid_intent(owner).map_err(|_| Error("CORRUPT_STORE"))?;
            (
                json::FieldRead::Value(&owned),
                std::borrow::Cow::Borrowed(owner),
            )
        };
        if owner != workflow {
            continue;
        }
        let mut selected = None;
        for (expected_key, entry) in expected {
            read_operation::step(c, key.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if expected_key == &key {
                selected = Some(entry);
                break;
            }
        }
        read_operation::step(c, bytes.len())?;
        if name != "metadata"
            || version != "1"
            || to.is_some()
            || tombstone != 0
            || Some(from) != sequence.as_str().and_then(|n| n.parse::<i64>().ok())
            || !selected
                .map(|entry| body.equals_value(entry))
                .transpose()
                .map_err(|_| Error("CORRUPT_STORE"))?
                .unwrap_or(false)
            || !found.insert(key)
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if found.len() != expected.len() {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn verified_role(c: &Connection, p: &OperationalProfile, id: &str) -> Result<Option<Value>, Error> {
    verified_role_with_initial(c, p, id, None)
}

fn verified_role_with_initial(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    supplied: Option<&WorkflowInitialView>,
) -> Result<Option<Value>, Error> {
    let key = slot(id);
    let length: Option<i64> = c.query_row("SELECT length(body) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1", [&key], |row| row.get(0)).optional().map_err(db_error)?;
    let Some(length) = length else {
        return Ok(None);
    };
    if length < 0 || usize::try_from(length).map_err(|_| Error("RESOURCE_LIMIT"))? > p.limits.bytes
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::step(c, length as usize)?;
    let bytes: Vec<u8> = c.query_row("SELECT body FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1", [&key], |row| row.get(0)).map_err(db_error)?;
    let role = json::parse(&bytes, p.limits)?;
    let workflow = role["workflow_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let initial = if let Some(initial) =
        supplied.filter(|initial| initial["command"]["command_id"] == workflow)
    {
        read_operation::step(c, std::mem::size_of::<WorkflowInitialView>())?;
        initial.clone()
    } else {
        workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?
    };
    // initial() authenticated the whole immutable role map and every index.
    // Check this one borrowed entry, not another owned vector of all roles.
    if initial["declared_expansions"]["format_version"] == 2 {
        return if role_from_initial(c, &initial, id, &role)? {
            Ok(Some(role))
        } else {
            Err(Error("CORRUPT_STORE"))
        };
    }
    exact_fields(
        role.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "kind",
            "command_id",
            "workflow_id",
            "intended_sequence",
            "role",
            "task_path",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    read_operation::step(c, id.len().checked_add(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
    if role["kind"] != "DECLARED_KEYED_ROLE:1"
        || role["command_id"] != id
        || role["workflow_id"] != initial["command"]["command_id"]
        || role["intended_sequence"] != initial["committed_sequence"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let roles = initial
        .get("declared_expansions")
        .ok_or(Error("CORRUPT_STORE"))?;
    let matches = match role["role"].as_str() {
        Some("SEAL") => role["task_path"].is_null() && roles["seal_intent"] == id,
        Some(kind @ ("DISCOVERY" | "TEMPLATE")) => {
            let path = role["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let template = roles["templates"].get(path).ok_or(Error("CORRUPT_STORE"))?;
            template[if kind == "DISCOVERY" {
                "discovery_intent"
            } else {
                "template_command_id"
            }] == id
        }
        _ => false,
    };
    if !matches {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(role))
}

/// The supplied native initial already rederived and authenticated every role.
/// Project one exact expected entry, without recompiling its complete graph.
fn role_from_initial(
    c: &Connection,
    initial: &WorkflowInitialView,
    id: &str,
    entry: &Value,
) -> Result<bool, Error> {
    let roles = &initial["declared_expansions"];
    for cohort in roles["cohorts"].as_array().ok_or(Error("CORRUPT_STORE"))? {
        read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let mut selected = if cohort["seal_intent"] == id {
            Some(("SEAL", None))
        } else {
            None
        };
        for path in cohort["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let path = path.as_str().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                c,
                id.len()
                    .checked_add(path.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let role = &roles["templates"][path];
            if role["template_command_id"] == id {
                selected = Some(("TEMPLATE", Some(path)));
            }
            if role["discovery_intent"] == id {
                selected = Some(("DISCOVERY", Some(path)));
            }
        }
        if let Some((role, path)) = selected {
            let expected = object!({"kind":"DECLARED_KEYED_ROLE:2","command_id":id,
                "workflow_id":initial["command"]["command_id"],"intended_sequence":initial["committed_sequence"],
                "plan_digest":roles["plan_digest"],"cohort_index":cohort["index"],"role":role,"task_path":path});
            return Ok(expected == *entry);
        }
    }
    Ok(false)
}

pub(super) fn authorize_receipt(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    operation: &str,
) -> Result<bool, Error> {
    let Some(role) = verified_role(c, p, id)? else {
        return Ok(false);
    };
    if role["kind"] == "DECLARED_KEYED_ROLE:2" {
        if matches!(
            (role["role"].as_str(), operation),
            (
                Some("TEMPLATE"),
                "reserve_workflow_expansion_cohort_template" | "cancel_unstarted_workflow_task"
            ) | (Some("DISCOVERY"), "publish_keyed_discovery")
                | (Some("SEAL"), "seal_workflow_keyed_expansions")
        ) {
            return Ok(true);
        }
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if matches!(
        (role["role"].as_str(), operation),
        (Some("DISCOVERY"), "publish_keyed_discovery")
            | (Some("SEAL"), "seal_workflow_keyed_expansions")
            | (Some("TEMPLATE"), "reserve_workflow_expansion_template")
            // The existing cancellation writer independently checks capability,
            // membership, owner and never-admitted/unsealed scope. A durable C
            // consumes this original slot without pretending a worker executed.
            | (Some("TEMPLATE"), "cancel_unstarted_workflow_task")
    ) {
        Ok(true)
    } else {
        Err(Error("DECLARED_EXPANSION_ROLE_RESERVED"))
    }
}

pub(super) fn verify_requests(
    c: &Connection,
    initial: &WorkflowInitialView,
    requests: &[KeyedExpansionRequest<'_>],
) -> Result<(), Error> {
    let Some(roles) = initial.get("declared_expansions") else {
        return Ok(());
    };
    require_singular_roles(roles)?;
    let expected = roles["templates"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?;
    if expected.len() != requests.len() {
        return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for request in requests {
        read_operation::step(
            c,
            request
                .template_path
                .len()
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !seen.insert(request.template_path)
            || expected
                .get(request.template_path)
                .is_none_or(|role| role["discovery_intent"] != request.discovery_intent)
        {
            return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
        }
    }
    Ok(())
}

pub(super) fn verify_seal(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    payload: &Value,
) -> Result<(), Error> {
    let workflow = payload["workflow"]["workflow_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    if payload["format_version"] == 2 {
        require_definition(c, p, &initial["construction"]["definition"])?;
        return expansion_publication::verify_cohort_role(c, p, &initial, intent, payload);
    }
    let Some(roles) = initial.get("declared_expansions") else {
        if command_reserved(c, intent)? {
            return Err(Error("DECLARED_EXPANSION_ROLE_RESERVED"));
        }
        return Ok(());
    };
    require_singular_roles(roles)?;
    if roles["seal_intent"] != intent {
        return Err(Error("DECLARED_EXPANSION_ROLE_MISMATCH"));
    }
    let expected = roles["templates"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?;
    let members = payload["templates"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    if expected.len() != members.len() {
        return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for member in members {
        let path = member["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !seen.insert(path)
            || expected.get(path).is_none_or(|role| {
                role["template_command_id"] != member["command_id"]
                    || role["discovery_intent"] != member["discovery_intent"]
            })
        {
            return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
        }
    }
    Ok(())
}

pub(super) fn verify_discovery(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    producer: &Value,
    inputs: &[String],
    owner: Option<&OwnerStamp>,
) -> Result<(), Error> {
    verify_discovery_with_initial(c, p, intent, producer, inputs, owner, None)
}

pub(super) fn verify_discovery_with_initial(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    producer: &Value,
    inputs: &[String],
    owner: Option<&OwnerStamp>,
    supplied: Option<&WorkflowInitialView>,
) -> Result<(), Error> {
    let role = verified_role_with_initial(c, p, intent, supplied)?;
    let source_workflow: Option<String> = c
        .query_row(
            "SELECT workflow_id FROM workflow_tasks WHERE command_id=?1",
            [producer["command_id"]
                .as_str()
                .ok_or(Error("INVALID_DISCOVERY"))?],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let workflow = role
        .as_ref()
        .and_then(|role| role["workflow_id"].as_str())
        .or(source_workflow.as_deref());
    let Some(workflow) = workflow else {
        return Ok(());
    };
    let initial = if let Some(initial) =
        supplied.filter(|initial| initial["command"]["command_id"] == workflow)
    {
        read_operation::step(c, std::mem::size_of::<WorkflowInitialView>())?;
        initial.clone()
    } else {
        workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?
    };
    let Some(roles) = initial.get("declared_expansions") else {
        if role.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(());
    };
    if roles["format_version"] == 2 {
        require_definition(c, p, &initial["construction"]["definition"])?;
    } else {
        require_singular_roles(roles)?;
    }
    let role = role
        .as_ref()
        .ok_or(Error("DECLARED_EXPANSION_ROLE_MISMATCH"))?;
    if role["role"] != "DISCOVERY" {
        return Err(Error("DECLARED_EXPANSION_ROLE_RESERVED"));
    }
    if let Some(owner) = owner {
        require_activation_owner(c, p, &initial, owner)?;
    }
    let path = role["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let expected = &roles["templates"][path];
    let declared = flow_model::keyed_expansions::KeyedExpansions::parse(
        &initial["construction"]["definition"]["payload"]["keyed_expansions"],
        p,
        &mut |n| read_operation::step(c, n),
    )?;
    let template = declared
        .templates()
        .iter()
        .find(|template| template.task_path == path)
        .ok_or(Error("CORRUPT_STORE"))?;
    if expected["discovery_intent"] != intent
        || expected["producer_command_id"] != producer["command_id"]
        || producer["output_name"] != template.output_name
        || inputs != template.input_names
    {
        return Err(Error("DECLARED_EXPANSION_SOURCE_MISMATCH"));
    }
    Ok(())
}

pub(super) fn require_definition(
    c: &Connection,
    p: &OperationalProfile,
    definition: &Value,
) -> Result<(), Error> {
    if definition["payload"].get("keyed_expansions").is_none() {
        return Ok(());
    }
    // Metadata admission is distinct from workflow policy/clock admission.
    // Callers retain full Model, static declaration and graph validation.
    if definition["payload"]["keyed_expansions"]["format_version"] == 2
        && !expansion_families::capability(
            c,
            p,
            crate::storage_format::DECLARED_EXPANSION_GENERATIONS,
        )?
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if !expansion_families::capability(c, p, crate::storage_format::DECLARED_EXPANSIONS)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn require_singular_roles(roles: &Value) -> Result<(), Error> {
    if roles["format_version"] == 2 {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(super) fn reject_original_template(
    c: &Connection,
    p: &OperationalProfile,
    definition: &Value,
    path: &str,
) -> Result<(), Error> {
    let Some(candidate) = definition["payload"].get("keyed_expansions") else {
        return Ok(());
    };
    require_definition(c, p, definition)?;
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let declared =
            flow_model::keyed_expansions::KeyedExpansions::parse(candidate, p, &mut |n| {
                read_operation::step(c, n)
            })?;
        if declared
            .templates()
            .iter()
            .any(|template| template.task_path == path)
        {
            return Err(Error("DECLARED_EXPANSION_TEMPLATE_RESERVED"));
        }
        Ok(())
    })();
    operation.finish(c, result)
}

pub(super) fn require_activation_owner(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
) -> Result<(), Error> {
    mapped_invocation_authority::current(c, p, initial, owner)?;
    if initial["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        invocation_budgets::initial_deadline(c, p, initial, owner)?;
    }
    workflows::require_pending(c, p, initial)
}

impl Store<'_> {
    /// Advance the existing complete declared batch, never dispatch a worker.
    /// False means ordinary prerequisites are still pending/blocked. Published
    /// discoveries survive loss, but none is an executable prefix without a seal.
    pub fn activate_declared_keyed_expansions(&mut self, workflow: &str) -> Result<bool, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.activate_declared_keyed_expansions_inner(workflow);
        operation.finish(&self.connection, result)
    }

    fn activate_declared_keyed_expansions_inner(&mut self, workflow: &str) -> Result<bool, Error> {
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        let initial = workflows::initial(&self.connection, self.profile, workflow)?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        let Some(roles) = initial.get("declared_expansions") else {
            return Ok(true);
        };
        if roles["format_version"] == 2 {
            return self.activate_generation_cohort(workflow, &initial);
        }
        require_singular_roles(roles)?;
        require_activation_owner(&self.connection, self.profile, &initial, &self.stamp)?;
        let seal = roles["seal_intent"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if self.workflow_expansion_seal(seal)?.is_some() {
            return Ok(true);
        }
        let progress = self.workflow_progress_view(workflow)?;
        if progress.has_unresolved_tasks() {
            return Err(Error("WORKFLOW_TASK_UNCERTAIN"));
        }
        let classified: Vec<_> = progress.classifications().collect();
        let frontier = workflows::classified_frontier(
            &self.connection,
            self.profile,
            &initial,
            progress.tasks(),
            &classified,
        )?;
        let selected = roles["templates"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?;
        for path in selected.keys() {
            read_operation::step(
                &self.connection,
                path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if !frontier.ready().iter().any(|ready| ready == path) {
                return Ok(false);
            }
        }
        let declared = flow_model::keyed_expansions::KeyedExpansions::parse(
            &initial["construction"]["definition"]["payload"]["keyed_expansions"],
            self.profile,
            &mut |n| read_operation::step(&self.connection, n),
        )?;
        for template in declared.templates() {
            let Some(role) = selected.get(template.task_path) else {
                continue;
            };
            require_activation_owner(&self.connection, self.profile, &initial, &self.stamp)?;
            let discovery = role["discovery_intent"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            // Presence decides only whether publication is still needed. The
            // complete-batch preparer below independently authenticates every
            // retained intent, record, exact bytes and declared source/input
            // binding before a seal. Do not republish immutable observations
            // merely because the original controller was lost.
            let present: bool = self
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                    [discovery],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            if present {
                continue;
            }
            let producer = role["producer_command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let prepared = self.prepare_keyed_discovery(
                producer,
                template.output_name,
                &template.input_names,
            )?;
            self.publish_keyed_discovery(&self.stamp.clone(), discovery, prepared)?;
        }
        let requests = selected
            .iter()
            .map(|(path, role)| {
                Ok(KeyedExpansionRequest {
                    template_path: path.as_str(),
                    discovery_intent: role["discovery_intent"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        require_activation_owner(&self.connection, self.profile, &initial, &self.stamp)?;
        self.seal_workflow_keyed_requests(&self.stamp.clone(), seal, workflow, &requests)?;
        Ok(true)
    }

    fn activate_generation_cohort(
        &mut self,
        workflow: &str,
        initial: &WorkflowInitialView,
    ) -> Result<bool, Error> {
        require_activation_owner(&self.connection, self.profile, initial, &self.stamp)?;
        let _cohort = expansion_publication::enter_cohort_workflow(
            &self.connection,
            self.profile,
            &self.root,
            initial,
        )?;
        let profile_owner = read_operation::cohort_context(&self.connection)?
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(self.profile);
        let prefix = expansion_publication::generation_closure(
            &self.connection,
            profile,
            initial,
            publication::cut(&self.connection)?,
        )?;
        let cohorts = initial["declared_expansions"]["cohorts"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let Some(next) = cohorts.get(prefix.seals().len()) else {
            return Ok(true);
        };
        let selected = next["templates"].as_array().ok_or(Error("CORRUPT_STORE"))?;
        let progress_origin =
            read_operation::CohortOrigin::capture(&self.connection, profile, &self.root)?;
        // enter_cohort_workflow just authenticated this entire current prefix.
        // No write or caller gap intervenes. Reuse that initial/profile, not a
        // second whole-prefix walk; all dynamic progress evidence is still read.
        self.artifact_owner()?;
        let progress = workflows::progress_from_initial(
            &self.connection,
            profile,
            &self.stamp,
            initial.clone(),
            true,
        )?;
        if progress.has_unresolved_tasks() {
            return Err(Error("WORKFLOW_TASK_UNCERTAIN"));
        }
        let classified: Vec<_> = progress.classifications().collect();
        let frontier = workflows::classified_frontier(
            &self.connection,
            profile,
            initial,
            progress.tasks(),
            &classified,
        )?;
        for path in selected {
            let path = path.as_str().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                &self.connection,
                path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if !frontier.ready().iter().any(|ready| ready == path) {
                return Ok(false);
            }
        }
        let declared = flow_model::keyed_expansions::KeyedExpansions::parse(
            &initial["construction"]["definition"]["payload"]["keyed_expansions"],
            profile,
            &mut |n| read_operation::step(&self.connection, n),
        )?;
        let mut requests = Vec::new();
        let mut progress_origin = Some(progress_origin);
        for path in selected {
            let path = path.as_str().ok_or(Error("CORRUPT_STORE"))?;
            let template = declared
                .templates()
                .iter()
                .find(|template| template.task_path == path)
                .ok_or(Error("CORRUPT_STORE"))?;
            let role = &initial["declared_expansions"]["templates"][path];
            let discovery = role["discovery_intent"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            require_activation_owner(&self.connection, profile, initial, &self.stamp)?;
            let present: bool = self
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                    [discovery],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            if !present {
                let _fresh = expansion_publication::enter_initial_dependency(
                    &self.connection,
                    profile,
                    initial,
                )?;
                let producer = role["producer_command_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                let prepared = if let Some(origin) = progress_origin.take() {
                    let receipt = progress
                        .completed_task_proof(template.producer_path)
                        .ok_or(Error("EXPANSION_PRODUCER_INCOMPLETE"))?;
                    DiscoveryContext {
                        connection: &self.connection,
                        profile,
                        root: &self.root,
                    }
                    .prepare_from_progress(
                        producer,
                        template.output_name,
                        &template.input_names,
                        std::sync::Arc::new(origin),
                        receipt,
                    )?
                } else {
                    self.prepare_keyed_discovery(
                        producer,
                        template.output_name,
                        &template.input_names,
                    )?
                };
                self.publish_keyed_discovery(&self.stamp.clone(), discovery, prepared)?;
            }
            requests.push(KeyedExpansionRequest {
                template_path: path,
                discovery_intent: discovery,
            });
        }
        require_activation_owner(&self.connection, self.profile, initial, &self.stamp)?;
        self.seal_workflow_keyed_requests(
            &self.stamp.clone(),
            next["seal_intent"].as_str().ok_or(Error("CORRUPT_STORE"))?,
            workflow,
            &requests,
        )?;
        Ok(prefix
            .seals()
            .len()
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?
            == cohorts.len())
    }
}

/// The new receipt operation is never an undeclared task-namespace exemption.
/// Its private writer additionally authenticates the typed seal and full cohort.
pub(super) fn verify_cohort_slot_scope(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    body: &Value,
) -> Result<(), Error> {
    let role = verified_role(c, p, id)?.ok_or(Error("DECLARED_EXPANSION_ROLE_MISMATCH"))?;
    let fields = body.as_object().ok_or(Error("CORRUPT_STORE"))?;
    let mut names = vec![
        "kind",
        "intent_id",
        "record_id",
        "workflow_id",
        "task_path",
        "plan_digest",
        "cohort_index",
        "incarnation",
        "owner_generation",
        "committed_sequence",
    ];
    if fields.contains_key("execution_segment") {
        names.push("execution_segment");
    }
    exact_fields(fields, &names).map_err(|_| Error("CORRUPT_STORE"))?;
    if role["kind"] != "DECLARED_KEYED_ROLE:2"
        || role["role"] != "TEMPLATE"
        || body["kind"] != "WORKFLOW_EXPANSION_COHORT_TEMPLATE_SLOT:2"
        || body["intent_id"] != id
        || body["workflow_id"] != role["workflow_id"]
        || body["task_path"] != role["task_path"]
        || body["plan_digest"] != role["plan_digest"]
        || body["cohort_index"] != role["cohort_index"]
    {
        return Err(Error("DECLARED_EXPANSION_ROLE_MISMATCH"));
    }
    Ok(())
}
